/*
 * Copyright (c) 2021 VMware, Inc.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of this software and
 * associated documentation files (the "Software"), to deal in the Software without restriction, including
 * without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is furnished to do
 * so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all copies or substantial
 * portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT
 * NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
 * IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY,
 * WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE
 * SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */

package worker

import (
	"context"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	"github.com/ODudek/go-kcl/clientlibrary/config"
	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
	"github.com/ODudek/go-kcl/clientlibrary/metrics"
	par "github.com/ODudek/go-kcl/clientlibrary/partition"
	"github.com/ODudek/go-kcl/internal/kpl"
)

// releaseTimeout bounds the release of a lease, which doesn't depend on any
// other context, see releaseLease. It is well within the default lease duration,
// after which the release would make no difference.
const releaseTimeout = 5 * time.Second

// minRenewalTimeout is the least time a lease renewal gets, see renewHeldLease.
const minRenewalTimeout = time.Second

type shardConsumer interface {
	// getRecords reads the shard until it ends, the lease is lost or stopping is
	// cancelled. ctx is cancelled when a shutdown has run out of time: it is the
	// context of everything a graceful shutdown must let finish. stopping is
	// derived from it.
	getRecords(ctx, stopping context.Context) error
}

// kinesisClient abstracts the Kinesis API operations required by shard consumers.
// It enables dependency injection for testing and custom AWS configurations.
type kinesisClient interface {
	SubscribeToShard(ctx context.Context, params *kinesis.SubscribeToShardInput, optFns ...func(*kinesis.Options)) (*kinesis.SubscribeToShardOutput, error)
	GetShardIterator(ctx context.Context, params *kinesis.GetShardIteratorInput, optFns ...func(*kinesis.Options)) (*kinesis.GetShardIteratorOutput, error)
	GetRecords(ctx context.Context, params *kinesis.GetRecordsInput, optFns ...func(*kinesis.Options)) (*kinesis.GetRecordsOutput, error)
}

// commonShardConsumer implements common functionality for regular and enhanced fan-out consumers
type commonShardConsumer struct {
	shard           *par.ShardStatus
	kc              kinesisClient
	checkpointer    chk.Checkpointer
	recordProcessor kcl.IRecordProcessor
	kclConfig       *config.KinesisClientLibConfiguration
	mService        metrics.MonitoringService
	// startAtTrimHorizon makes a shard without a checkpoint start at its first
	// record although LATEST is configured: it is the child of a shard this
	// application was reading, so its records follow the ones read there. The
	// worker decides it (see lineage).
	startAtTrimHorizon bool
}

// releaseLease cleans up the internal lease cache and releases the lease in the
// store. The consumer calls it last, when the record processor has returned and
// no renewal is in progress.
//
// That makes it safe, and worth doing, even when the shutdown has run out of
// time and ctx has been cancelled, so only the values of ctx are used. What isn't
// safe is releasing the lease of a record processor that is still running:
// another worker would read the same records at once. Shutdown therefore leaves
// such a shard alone. Its lease isn't renewed any more and expires, unless the
// record processor returns first.
func (sc *commonShardConsumer) releaseLease(ctx context.Context) {
	log := sc.kclConfig.Logger
	log.Infof("Release lease for shard %s", sc.shard.ID)
	sc.shard.SetLeaseOwner("")

	// Release the lease by wiping out the lease owner for the shard. A lease
	// another worker holds by now is not ours to release; any other failure
	// leaves the shard leased to this worker until the lease expires or the
	// worker leases it again.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	if err := sc.checkpointer.RemoveLeaseOwner(ctx, sc.shard.ID); err != nil {
		if errors.As(err, &chk.ErrLeaseNotAcquired{}) {
			log.Debugf("Failed to release shard lease or shard: %s Error: %+v", sc.shard.ID, err)
		} else {
			log.Warnf("Failed to release lease on shard: %s, it stays leased to this worker until it expires. Error: %+v", sc.shard.ID, err)
		}
	}

	// reporting lease lose metrics
	sc.mService.DeleteMetricMillisBehindLatest(sc.shard.ID)
	sc.mService.LeaseLost(sc.shard.ID)
}

// isShardClaimed reports whether a lease renewal failed because another worker
// has a live claim on the shard: lease stealing is handing it over. A custom
// Checkpointer may still return a plain error with the ErrShardClaimed message,
// so that is matched too, wrapped or not. errors.Is also covers errors.Join
// trees, which the Unwrap loop doesn't follow.
func isShardClaimed(err error) bool {
	if errors.Is(err, chk.ErrClaimedByAnotherWorker) {
		return true
	}
	for ; err != nil; err = errors.Unwrap(err) {
		if err.Error() == chk.ErrShardClaimed {
			return true
		}
	}
	return false
}

// handOverClaimedShard shuts the record processor down with ZOMBIE once
// another worker has claimed the shard. This worker still holds the lease (the
// claim only blocks its renewal), so the processor can checkpoint what it has
// processed and the new owner doesn't read it again. The caller then returns
// and releases the lease, and the claimer takes the shard on its next
// acquireLeases pass.
//
// If the claim is noticed late (e.g. after a slow batch), the lease may have
// expired and the claimer may own the shard by now. Shutdown is still called,
// so the processor can release its resources; a checkpoint it makes then fails
// with ErrLeaseNotAcquired (both checkpointers only write while this worker
// holds the lease), and the release leaves the new owner's lease alone.
func (sc *commonShardConsumer) handOverClaimedShard(ctx context.Context, recordCheckpointer kcl.IRecordProcessorCheckpointer) {
	sc.kclConfig.Logger.Infof("Shard %s was claimed by another worker, handing it over", sc.shard.ID)
	sc.shutdownProcessor(ctx, kcl.ZOMBIE, recordCheckpointer)
}

func (sc *commonShardConsumer) shutdownProcessor(ctx context.Context, reason kcl.ShutdownReason, recordCheckpointer kcl.IRecordProcessorCheckpointer) {
	sc.recordProcessor.Shutdown(&kcl.ShutdownInput{Context: ctx, ShutdownReason: reason, Checkpointer: recordCheckpointer})
}

// leaseLost reports whether a lease renewal that ended with err means that the
// shard is gone and processing it is pointless. After a claim it isn't: the
// lease is still held, and the shard is handed over between two batches.
func leaseLost(err error) bool {
	return err != nil && !isShardClaimed(err)
}

// renewHeldLease renews the lease this worker holds, for as long as it holds it:
// a call that isn't answered, such as in a network partition, must not keep the
// record processor going on a shard another worker has taken over. A lease that
// has (nearly) expired, because the process was suspended, still gets one try,
// as nobody may have taken it yet.
func (sc *commonShardConsumer) renewHeldLease(ctx context.Context, workerID string) error {
	timeout := max(time.Until(sc.shard.GetLeaseTimeout()), minRenewalTimeout)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return sc.checkpointer.GetLease(ctx, sc.shard, workerID)
}

// canRetryLeaseRenewal reports whether a failed lease renewal can be tried
// again at retryAt instead of giving the shard up: the lease was not lost to
// another worker, and is still held at retryAt. A short outage of the
// checkpoint store then no longer stops the consumer, releases the lease and
// makes the shard be reprocessed from its last checkpoint.
func (sc *commonShardConsumer) canRetryLeaseRenewal(err error, retryAt time.Time) bool {
	if errors.As(err, &chk.ErrLeaseNotAcquired{}) || isShardClaimed(err) {
		return false
	}
	return retryAt.Before(sc.shard.GetLeaseTimeout())
}

// getStartingPosition gets kinesis stating position.
// First try to fetch checkpoint. If checkpoint is not found use InitialPositionInStream,
// except that startAtTrimHorizon turns LATEST into TRIM_HORIZON.
func (sc *commonShardConsumer) getStartingPosition(ctx context.Context) (*types.StartingPosition, error) {
	err := sc.checkpointer.FetchCheckpoint(ctx, sc.shard)
	if err != nil && err != chk.ErrSequenceIDNotFound {
		return nil, err
	}

	checkpoint := sc.shard.GetCheckpoint()
	if checkpoint != "" {
		sc.kclConfig.Logger.Debugf("Start shard: %v at checkpoint: %v", sc.shard.ID, checkpoint)
		return &types.StartingPosition{
			Type:           types.ShardIteratorTypeAfterSequenceNumber,
			SequenceNumber: &checkpoint,
		}, nil
	}

	if sc.startAtTrimHorizon && sc.kclConfig.InitialPositionInStream == config.LATEST {
		sc.kclConfig.Logger.Debugf("No checkpoint recorded for shard: %v, a child of a shard already consumed, starting with: TRIM_HORIZON", sc.shard.ID)
		return &types.StartingPosition{Type: types.ShardIteratorTypeTrimHorizon}, nil
	}

	shardIteratorType := config.InitialPositionInStreamToShardIteratorType(sc.kclConfig.InitialPositionInStream)
	sc.kclConfig.Logger.Debugf("No checkpoint recorded for shard: %v, starting with: %v", sc.shard.ID, aws.ToString(shardIteratorType))
	if sc.kclConfig.InitialPositionInStream == config.AT_TIMESTAMP {
		return &types.StartingPosition{
			Type:      types.ShardIteratorTypeAtTimestamp,
			Timestamp: sc.kclConfig.InitialPositionInStreamExtended.Timestamp,
		}, nil
	}

	if *shardIteratorType == "TRIM_HORIZON" {
		return &types.StartingPosition{
			Type: types.ShardIteratorTypeTrimHorizon,
		}, nil
	}

	return &types.StartingPosition{
		Type: types.ShardIteratorTypeLatest,
	}, nil
}

// processRecords delivers a batch to the record processor. ctx is the one the
// record processor gets.
func (sc *commonShardConsumer) processRecords(ctx context.Context, getRecordsStartTime time.Time, records []types.Record, millisBehindLatest *int64, recordCheckpointer kcl.IRecordProcessorCheckpointer) error {
	log := sc.kclConfig.Logger

	getRecordsTime := time.Since(getRecordsStartTime).Milliseconds()
	sc.mService.RecordGetRecordsTime(sc.shard.ID, float64(getRecordsTime))

	log.Debugf("Received %d original records.", len(records))

	// De-aggregate the records if they were published by the KPL. A malformed
	// aggregated record is passed to the record processor unchanged.
	dars, err := kpl.Deaggregate(records)
	if err != nil {
		log.Errorf("Error in de-aggregating KPL records from shard %s: %+v", sc.shard.ID, err)
	}

	input := &kcl.ProcessRecordsInput{
		Context:            ctx,
		Records:            dars,
		MillisBehindLatest: aws.ToInt64(millisBehindLatest),
		Checkpointer:       recordCheckpointer,
	}

	recordLength := len(input.Records)
	recordBytes := int64(0)
	log.Debugf("Received %d de-aggregated records, MillisBehindLatest: %v", recordLength, input.MillisBehindLatest)

	for _, r := range input.Records {
		recordBytes += int64(len(r.Data))
	}

	if recordLength > 0 || sc.kclConfig.CallProcessRecordsEvenForEmptyRecordList {
		processRecordsStartTime := time.Now()

		// Deliver the events to the record processor.
		// If the processor returns an error, propagate it so the shard consumer
		// does not advance the iterator — the same batch will be retried from checkpoint.
		input.CacheEntryTime = &getRecordsStartTime
		input.CacheExitTime = &processRecordsStartTime
		if err := sc.recordProcessor.ProcessRecords(input); err != nil {
			return err
		}
		processedRecordsTiming := time.Since(processRecordsStartTime).Milliseconds()
		sc.mService.RecordProcessRecordsTime(sc.shard.ID, float64(processedRecordsTiming))
	}

	sc.mService.IncrRecordsProcessed(sc.shard.ID, recordLength)
	sc.mService.IncrBytesProcessed(sc.shard.ID, recordBytes)
	if millisBehindLatest != nil {
		// Left out rather than reported as 0, which would mean caught up.
		sc.mService.MillisBehindLatest(sc.shard.ID, float64(*millisBehindLatest))
	}
	return nil
}

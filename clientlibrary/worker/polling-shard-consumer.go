/*
 * Copyright (c) 2018 VMware, Inc.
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
	"math"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/ODudek/go-kcl/clientlibrary/config"
	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
	"github.com/ODudek/go-kcl/clientlibrary/metrics"
)

const (
	// kinesisReadTPSLimit is the maximum GetRecords API calls allowed per second per shard.
	kinesisReadTPSLimit = 5
	// MaxBytes is the maximum bytes readable in a rate-limit window before enforcing a cool-down.
	MaxBytes = 10000000
	// MaxBytesPerSecond is the maximum bytes per second readable from a shard via GetRecords.
	MaxBytesPerSecond = 2000000
	// BytesToMbConversion is the conversion factor from bytes to megabytes.
	BytesToMbConversion = 1000000
)

var (
	rateLimitTimeNow   = time.Now
	rateLimitTimeSince = time.Since
	// errLocalTPSExceeded is returned when the local GetRecords TPS limit is exceeded.
	errLocalTPSExceeded = errors.New("error GetRecords TPS exceeded")
	// errMaxBytesExceeded is returned when the max bytes per second limit is exceeded.
	errMaxBytesExceeded = errors.New("error GetRecords max bytes for call period exceeded")
)

// pollingShardConsumer is responsible for polling data records from a (specified) shard.
// Note: pollingShardConsumer only deal with one shard.
type pollingShardConsumer struct {
	commonShardConsumer
	streamName    string
	consumerID    string
	mService      metrics.MonitoringService
	currTime      time.Time
	callsLeft     int
	remBytes      int
	lastCheckTime time.Time
	bytesRead     int
}

func (sc *pollingShardConsumer) getShardIterator(ctx context.Context) (*string, error) {
	startPosition, err := sc.getStartingPosition(ctx)
	if err != nil {
		return nil, err
	}

	shardIterArgs := &kinesis.GetShardIteratorInput{
		ShardId:                &sc.shard.ID,
		ShardIteratorType:      startPosition.Type,
		StartingSequenceNumber: startPosition.SequenceNumber,
		Timestamp:              startPosition.Timestamp,
	}
	shardIterArgs.StreamName, shardIterArgs.StreamARN = streamIdentifier(sc.kclConfig, sc.streamName)

	iterResp, err := sc.kc.GetShardIterator(ctx, shardIterArgs)
	if err != nil {
		return nil, err
	}

	return iterResp.ShardIterator, nil
}

// getRecords continuously poll one shard for data record
// Precondition: it currently has the lease on the shard.
func (sc *pollingShardConsumer) getRecords(ctx, stopping context.Context) error {
	renewing, stopRenewing := context.WithCancel(ctx)
	var renewal sync.WaitGroup
	defer func() {
		// end renewLease() and wait for a renewal in progress: finishing
		// after the release, it would lease the shard again with nobody
		// consuming it.
		stopRenewing()
		renewal.Wait()
		sc.releaseLease(ctx)
	}()

	log := sc.kclConfig.Logger

	// reads is cancelled on a shutdown or when the lease renewal fails (e.g.
	// another worker claimed the shard). It ends the waits between reads and a
	// Kinesis call in progress, including the SDK's own retries, so neither
	// holds up a shutdown or a handover; the check at the top of the loop then
	// handles it. It is set up before the first call, so a shutdown doesn't
	// wait for that one either.
	reads, stopReads := context.WithCancel(stopping)
	defer stopReads()
	// processing is what the record processor gets. A shutdown or a claim leaves
	// it alone, so the batch in progress can be finished.
	processing, stopProcessing := context.WithCancel(ctx)
	defer stopProcessing()

	shardIterator, err := sc.getShardIterator(reads)
	if err != nil {
		if reads.Err() != nil {
			// Shut down before the first read: the record processor hasn't
			// been initialised, so there is nothing to shut down.
			return nil
		}
		log.Errorf("Unable to get shard iterator for %s: %v", sc.shard.ID, err)
		return err
	}

	// Start processing events and notify record processor on shard and starting checkpoint
	input := &kcl.InitializationInput{
		Context:                processing,
		ShardId:                sc.shard.ID,
		ExtendedSequenceNumber: &kcl.ExtendedSequenceNumber{SequenceNumber: aws.String(sc.shard.GetCheckpoint())},
	}
	sc.recordProcessor.Initialize(input)

	recordCheckpointer := NewRecordProcessorCheckpoint(ctx, sc.shard, sc.checkpointer)
	retriedErrors := 0

	// define API call rate limit starting window
	sc.currTime = rateLimitTimeNow()
	sc.callsLeft = kinesisReadTPSLimit
	sc.bytesRead = 0
	sc.remBytes = MaxBytes

	// starting async lease renewal thread; a renewal failure cancels reads
	leaseRenewalErrChan := make(chan error, 1)
	renewal.Go(func() {
		err := sc.renewLease(ctx, renewing)
		leaseRenewalErrChan <- err
		if leaseLost(err) {
			stopProcessing()
		}
		stopReads()
	})
	// WithMaxRecords enforces the Kinesis range; the field can also be set
	// directly, or left unset in a hand-built config.
	maxRecords := sc.kclConfig.MaxRecords
	if maxRecords < 1 {
		maxRecords = config.DefaultMaxRecords
	}
	limit := int32(min(maxRecords, config.MaxMaxRecords))
	// GetRecords takes the ARN of the stream but not its name: the iterator
	// tells which stream it is.
	_, streamARN := streamIdentifier(sc.kclConfig, sc.streamName)
	// wait sleeps for d, or until reads is cancelled.
	wait := func(d time.Duration) {
		if d <= 0 {
			return
		}
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-reads.Done():
		}
	}
	for {
		// Checked before every read, including after each retry wait, so a
		// shutdown or a handover isn't held up until the retries run out.
		select {
		case leaseRenewalErr := <-leaseRenewalErrChan:
			if isShardClaimed(leaseRenewalErr) {
				sc.handOverClaimedShard(ctx, recordCheckpointer)
				return nil
			}
			if leaseRenewalErr != nil {
				return leaseRenewalErr
			}
			// The renewal was cancelled with ctx, and so was stopping.
		default:
		}
		if stopping.Err() != nil {
			sc.shutdownProcessor(ctx, kcl.REQUESTED, recordCheckpointer)
			return nil
		}

		getRecordsStartTime := time.Now()

		log.Debugf("Trying to read %d record from iterator: %v", limit, aws.ToString(shardIterator))

		// Get records from stream and retry as needed
		getRecordsArgs := &kinesis.GetRecordsInput{
			Limit:         aws.Int32(limit),
			ShardIterator: shardIterator,
			StreamARN:     streamARN,
		}
		getResp, coolDownPeriod, err := sc.callGetRecordsAPI(reads, getRecordsArgs)
		if err != nil && reads.Err() != nil {
			// Cancelled by a shutdown or a failed lease renewal.
			continue
		}
		if err != nil {
			// aws-sdk-go-v2 https://github.com/aws/aws-sdk-go-v2/blob/main/CHANGELOG.md#error-handling
			var throughputExceededErr *types.ProvisionedThroughputExceededException
			var kmsThrottlingErr *types.KMSThrottlingException
			if errors.As(err, &throughputExceededErr) {
				retriedErrors++
				if retriedErrors > sc.kclConfig.MaxRetryCount {
					log.Errorf("Throughput Exceeded Error: reached max retry count getting records from shard: %s, retryCount: %d, error: %+v",
						sc.shard.ID, retriedErrors, err)
					return err
				}
				// If there is insufficient provisioned throughput on the stream,
				// subsequent calls made within the next 1 second throw ProvisionedThroughputExceededException.
				// ref: https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html
				wait(sc.untilASecondAfter(sc.currTime))
				continue
			}
			if err == errLocalTPSExceeded {
				log.Infof("errLocalTPSExceeded so sleep for a second")
				wait(sc.untilASecondAfter(sc.currTime))
				continue
			}
			if err == errMaxBytesExceeded {
				log.Infof("errMaxBytesExceeded so sleep for %+v seconds", coolDownPeriod)
				wait(time.Duration(coolDownPeriod) * time.Second)
				continue
			}
			if errors.As(err, &kmsThrottlingErr) {
				log.Errorf("Error getting records from shard %v: %+v", sc.shard.ID, err)
				retriedErrors++
				// Greater than MaxRetryCount so we get the last retry
				if retriedErrors > sc.kclConfig.MaxRetryCount {
					log.Errorf("KMS Throttling Error: reached max retry count getting records from shard: %s, retryCount: %d, error: %+v",
						sc.shard.ID, retriedErrors, err)
					return err
				}
				// exponential backoff
				// https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Programming.Errors.html#Programming.Errors.RetryAndBackoff
				wait(time.Duration(math.Exp2(float64(retriedErrors))*100) * time.Millisecond)
				continue
			}
			var expiredIteratorErr *types.ExpiredIteratorException
			if errors.As(err, &expiredIteratorErr) {
				log.Infof("Iterator expired for shard %s, renewing iterator from checkpoint", sc.shard.ID)
				newIterator, iterErr := sc.getShardIterator(reads)
				if iterErr != nil && reads.Err() != nil {
					continue
				}
				if iterErr != nil {
					log.Errorf("Failed to renew iterator for shard %s: %+v", sc.shard.ID, iterErr)
					return iterErr
				}
				shardIterator = newIterator
				continue
			}
			log.Errorf("Error getting records from Kinesis that cannot be retried: %+v Request: %s", err, getRecordsArgs)
			return err
		}
		// reset the retry count after success
		retriedErrors = 0

		err = sc.processRecords(processing, getRecordsStartTime, getResp.Records, getResp.MillisBehindLatest, recordCheckpointer)
		if processing.Err() != nil {
			// The lease is lost or the shutdown has run out of time. The record
			// processor may have given up on the batch, even if it returned no
			// error, so this must not be taken for the end of the shard. The check
			// at the top of the loop ends the consumer.
			log.Infof("Processing records from shard %s was interrupted. Error: %+v", sc.shard.ID, err)
			continue
		}
		if err != nil {
			log.Errorf("Error processing records from shard %s: %+v", sc.shard.ID, err)
			return err
		}

		// The shard has been closed, so no new records can be read from it
		if getResp.NextShardIterator == nil {
			log.Infof("Shard %s closed", sc.shard.ID)
			sc.shutdownProcessor(ctx, kcl.TERMINATE, recordCheckpointer)
			return nil
		}
		shardIterator = getResp.NextShardIterator

		// Idle between each read, the user is responsible for checkpoint the progress
		// This value is only used when no records are returned; if records are returned, it should immediately
		// retrieve the next set of records.
		if len(getResp.Records) == 0 && aws.ToInt64(getResp.MillisBehindLatest) < int64(sc.kclConfig.IdleTimeBetweenReadsInMillis) {
			wait(time.Duration(sc.kclConfig.IdleTimeBetweenReadsInMillis) * time.Millisecond)
		}
	}
}

// untilASecondAfter returns how long until a second has passed since t.
func (sc *pollingShardConsumer) untilASecondAfter(t time.Time) time.Duration {
	return time.Second - time.Since(t)
}

func (sc *pollingShardConsumer) checkCoolOffPeriod() (int, error) {
	// Each shard can support up to a maximum total data read rate of 2 MB per second via GetRecords.
	// If a call to GetRecords returns 10 MB, subsequent calls made within the next 5 seconds throw an exception.
	// ref: https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html
	// check for overspending of byte budget from getRecords call
	currentTime := rateLimitTimeNow()
	secondsPassed := currentTime.Sub(sc.lastCheckTime).Seconds()
	sc.lastCheckTime = currentTime
	sc.remBytes += int(secondsPassed * MaxBytesPerSecond)

	if sc.remBytes > MaxBytes {
		sc.remBytes = MaxBytes
	}
	if sc.remBytes < 1 {
		// Wait until cool down period has passed to prevent ProvisionedThroughputExceededException
		coolDown := sc.bytesRead / MaxBytesPerSecond
		if sc.bytesRead%MaxBytesPerSecond > 0 {
			coolDown++
		}
		return coolDown, errMaxBytesExceeded
	} else {
		sc.remBytes -= sc.bytesRead
	}
	return 0, nil
}

func (sc *pollingShardConsumer) callGetRecordsAPI(ctx context.Context, gri *kinesis.GetRecordsInput) (*kinesis.GetRecordsOutput, int, error) {
	if sc.bytesRead != 0 {
		coolDownPeriod, err := sc.checkCoolOffPeriod()
		if err != nil {
			return nil, coolDownPeriod, err
		}
	}
	// every new second, we get a fresh set of calls
	if rateLimitTimeSince(sc.currTime) > time.Second {
		sc.callsLeft = kinesisReadTPSLimit
		sc.currTime = rateLimitTimeNow()
	}

	if sc.callsLeft < 1 {
		return nil, 0, errLocalTPSExceeded
	}
	getResp, err := sc.kc.GetRecords(ctx, gri)
	sc.callsLeft--

	if err != nil {
		return getResp, 0, err
	}

	// Calculate size of records from read transaction
	sc.bytesRead = 0
	for _, record := range getResp.Records {
		sc.bytesRead += len(record.Data)
	}
	if sc.lastCheckTime.IsZero() {
		sc.lastCheckTime = rateLimitTimeNow()
	}

	return getResp, 0, err
}

// renewLease renews the lease every LeaseRefreshWaitTime until renewing is
// cancelled (it then returns nil), or until the lease can't be renewed any more,
// and returns why. A renewal in progress is only cut off when ctx is cancelled
// or the lease has expired: one that was cut off may still be applied, after the lease has been released.
func (sc *pollingShardConsumer) renewLease(ctx, renewing context.Context) error {
	log := sc.kclConfig.Logger
	renewDuration := time.Duration(sc.kclConfig.LeaseRefreshWaitTime) * time.Millisecond
	for {
		timer := time.NewTimer(renewDuration)
		select {
		case <-timer.C:
			log.Debugf("Refreshing lease on shard: %s for worker: %s", sc.shard.ID, sc.consumerID)
			err := sc.renewHeldLease(ctx, sc.consumerID)
			if err != nil {
				if isShardClaimed(err) {
					// Expected with lease stealing: getRecords hands the shard over.
					log.Debugf("Shard %s was claimed by another worker, not renewing its lease", sc.shard.ID)
					return err
				}
				if sc.canRetryLeaseRenewal(err, time.Now().Add(renewDuration)) {
					log.Warnf("Error in refreshing lease on shard: %s for worker: %s, retrying while the lease is held. Error: %+v",
						sc.shard.ID, sc.consumerID, err)
					continue
				}
				// log and return error
				log.Errorf("Error in refreshing lease on shard: %s for worker: %s. Error: %+v",
					sc.shard.ID, sc.consumerID, err)
				return err
			}
			// log metric for renewed lease for worker
			sc.mService.LeaseRenewed(sc.shard.ID)
		case <-renewing.Done():
			// clean up timer resources
			if !timer.Stop() {
				<-timer.C
			}
			log.Debugf("renewLease was canceled")
			return nil
		}
	}
}

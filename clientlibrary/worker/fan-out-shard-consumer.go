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

// Package worker
package worker

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
)

const (
	// defaultSubscribeInterval is the least time between a successful
	// SubscribeToShard call and the next one for the same consumer and shard.
	// Kinesis refuses an earlier call with ResourceInUseException.
	// ref: https://docs.aws.amazon.com/kinesis/latest/APIReference/API_SubscribeToShard.html
	defaultSubscribeInterval = 5 * time.Second
	// defaultSubscribeBackoff is the backoff before the first retry of a failed
	// subscription. It doubles with every further retry, up to
	// maxSubscribeBackoff. With the default MaxRetryCount the retries take at
	// least 12 seconds, long enough to outlast the 5 seconds during which
	// Kinesis refuses to hand the subscription of a previous owner over.
	defaultSubscribeBackoff = time.Second
	maxSubscribeBackoff     = 10 * time.Second
	// latestMargin is how far before the server time of the first subscription
	// a consumer that started at LATEST resumes, see pinLatest. The server time
	// comes from the Date header, which has a resolution of a second.
	latestMargin = time.Second
)

var (
	errNoEventStream = errors.New("SubscribeToShard returned no event stream")
	errStreamEnded   = errors.New("the event stream ended without delivering an event")
)

// FanOutShardConsumer is  responsible for consuming data records of a (specified) shard.
// Note: FanOutShardConsumer only deal with one shard.
// For more info see: https://docs.aws.amazon.com/streams/latest/dev/enhanced-consumers.html
type FanOutShardConsumer struct {
	commonShardConsumer
	consumerARN string
	consumerID  string

	// Shortened by tests; zero means defaultSubscribeInterval and
	// defaultSubscribeBackoff.
	subscribeInterval time.Duration
	subscribeBackoff  time.Duration
}

// getRecords subscribes to a shard and reads events from it.
// Precondition: it currently has the lease on the shard.
//
// The lease is renewed in a separate goroutine, so a slow ProcessRecords
// doesn't lose the shard. The record processor is only called from this one.
func (sc *FanOutShardConsumer) getRecords(ctx, stopping context.Context) error {
	renewing, stopRenewing := context.WithCancel(ctx)
	var renewal sync.WaitGroup
	defer func() {
		// Wait for a renewal in progress: finishing after the release, it
		// would lease the shard again with nobody consuming it.
		stopRenewing()
		renewal.Wait()
		sc.releaseLease(ctx)
	}()

	log := sc.kclConfig.Logger

	// reads is cancelled on a shutdown or when the lease renewal ends (e.g.
	// another worker claimed the shard). It ends a SubscribeToShard call, a
	// backoff and the event stream, so none of them holds up a shutdown or a
	// handover; the check at the top of the loop then handles it.
	reads, stopReads := context.WithCancel(stopping)
	defer stopReads()
	// processing is what the record processor gets. A shutdown or a claim leaves
	// it alone, so the batch in progress can be finished.
	processing, stopProcessing := context.WithCancel(ctx)
	defer stopProcessing()

	startPosition, err := sc.getStartingPosition(reads)
	if err != nil {
		if reads.Err() != nil {
			return nil
		}
		log.Errorf("Unable to get the starting position for shard %s: %v", sc.shard.ID, err)
		return err
	}

	// The renewal starts before the first subscription, whose retries can take
	// longer than the lease. leaseEnded is filled before reads is cancelled.
	leaseEnded := make(chan error, 1)
	renewal.Go(func() {
		err := sc.renewLease(ctx, renewing)
		leaseEnded <- err
		if leaseLost(err) {
			stopProcessing()
		}
		stopReads()
	})

	sub := &shardSubscription{sc: sc, position: startPosition}
	defer sub.close()
	if err := sub.open(reads); err != nil {
		if reads.Err() == nil {
			return err
		}
		// Stopped before the first subscription: the record processor hasn't
		// been initialised, so there is nothing to shut down.
		select {
		case err := <-leaseEnded:
			return leaseEndError(err)
		default:
			return nil
		}
	}

	input := &kcl.InitializationInput{
		Context:                processing,
		ShardId:                sc.shard.ID,
		ExtendedSequenceNumber: &kcl.ExtendedSequenceNumber{SequenceNumber: aws.String(sc.shard.GetCheckpoint())},
	}
	sc.recordProcessor.Initialize(input)
	recordCheckpointer := NewRecordProcessorCheckpoint(ctx, sc.shard, sc.checkpointer)

	for {
		// Checked before every event and every subscription, so a shutdown or a
		// handover takes precedence over the events that are already waiting.
		select {
		case err := <-leaseEnded:
			if isShardClaimed(err) {
				sc.handOverClaimedShard(ctx, recordCheckpointer)
			}
			if err != nil {
				return leaseEndError(err)
			}
			// The renewal was cancelled with ctx, and so was stopping.
		default:
		}
		if stopping.Err() != nil {
			sc.shutdownProcessor(ctx, kcl.REQUESTED, recordCheckpointer)
			return nil
		}

		if sub.stream == nil {
			if err := sub.open(reads); err != nil && reads.Err() == nil {
				return err
			}
			continue
		}

		getRecordsStartTime := time.Now()
		var event types.SubscribeToShardEventStream
		var ok bool
		select {
		case <-reads.Done():
			continue
		case event, ok = <-sub.stream.Events():
		}
		if reads.Err() != nil {
			// Not processed, so the next owner of the shard reads it.
			continue
		}
		if !ok {
			if err := sub.ended(reads); err != nil && reads.Err() == nil {
				return err
			}
			continue
		}

		subEvent, ok := event.(*types.SubscribeToShardEventStreamMemberSubscribeToShardEvent)
		if !ok {
			log.Errorf("Received unexpected event type: %T", event)
			continue
		}
		err := sc.processRecords(processing, getRecordsStartTime, subEvent.Value.Records, subEvent.Value.MillisBehindLatest, recordCheckpointer)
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
		if subEvent.Value.ContinuationSequenceNumber == nil {
			log.Infof("Shard %s closed", sc.shard.ID)
			sc.shutdownProcessor(ctx, kcl.TERMINATE, recordCheckpointer)
			return nil
		}
		sub.advance(&subEvent.Value)
	}
}

// nextLeaseRefresh returns how long to wait before renewing the lease: until
// LeaseRefreshPeriodMillis before it expires. With lease stealing it waits at
// most LeaseRefreshWaitTime, like the polling consumer, since a renewal is how
// the owner notices that another worker has claimed the shard.
func (sc *FanOutShardConsumer) nextLeaseRefresh() time.Duration {
	wait := time.Until(sc.shard.GetLeaseTimeout().Add(-time.Duration(sc.kclConfig.LeaseRefreshPeriodMillis) * time.Millisecond))
	if sc.kclConfig.EnableLeaseStealing {
		wait = min(wait, time.Duration(sc.kclConfig.LeaseRefreshWaitTime)*time.Millisecond)
	}
	return wait
}

// renewLease renews the lease on nextLeaseRefresh's schedule until renewing is
// cancelled (it then returns nil), or until the lease can't be renewed any
// more, and returns why. A renewal in progress is only cut off when ctx is
// cancelled: one that was cut off may still be applied, after the lease has been
// released.
func (sc *FanOutShardConsumer) renewLease(ctx, renewing context.Context) error {
	next := sc.nextLeaseRefresh()
	for {
		if !sleep(renewing, next) {
			return nil
		}
		var err error
		if next, err = sc.refreshLease(ctx); err != nil {
			return err
		}
	}
}

// refreshLease renews the lease once. It returns how long to wait before the
// next renewal, or an error when the consumer must stop. A failure that can be
// retried while the lease is still held is not returned.
func (sc *FanOutShardConsumer) refreshLease(ctx context.Context) (next time.Duration, err error) {
	log := sc.kclConfig.Logger
	log.Debugf("Refreshing lease on shard: %s for worker: %s", sc.shard.ID, sc.consumerID)
	err = sc.checkpointer.GetLease(ctx, sc.shard, sc.consumerID)
	if err == nil {
		// log metric for renewed lease for worker
		sc.mService.LeaseRenewed(sc.shard.ID)
		return sc.nextLeaseRefresh(), nil
	}
	if isShardClaimed(err) {
		// Expected with lease stealing: getRecords hands the shard over.
		log.Debugf("Shard %s was claimed by another worker, not renewing its lease", sc.shard.ID)
		return 0, err
	}
	if errors.As(err, &chk.ErrLeaseNotAcquired{}) {
		log.Warnf("Failed in acquiring lease on shard: %s for worker: %s", sc.shard.ID, sc.consumerID)
		return 0, err
	}
	retryIn := time.Duration(sc.kclConfig.LeaseRefreshWaitTime) * time.Millisecond
	if sc.canRetryLeaseRenewal(err, time.Now().Add(retryIn)) {
		log.Warnf("Error in refreshing lease on shard: %s for worker: %s, retrying while the lease is held. Error: %+v", sc.shard.ID, sc.consumerID, err)
		return retryIn, nil
	}
	log.Errorf("Error in refreshing lease on shard: %s for worker: %s. Error: %+v", sc.shard.ID, sc.consumerID, err)
	return 0, err
}

// leaseEndError returns what getRecords returns once the lease renewal ended
// with err. A lease that moved to another worker is not a failure.
func leaseEndError(err error) error {
	if isShardClaimed(err) || errors.As(err, &chk.ErrLeaseNotAcquired{}) {
		return nil
	}
	return err
}

func (sc *FanOutShardConsumer) subscribeToShard(ctx context.Context, position *types.StartingPosition) (*kinesis.SubscribeToShardOutput, error) {
	return sc.kc.SubscribeToShard(ctx, &kinesis.SubscribeToShardInput{
		ConsumerARN:      &sc.consumerARN,
		ShardId:          &sc.shard.ID,
		StartingPosition: position,
	})
}

// shardSubscription is a consumer's subscription to its shard over the event
// streams that make it up: Kinesis ends a stream after 5 minutes, and the next
// one starts where the last one got to. At most one stream is open at a time.
type shardSubscription struct {
	sc *FanOutShardConsumer
	// stream is the open event stream, nil between subscriptions.
	stream *kinesis.SubscribeToShardEventStream
	// position is where the next stream starts. Until the first event it is
	// the starting position of the consumer; no record has been delivered from
	// there, so reading from it again neither skips nor repeats any. From then
	// on it is after the last event that was processed.
	position *types.StartingPosition
	// subscribedAt is when stream, or the last one, was opened.
	subscribedAt time.Time
	// delivered tells whether that stream has delivered an event.
	delivered bool
	// retries counts the failures since the last event.
	retries int
}

// open subscribes to the shard at s.position, retrying as failed does. The
// error is that of the last attempt, or of ctx when it was cancelled.
func (s *shardSubscription) open(ctx context.Context) error {
	interval := s.sc.subscribeInterval
	if interval == 0 {
		interval = defaultSubscribeInterval
	}
	for {
		// Streams that end early would otherwise be reopened in a tight loop,
		// and refused with ResourceInUseException.
		if !s.subscribedAt.IsZero() && !sleep(ctx, time.Until(s.subscribedAt.Add(interval))) {
			return ctx.Err()
		}
		out, err := s.sc.subscribeToShard(ctx, s.position)
		if err == nil && out.GetStream() == nil {
			err = errNoEventStream
		}
		if err == nil {
			s.stream = out.GetStream()
			s.subscribedAt = time.Now()
			s.delivered = false
			s.pinLatest(out)
			return nil
		}
		if err := s.failed(ctx, fmt.Errorf("subscribing to the shard: %w", err)); err != nil {
			return err
		}
	}
}

// close closes the open stream, if any.
func (s *shardSubscription) close() {
	if s.stream == nil {
		return
	}
	// Close returns the error the stream ended with, if any. ended has handled
	// it, unless the consumer is stopping and it no longer matters.
	if err := s.stream.Close(); err != nil {
		s.sc.kclConfig.Logger.Debugf("Closed event stream for shard %s, which had failed: %v", s.sc.shard.ID, err)
	}
	s.stream = nil
}

// ended closes the stream after it stopped delivering events. It returns nil
// when the caller is to open the next one, having waited if this one failed.
func (s *shardSubscription) ended(ctx context.Context) error {
	err := s.stream.Err()
	s.close()
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case err != nil:
		return s.failed(ctx, fmt.Errorf("reading the event stream: %w", err))
	case !s.delivered && time.Since(s.subscribedAt) < defaultSubscribeInterval:
		// A stream that lasted is not a failure, even if nothing came: Kinesis
		// sends events without records on an idle shard, but emulators may not.
		return s.failed(ctx, errStreamEnded)
	}
	s.sc.kclConfig.Logger.Debugf("Event stream ended, refreshing subscription on shard: %s for worker: %s", s.sc.shard.ID, s.sc.consumerID)
	return nil
}

// failed handles a failed subscription or event stream. It returns nil after a
// backoff when another attempt is due, and otherwise the error to stop with:
// err when it can't be retried or MaxRetryCount is exceeded, or that of ctx.
func (s *shardSubscription) failed(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	log, shardID := s.sc.kclConfig.Logger, s.sc.shard.ID
	if !isRetryableKinesisError(err) {
		log.Errorf("Subscription to shard %s failed and cannot be retried: %+v", shardID, err)
		return err
	}
	s.retries++
	if s.retries > s.sc.kclConfig.MaxRetryCount {
		log.Errorf("Subscription to shard %s failed: reached max retry count, retryCount: %d, error: %+v", shardID, s.retries, err)
		return err
	}
	delay := s.backoff()
	log.Warnf("Subscription to shard %s failed, retrying in %s, retryCount: %d, error: %+v", shardID, delay, s.retries, err)
	if !sleep(ctx, delay) {
		return ctx.Err()
	}
	return nil
}

// backoff returns the delay before retry number s.retries: exponential, with
// the upper half random so that the consumers of many shards, which often fail
// together, don't retry together.
func (s *shardSubscription) backoff() time.Duration {
	delay := s.sc.subscribeBackoff
	if delay == 0 {
		delay = defaultSubscribeBackoff
	}
	for i := 1; i < s.retries && delay < maxSubscribeBackoff; i++ {
		delay *= 2
	}
	delay = min(delay, maxSubscribeBackoff)
	jitter, err := rand.Int(rand.Reader, big.NewInt(int64(delay/2)+1))
	if err != nil {
		return delay
	}
	return delay/2 + time.Duration(jitter.Int64())
}

// advance moves the position past an event that has been processed. The
// continuation sequence number also advances while no records are written.
func (s *shardSubscription) advance(event *types.SubscribeToShardEvent) {
	s.delivered = true
	s.retries = 0
	next := aws.ToString(event.ContinuationSequenceNumber)
	if next == "" && len(event.Records) > 0 {
		next = aws.ToString(event.Records[len(event.Records)-1].SequenceNumber)
	}
	if next == "" {
		return
	}
	s.position = &types.StartingPosition{
		Type:           types.ShardIteratorTypeAfterSequenceNumber,
		SequenceNumber: aws.String(next),
	}
}

// pinLatest replaces the position LATEST once a stream has been opened there.
// If the stream ends before its first event, LATEST would by then be a later
// position, and the records written in between would be skipped. Kinesis
// doesn't tell which sequence number LATEST stood for, so the closest that can
// be done is to resume at the time of the subscription, by the clock of the
// server as records are stamped by it too, less latestMargin. That can deliver
// records written up to about two seconds before the subscription, which is
// harmless; skipping one is not.
//
// This only lasts as long as the consumer: one that stops before its first
// checkpoint starts at LATEST again. Nor is LATEST pinned by a subscription
// that failed, since the consumer hasn't started reading then.
func (s *shardSubscription) pinLatest(out *kinesis.SubscribeToShardOutput) {
	if s.position.Type != types.ShardIteratorTypeLatest {
		return
	}
	subscribed, ok := awsmiddleware.GetServerTime(out.ResultMetadata)
	if !ok {
		subscribed = s.subscribedAt
	}
	s.position = &types.StartingPosition{
		Type:      types.ShardIteratorTypeAtTimestamp,
		Timestamp: aws.Time(subscribed.Add(-latestMargin)),
	}
}

// retryableKinesisErrorCodes are the errors of SubscribeToShard, of its event
// stream, or of the calls that look the consumer up, that pass with time, besides
// those the SDK knows to (throttling and HTTP 5xx). An error in the stream has no
// HTTP status to go by.
var retryableKinesisErrorCodes = map[string]bool{
	// The last subscription is less than 5 seconds old, or another consumer
	// took the subscription over.
	"ResourceInUseException":   true,
	"LimitExceededException":   true,
	"KMSThrottlingException":   true,
	"InternalFailureException": true,
	"InternalFailure":          true,
	"InternalError":            true,
	"InternalServerError":      true,
	"ServiceUnavailable":       true,
}

// isRetryableKinesisError reports whether to try again after err. An error that
// isn't an answer from Kinesis (a lost connection, a truncated response,
// credentials that couldn't be fetched) is taken to be transient; the callers
// bound the retries in case it isn't.
func isRetryableKinesisError(err error) bool {
	var apiErr interface{ ErrorCode() string }
	if !errors.As(err, &apiErr) || retryableKinesisErrorCodes[apiErr.ErrorCode()] {
		return true
	}
	return retry.IsErrorRetryables(retry.DefaultRetryables).IsErrorRetryable(err).Bool()
}

// sleep waits for d. It returns false at once when ctx is cancelled.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

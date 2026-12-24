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

// Package worker implements the Worker orchestrator for consuming Amazon Kinesis data streams.
//
// The Worker coordinates shard discovery, lease management, and record processing.
// It spins up goroutine-based consumers for each assigned shard using either polling
// (GetRecords API) or enhanced fan-out (SubscribeToShard API) strategies.
//
// The implementation is derived from https://github.com/patrobinson/gokini
package worker

import (
	"context"
	"crypto/rand"
	"errors"
	"math/big"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	"github.com/ODudek/go-kcl/clientlibrary/config"
	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
	"github.com/ODudek/go-kcl/clientlibrary/metrics"
	par "github.com/ODudek/go-kcl/clientlibrary/partition"
)

// Worker is the high level class that Kinesis applications use to start processing data. It initializes and oversees
// different components (e.g. syncing shard and lease information, tracking shard assignments, and processing data from
// the shards).
type Worker struct {
	streamName  string
	workerID    string
	consumerARN string

	processorFactory kcl.IRecordProcessorFactory
	kclConfig        *config.KinesisClientLibConfiguration
	kc               *kinesis.Client
	checkpointer     chk.Checkpointer
	mService         metrics.MonitoringService

	stop      *chan struct{}
	waitGroup *sync.WaitGroup
	done      bool

	randomSeed int64

	shardStatus map[string]*par.ShardStatus

	// consumers holds the IDs of the shards a consumer goroutine is reading.
	// It, not the lease owner in shardStatus, tells which shards this worker
	// is consuming: the owner is also read back from the checkpointer, which
	// can still name this worker after a consumer exited and failed to release
	// its lease.
	consumersMu sync.Mutex
	consumers   map[string]bool
	// shardEnded wakes eventLoop when a consumer has processed its shard to the
	// end, so the child shards are leased at once. It has room for one signal:
	// one iteration covers every shard that ended before it.
	shardEnded chan struct{}

	// lineage is what the last refresh in acquireLeases learned about the
	// shards' ancestors. Only eventLoop uses it.
	lineage *lineage
	// delistedShards holds the shards that have left the stream and whose row
	// in the lease table is still to be removed (see removeDelistedShards).
	// Only eventLoop uses it.
	delistedShards map[string]bool
}

var (
	// ErrNoKinesisClient is returned by Start when no Kinesis client was set
	// with WithKinesis.
	ErrNoKinesisClient = errors.New("no Kinesis client: set one with WithKinesis (awsclients.NewKinesisClient builds one from the KCL configuration)")
	// ErrNoCheckpointer is returned by Start when no checkpointer was set with
	// WithCheckpointer.
	ErrNoCheckpointer = errors.New("no checkpointer: set one with WithCheckpointer (checkpoint/redis or checkpoint/dynamodb)")
)

// NewWorker constructs a Worker instance for processing Kinesis stream data.
// Set its Kinesis client with WithKinesis and its checkpointer with
// WithCheckpointer before calling Start.
func NewWorker(factory kcl.IRecordProcessorFactory, kclConfig *config.KinesisClientLibConfiguration) *Worker {
	mService := kclConfig.MonitoringService
	if mService == nil {
		// Replaces nil with noop monitor service (not emitting any metrics).
		mService = metrics.NoopMonitoringService{}
	}

	return &Worker{
		streamName:       kclConfig.StreamName,
		workerID:         kclConfig.WorkerID,
		processorFactory: factory,
		kclConfig:        kclConfig,
		mService:         mService,
		done:             false,
		randomSeed:       time.Now().UTC().UnixNano(),
	}
}

// WithKinesis sets the Kinesis client the worker reads through (required).
// Returns the Worker for method chaining.
func (w *Worker) WithKinesis(svc *kinesis.Client) *Worker {
	w.kc = svc
	return w
}

// WithCheckpointer sets the checkpointer that stores leases and checkpoints
// (required), e.g. from checkpoint/redis or checkpoint/dynamodb.
// Returns the Worker for method chaining.
func (w *Worker) WithCheckpointer(checker chk.Checkpointer) *Worker {
	w.checkpointer = checker
	return w
}

// Start initializes the worker and begins consuming data from the stream.
func (w *Worker) Start() error {
	log := w.kclConfig.Logger
	if err := w.initialize(); err != nil {
		log.Errorf("Failed to initialize Worker: %+v", err)
		return err
	}

	// Start monitoring service
	log.Infof("Starting monitoring service.")
	if err := w.mService.Start(); err != nil {
		log.Errorf("Failed to start monitoring service: %+v", err)
		return err
	}

	log.Infof("Starting worker event loop.")
	w.waitGroup.Add(1)
	go func() {
		defer w.waitGroup.Done()
		// entering event loop
		w.eventLoop()
	}()
	return nil
}

// Shutdown signals worker to shut down. Worker will try initiating shutdown of all record processors.
func (w *Worker) Shutdown() {
	log := w.kclConfig.Logger
	log.Infof("Worker shutdown in requested.")

	if w.done || w.stop == nil {
		return
	}

	close(*w.stop)
	w.done = true
	w.waitGroup.Wait()

	w.mService.Shutdown()
	log.Infof("Worker loop is complete. Exiting from worker.")
}

// initialize
func (w *Worker) initialize() error {
	log := w.kclConfig.Logger
	log.Infof("Worker initialization in progress...")

	if w.kc == nil {
		return ErrNoKinesisClient
	}
	if w.checkpointer == nil {
		return ErrNoCheckpointer
	}

	if w.kclConfig.EnableEnhancedFanOutConsumer {
		log.Debugf("Enhanced fan-out is enabled")
		w.consumerARN = w.kclConfig.EnhancedFanOutConsumerARN
		if w.consumerARN == "" {
			var err error
			w.consumerARN, err = w.fetchConsumerARNWithRetry()
			if err != nil {
				log.Errorf("Failed to fetch consumer ARN for: %s, %v", w.kclConfig.EnhancedFanOutConsumerName, err)
				return err
			}
		}
	}

	err := w.mService.Init(w.kclConfig.ApplicationName, w.streamName, w.workerID)
	if err != nil {
		log.Errorf("Failed to start monitoring service: %+v", err)
	}

	log.Infof("Initializing Checkpointer")
	if err := w.checkpointer.Init(); err != nil {
		log.Errorf("Failed to start Checkpointer: %+v", err)
		return err
	}

	w.shardStatus = make(map[string]*par.ShardStatus)
	w.consumers = make(map[string]bool)
	w.shardEnded = make(chan struct{}, 1)
	w.delistedShards = make(map[string]bool)
	w.lineage = nil

	stopChan := make(chan struct{})
	w.stop = &stopChan

	w.waitGroup = &sync.WaitGroup{}

	log.Infof("Initialization complete.")

	return nil
}

// newShardConsumer creates shard consumer for the specified shard.
// startAtTrimHorizon is explained in commonShardConsumer.
func (w *Worker) newShardConsumer(shard *par.ShardStatus, startAtTrimHorizon bool) shardConsumer {
	common := commonShardConsumer{
		shard:              shard,
		kc:                 w.kc,
		checkpointer:       w.checkpointer,
		recordProcessor:    w.processorFactory.CreateProcessor(),
		kclConfig:          w.kclConfig,
		mService:           w.mService,
		startAtTrimHorizon: startAtTrimHorizon,
	}
	if w.kclConfig.EnableEnhancedFanOutConsumer {
		w.kclConfig.Logger.Infof("Start enhanced fan-out shard consumer for shard: %v", shard.ID)
		return &FanOutShardConsumer{
			commonShardConsumer: common,
			consumerARN:         w.consumerARN,
			consumerID:          w.workerID,
			stop:                w.stop,
		}
	}
	w.kclConfig.Logger.Infof("Start polling shard consumer for shard: %v", shard.ID)
	return &PollingShardConsumer{
		commonShardConsumer: common,
		streamName:          w.streamName,
		consumerID:          w.workerID,
		stop:                w.stop,
		mService:            w.mService,
	}
}

// eventLoop
func (w *Worker) eventLoop() {
	log := w.kclConfig.Logger

	var foundShards int
	first, acquired, blocked := true, false, false
	// shardEnded is set from the moment a consumer reports the end of its shard
	// until the shards have been synced.
	shardEnded := false
	for {
		shardSyncSleep := nextLoopDelayMillis(w.kclConfig, first, acquired, blocked)
		first = false

		select {
		case <-*w.stop:
			log.Infof("Shutting down...")
			return
		case <-time.After(time.Duration(shardSyncSleep) * time.Millisecond):
			log.Debugf("Waited %d ms to sync shards...", shardSyncSleep)
		case <-w.shardEnded:
			log.Debugf("A shard was processed to its end, syncing shards now")
			shardEnded = true
			// The delay above may be a full ShardSyncIntervalMillis; a failed
			// sync is retried sooner, since child shards are waiting.
			shardSyncSleep = nextLoopDelayMillis(w.kclConfig, false, true, blocked)
			select {
			case <-*w.stop:
				log.Infof("Shutting down...")
				return
			default:
			}
		}

		var ok bool
		foundShards, ok = w.syncShards(foundShards, shardSyncSleep)
		if !ok {
			// Keep the short delay while a claim is pending or a shard has just
			// ended, so a failed shard sync doesn't push the claimed shard or
			// the child shards back a full ShardSyncInterval.
			acquired = w.wantsQuickLoop(shardEnded)
			continue
		}
		shardEnded = false

		tookLease := false
		for _, shard := range w.acquireLeases() {
			tookLease = true
			w.startConsumer(shard)
		}

		if w.kclConfig.EnableLeaseStealing {
			err := w.rebalance()
			if err != nil {
				log.Warnf("Error in rebalance: %+v", err)
			}
		}
		acquired = w.wantsQuickLoop(tookLease)
		blocked = w.hasBlockedShards()
	}
}

// wantsQuickLoop reports whether eventLoop should come back after
// LeaseAcquisitionIntervalMillis instead of ShardSyncIntervalMillis: after an
// iteration that took a lease, or while this worker has a lease-stealing claim
// pending, since the claimed shard is taken as soon as its owner releases it.
func (w *Worker) wantsQuickLoop(tookLease bool) bool {
	return tookLease || (w.kclConfig.EnableLeaseStealing && w.livePendingClaims() > 0)
}

// startConsumer reads a just-leased shard in a new goroutine. The shard counts
// as consumed from now until the consumer has exited and released its lease,
// so the next eventLoop iteration leases it again if the consumer stopped.
func (w *Worker) startConsumer(shard *par.ShardStatus) {
	w.setConsuming(shard.ID, true)
	startAtTrimHorizon := w.currentLineage().startsAtTrimHorizon(shard)
	w.waitGroup.Add(1)
	go func() {
		defer w.waitGroup.Done()
		defer w.consumerExited(shard)
		if err := w.newShardConsumer(shard, startAtTrimHorizon).getRecords(); err != nil {
			w.kclConfig.Logger.Errorf("Error in getRecords: %+v", err)
		}
	}()
}

// consumerExited marks the shard as no longer consumed and, if it was processed
// to its end, wakes eventLoop to lease the child shards. The order matters:
// eventLoop reads the stored checkpoint of the shards this worker doesn't
// consume, and children wait until that one says SHARD_END.
//
// A SHARD_END that couldn't be stored doesn't wake eventLoop: the record
// processor's checkpointer takes it back from memory. The shard is then leased
// and read again at the normal intervals, so a store that keeps failing doesn't
// make eventLoop spin.
func (w *Worker) consumerExited(shard *par.ShardStatus) {
	w.setConsuming(shard.ID, false)
	if shard.GetCheckpoint() != chk.ShardEnd {
		return
	}

	select {
	case w.shardEnded <- struct{}{}:
	default: // a wake-up is already pending
	}
}

func (w *Worker) setConsuming(shardID string, consuming bool) {
	w.consumersMu.Lock()
	defer w.consumersMu.Unlock()
	if consuming {
		w.consumers[shardID] = true
	} else {
		delete(w.consumers, shardID)
	}
}

func (w *Worker) isConsuming(shardID string) bool {
	w.consumersMu.Lock()
	defer w.consumersMu.Unlock()
	return w.consumers[shardID]
}

// acquireLeases leases free shards until this worker holds its fair share (see
// leaseShare) and returns the shards it acquired; the caller starts their
// consumers. Taking the whole share in one iteration, rather than one shard per
// iteration, is what lets more shards and more workers actually speed
// consumption up. Shards are visited in map order, which Go randomises, so
// workers that start together spread over the shards instead of racing for the
// same ones; GetLease is conditional, and rebalance evens out the rest.
//
// A shard this worker does not consume is leased even when its owner is this
// worker: that lease was left behind by a consumer that exited and failed to
// release it, and GetLease renews it like any lease of this worker's own.
//
// A child shard is left alone until its parents have been processed to the end
// (see lineage). Waiting here, before leasing it, means that no lease is held
// meanwhile, and that a worker at MaxLeasesForWorker can't be stuck holding a
// child whose parent nobody can lease.
func (w *Worker) acquireLeases() []*par.ShardStatus {
	log := w.kclConfig.Logger

	w.refreshShards()
	lineage := w.currentLineage()

	held, target := w.leaseShare()
	var acquired []*par.ShardStatus
	for _, shard := range w.shardStatus {
		if held >= target {
			break
		}
		// already consumed, unreadable, or closed and fully processed
		if w.isConsuming(shard.ID) || lineage.unreadable[shard.ID] || shard.GetCheckpoint() == chk.ShardEnd {
			continue
		}
		if !lineage.leasable(shard) {
			log.Debugf("Not leasing shard %s: it waits for a parent shard, or was closed before this application started", shard.ID)
			continue
		}

		var stealShard bool
		if w.kclConfig.EnableLeaseStealing && shard.GetClaimRequest() != "" {
			upcomingStealingInterval := time.Now().UTC().Add(time.Duration(w.kclConfig.LeaseStealingIntervalMillis) * time.Millisecond)
			if shard.GetLeaseTimeout().Before(upcomingStealingInterval) && !shard.IsClaimRequestExpired(w.kclConfig) {
				if shard.GetClaimRequest() == w.workerID {
					stealShard = true
					log.Debugf("Stealing shard: %s", shard.ID)
				} else {
					log.Debugf("Shard being stolen: %s", shard.ID)
					continue
				}
			}
		}

		if err := w.checkpointer.GetLease(shard, w.workerID); err != nil {
			// cannot get lease on the shard. Another worker's claim is expected
			// with lease stealing: the Redis release keeps the lease timeout, so
			// a released, claimed shard isn't always skipped above.
			if !errors.As(err, &chk.ErrLeaseNotAcquired{}) && !isShardClaimed(err) {
				log.Errorf("Cannot get lease: %+v", err)
			}
			continue
		}

		if stealShard {
			log.Debugf("Successfully stole shard: %+v", shard.ID)
		}

		// log metrics on got lease
		w.mService.LeaseGained(shard.ID)
		acquired = append(acquired, shard)
		held++
	}
	return acquired
}

// refreshShards reads the leases of every shard this worker does not consume,
// so the share counts the workers that hold leases right now, and starts a new
// lineage from them.
func (w *Worker) refreshShards() {
	w.lineage = w.newLineage()
	for _, shard := range w.shardStatus {
		if w.isConsuming(shard.ID) {
			w.lineage.consumed[shard.ID] = true
			continue
		}
		err := w.checkpointer.FetchCheckpoint(shard)
		switch {
		case err == nil:
		case errors.Is(err, chk.ErrSequenceIDNotFound):
			// Not an error: the shard has no checkpoint yet. Drop the one in
			// memory, which a consumer may have left behind when it failed to
			// store it. A SHARD_END kept that way would hide the shard from
			// acquireLeases for good and release its children too early.
			if shard.GetCheckpoint() == chk.ShardEnd {
				row, err := fetchRow(w.checkpointer, shard.ID)
				if err != nil {
					w.kclConfig.Logger.Warnf("Couldn't fetch the lease of shard %s: %+v", shard.ID, err)
					w.lineage.unreadable[shard.ID] = true
					continue
				}
				if !hasRow(row) {
					// Another worker saw the finished shard leave the stream
					// first, and removed its row. Don't start it again.
					continue
				}
			}
			shard.SetCheckpoint("")
		default:
			w.kclConfig.Logger.Warnf("Couldn't fetch checkpoint: %+v", err)
			w.lineage.unreadable[shard.ID] = true
		}
	}
}

// activeWorkers returns the open shards each active worker holds, keyed by
// worker ID, and the number of open shards. A worker is active while it holds
// an unexpired lease (an unknown timeout counts as unexpired); this worker is
// always active, and its shards are the ones it consumes. A lease of this
// worker's own on a shard it does not consume, and a shard whose lease has
// expired, belong to nobody: they are free for acquireLeases.
//
// A free shard that acquireLeases wouldn't take, because it waits for a parent
// or was closed before the application started, is not counted as open: it is
// no load to share yet, and rebalance must not wait for it to be leased. One
// that is held anyway counts for its holder; older versions of this library
// lease a child shard first and then wait for its parent.
//
// leaseShare and rebalance both count workers through this, so the claiming
// side and the acquiring side agree on how many workers there are.
func (w *Worker) activeWorkers() (workers map[string][]*par.ShardStatus, open int) {
	now := time.Now()
	lineage := w.currentLineage()
	workers = map[string][]*par.ShardStatus{w.workerID: nil}
	for _, shard := range w.shardStatus {
		if shard.GetCheckpoint() == chk.ShardEnd {
			continue
		}
		holder := w.leaseHolder(shard, now)
		if holder == "" && !lineage.leasable(shard) {
			continue
		}
		open++
		if holder != "" {
			workers[holder] = append(workers[holder], shard)
		}
	}
	return workers, open
}

// leaseHolder returns the worker the shard counts for (see activeWorkers), or
// "" when it is free.
func (w *Worker) leaseHolder(shard *par.ShardStatus, now time.Time) string {
	if w.isConsuming(shard.ID) {
		return w.workerID
	}
	owner := shard.GetLeaseOwner()
	if owner == w.workerID {
		// left behind by a failed release; acquireLeases leases it again
		return ""
	}
	if timeout := shard.GetLeaseTimeout(); !timeout.IsZero() && !timeout.After(now) {
		return ""
	}
	return owner
}

// hasBlockedShards reports whether a free shard is waiting for a parent.
// eventLoop then comes back after ParentShardPollIntervalMillis, since the
// parent may be finished by another worker.
func (w *Worker) hasBlockedShards() bool {
	now := time.Now()
	lineage := w.currentLineage()
	for _, shard := range w.shardStatus {
		if shard.GetCheckpoint() != chk.ShardEnd && w.leaseHolder(shard, now) == "" &&
			lineage.consumable(shard) && lineage.blocked(shard) {
			return true
		}
	}
	return false
}

// leaseShare returns how many open shards this worker consumes and how many it
// should: ceil(open shards / active workers), capped at MaxLeasesForWorker.
// Rounding up makes acquireLeases take every free shard between the workers.
func (w *Worker) leaseShare() (held, target int) {
	workers, open := w.activeWorkers()
	held = len(workers[w.workerID])
	target = (open + len(workers) - 1) / len(workers)
	if target > w.kclConfig.MaxLeasesForWorker {
		target = w.kclConfig.MaxLeasesForWorker
	}
	return held, target
}

// livePendingClaims counts the open shards this worker has claimed for lease
// stealing and doesn't consume yet, with a claim that hasn't expired. An
// expired claim no longer reserves the shard, so it must not block a new one.
func (w *Worker) livePendingClaims() int {
	pending := 0
	for _, shard := range w.shardStatus {
		if shard.GetCheckpoint() == chk.ShardEnd || w.isConsuming(shard.ID) {
			continue
		}
		if shard.GetClaimRequest() == w.workerID && !shard.IsClaimRequestExpired(w.kclConfig) {
			pending++
		}
	}
	return pending
}

// nextLoopDelayMillis is how long eventLoop waits before its next shard sync:
// nothing before the first one, so a starting worker leases and reads at once;
// LeaseAcquisitionIntervalMillis after an iteration that took a lease or left a
// lease-stealing claim pending, so shards contended, released or handed over
// meanwhile follow within seconds; ParentShardPollIntervalMillis while a shard
// is blocked by a parent, which another worker may be about to finish;
// ShardSyncIntervalMillis otherwise. The shortest one that applies is used. All
// get [-50%, +50%] jitter: workers that start together then do not call Kinesis
// ListShards in lockstep and hit the API limit, and on average the period stays
// the same.
func nextLoopDelayMillis(cfg *config.KinesisClientLibConfiguration, first, acquired, blocked bool) int {
	if first {
		return 0
	}
	interval := cfg.ShardSyncIntervalMillis
	if acquired && cfg.LeaseAcquisitionIntervalMillis > 0 && cfg.LeaseAcquisitionIntervalMillis < interval {
		interval = cfg.LeaseAcquisitionIntervalMillis
	}
	if blocked && cfg.ParentShardPollIntervalMillis > 0 && cfg.ParentShardPollIntervalMillis < interval {
		interval = cfg.ParentShardPollIntervalMillis
	}
	rnd, _ := rand.Int(rand.Reader, big.NewInt(int64(interval)))
	return interval/2 + int(rnd.Int64())
}

// rebalance claims shards from other workers, for lease stealing, until this
// worker would hold its share: floor(open shards / active workers), capped at
// MaxLeasesForWorker. It counts the shards it consumes and its live pending
// claims, so it never claims more than it will take. Each claim goes to the
// worker that is furthest above that share, recomputed after every claim, and
// a worker is never taken below it.
//
// The share is rounded down here and up in leaseShare: claiming up to the
// rounded-up share would make workers keep taking shards from each other when
// the shards don't divide evenly, while acquireLeases, aiming for the rounded-up
// share, always takes the shards claimed here.
//
// MaxLeasesToStealAtOneTime caps the claims in flight; 0 means no cap beyond
// the share.
//
// Because the share is rounded down, a worker above the rounded-up share is
// not relieved while every other worker sits exactly at the rounded-down one:
// with 10 shards over 4 workers, 4/2/2/2 is stable. That's hard to reach in
// practice, and the next worker that joins evens it out.
func (w *Worker) rebalance() error {
	log := w.kclConfig.Logger

	// Refreshes the lease owners and claims from the checkpointer before
	// counting (syncLeases).
	if _, err := w.checkpointer.ListActiveWorkers(w.shardStatus); err != nil {
		log.Debugf("Error listing workers. workerID: %s. Error: %+v ", w.workerID, err)
		return err
	}

	workers, open := w.activeWorkers()
	assigned := 0
	for _, shards := range workers {
		assigned += len(shards)
	}
	// A free shard (no owner, an expired lease, or a lease of this worker's
	// own it doesn't consume) is picked up by the lease path in eventLoop;
	// stealing while one exists would only move load that is about to even
	// out on its own.
	if assigned < open {
		log.Debugf("Not all shards are allocated, not stealing any. workerID: %s", w.workerID)
		return nil
	}

	share := open / len(workers)
	if share > w.kclConfig.MaxLeasesForWorker {
		share = w.kclConfig.MaxLeasesForWorker
	}
	pending := w.livePendingClaims()
	deficit := share - len(workers[w.workerID]) - pending
	if limit := w.kclConfig.MaxLeasesToStealAtOneTime; limit > 0 && limit-pending < deficit {
		deficit = limit - pending
	}
	if deficit <= 0 {
		log.Debugf("We have enough shards, not attempting to steal any. workerID: %s", w.workerID)
		return nil
	}

	// How many shards each other worker would still have once the shards
	// claimed from it (by this worker or anyone else) move away, and which of
	// its shards can still be claimed.
	//
	// Any claim on these shards is live: a claim only expires once the lease
	// itself has been expired for LeaseStealingClaimTimeoutMillis (see
	// IsClaimRequestExpired), and a shard with an expired lease is free, so
	// activeWorkers doesn't list it under any worker. A claimer that dies
	// therefore leaves a free shard behind, which acquireLeases picks up.
	//
	// A blocked shard (held by an older version, see activeWorkers) isn't
	// claimed: this worker wouldn't lease it before its parent is done.
	lineage := w.currentLineage()
	remaining := map[string]int{}
	claimable := map[string][]*par.ShardStatus{}
	for worker, shards := range workers {
		if worker == w.workerID {
			continue
		}
		for _, shard := range shards {
			if shard.GetClaimRequest() != "" {
				continue
			}
			remaining[worker]++
			if !lineage.blocked(shard) {
				claimable[worker] = append(claimable[worker], shard)
			}
		}
	}

	for ; deficit > 0; deficit-- {
		victim := ""
		for worker, n := range remaining {
			if n <= share || len(claimable[worker]) == 0 {
				continue
			}
			if victim == "" || n > remaining[victim] || (n == remaining[victim] && worker < victim) {
				victim = worker
			}
		}
		if victim == "" {
			log.Debugf("No worker above its share of %d, not stealing any more. workerID: %s", share, w.workerID)
			return nil
		}

		rnd, _ := rand.Int(rand.Reader, big.NewInt(int64(len(claimable[victim]))))
		i := int(rnd.Int64())
		shard := claimable[victim][i]
		claimable[victim] = append(claimable[victim][:i], claimable[victim][i+1:]...)

		log.Debugf("Stealing shard %s from %s", shard.ID, victim)
		if err := w.checkpointer.ClaimShard(shard, w.workerID); err != nil {
			// The shard changed since it was read (a checkpoint, a renewal or
			// another worker's claim): try another one, up to the deficit.
			// It is counted as leaving the victim anyway: if another worker
			// claimed it, it is; if the owner only checkpointed, this pass
			// claims one too few and the next one corrects it.
			if errors.As(err, &chk.ErrLeaseNotAcquired{}) {
				log.Debugf("Could not claim shard %s: %+v", shard.ID, err)
				remaining[victim]--
				deficit++
				continue
			}
			return err
		}
		remaining[victim]--
	}
	return nil
}

func (w *Worker) syncShards(foundShards, retryDelayMillis int) (int, bool) {
	log := w.kclConfig.Logger
	err := w.syncShard()
	if err != nil {
		if retryDelayMillis > 0 {
			log.Errorf("Error syncing shards: %+v, Retrying in %d ms...", err, retryDelayMillis)
			time.Sleep(time.Duration(retryDelayMillis) * time.Millisecond)
		} else {
			log.Errorf("Error syncing shards: %+v", err)
		}
		return foundShards, false
	}

	if foundShards == 0 || foundShards != len(w.shardStatus) {
		foundShards = len(w.shardStatus)
		log.Infof("Found %d shards", foundShards)
	}
	return foundShards, true
}

// List all shards and store them into shardStatus table
// If shard has been removed, need to exclude it from cached shard status.
func (w *Worker) getShardIDs(nextToken string, shardInfo map[string]bool) error {
	log := w.kclConfig.Logger

	args := &kinesis.ListShardsInput{}

	// The nextToken identifies the stream: Kinesis refuses the streamName
	// next to it, and doesn't need the ARN.
	if nextToken != "" {
		args.NextToken = aws.String(nextToken)
	} else {
		args.StreamName, args.StreamARN = streamIdentifier(w.kclConfig, w.streamName)
	}

	listShards, err := w.kc.ListShards(context.TODO(), args)
	if err != nil {
		log.Errorf("Error in ListShards: %s Error: %+v Request: %s", w.streamName, err, args)
		return err
	}

	for _, s := range listShards.Shards {
		// record avail shardId from fresh reading from Kinesis
		shardInfo[*s.ShardId] = true

		// found new shard
		if _, ok := w.shardStatus[*s.ShardId]; !ok {
			log.Infof("Found new shard with id %s", *s.ShardId)
			w.shardStatus[*s.ShardId] = &par.ShardStatus{
				ID:                     *s.ShardId,
				ParentShardId:          aws.ToString(s.ParentShardId),
				AdjacentParentShardId:  aws.ToString(s.AdjacentParentShardId),
				Mux:                    &sync.RWMutex{},
				StartingSequenceNumber: aws.ToString(s.SequenceNumberRange.StartingSequenceNumber),
				EndingSequenceNumber:   aws.ToString(s.SequenceNumberRange.EndingSequenceNumber),
			}
		}
	}

	if listShards.NextToken != nil {
		err := w.getShardIDs(aws.ToString(listShards.NextToken), shardInfo)
		if err != nil {
			log.Errorf("Error in ListShards: %s Error: %+v Request: %s", w.streamName, err, args)
			return err
		}
	}

	return nil
}

// syncShard to sync the cached shard info with actual shard info from Kinesis
func (w *Worker) syncShard() error {
	shardInfo := make(map[string]bool)
	err := w.getShardIDs("", shardInfo)

	if err != nil {
		return err
	}

	for _, shard := range w.shardStatus {
		// The cached shard no longer existed, remove it.
		if _, ok := shardInfo[shard.ID]; !ok {
			// remove the shard from local status cache
			delete(w.shardStatus, shard.ID)
			w.delistedShards[shard.ID] = true
		}
	}
	w.removeDelistedShards()

	return nil
}

// removeDelistedShards removes the shards that have left the stream from the
// lease table. The row of a shard with a child that has no checkpoint yet is
// kept: it is what tells every worker that the child continues a shard this
// application was reading, and must be read from its beginning rather than from
// LATEST. Those, and removals that fail, are tried again at the next sync.
func (w *Worker) removeDelistedShards() {
	log := w.kclConfig.Logger
	for id := range w.delistedShards {
		if _, listed := w.shardStatus[id]; listed {
			// listed again
			delete(w.delistedShards, id)
			continue
		}
		if w.hasUnstartedChild(id) {
			log.Debugf("Keeping the lease info of removed shard %s: a child shard has no checkpoint yet", id)
			continue
		}
		if err := w.checkpointer.RemoveLeaseInfo(id); err != nil {
			log.Errorf("Failed to remove shard lease info: %s Error: %+v", id, err)
			continue
		}
		delete(w.delistedShards, id)
	}
}

// hasUnstartedChild reports whether a listed child of the shard has no stored
// checkpoint. The checkpoint in memory only spares the read: it can be one the
// record processor failed to store.
func (w *Worker) hasUnstartedChild(parentID string) bool {
	for _, shard := range w.shardStatus {
		if shard.ParentShardId != parentID && shard.AdjacentParentShardId != parentID {
			continue
		}
		if shard.GetCheckpoint() == "" {
			return true
		}
		row, err := fetchRow(w.checkpointer, shard.ID)
		if err != nil || row.GetCheckpoint() == "" {
			return true
		}
	}
	return false
}

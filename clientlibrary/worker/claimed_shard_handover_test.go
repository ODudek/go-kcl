package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	"github.com/ODudek/go-kcl/clientlibrary/config"
	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
	"github.com/ODudek/go-kcl/clientlibrary/metrics"
	par "github.com/ODudek/go-kcl/clientlibrary/partition"
	"github.com/ODudek/go-kcl/logger"
)

// handOverCheckpointer renews the lease until claimed is set, then refuses the
// renewal as the checkpointers do once another worker has claimed the shard.
// It records the checkpoints written and the lease release.
type handOverCheckpointer struct {
	fakeCheckpointer
	mu          sync.Mutex
	claimed     bool
	renewals    int
	checkpoints []string
	released    bool
}

func (c *handOverCheckpointer) GetLease(s *par.ShardStatus, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.renewals++
	if c.claimed {
		return chk.ErrClaimedByAnotherWorker
	}
	s.SetLeaseTimeout(time.Now().Add(time.Minute))
	return nil
}

func (c *handOverCheckpointer) CheckpointSequence(s *par.ShardStatus) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.released {
		return chk.ErrLeaseNotAcquired{Cause: "released"}
	}
	c.checkpoints = append(c.checkpoints, s.GetCheckpoint())
	return nil
}

func (c *handOverCheckpointer) RemoveLeaseOwner(string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.released = true
	return nil
}

func (c *handOverCheckpointer) claim() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.claimed = true
}

// shutdownProcessor remembers the last sequence number it was given and
// checkpoints it when shut down with ZOMBIE.
type shutdownProcessor struct {
	mu        sync.Mutex
	last      *string
	reasons   []kcl.ShutdownReason
	err       error
	processed chan struct{} // closed after the first batch, if set
	once      sync.Once
}

func (p *shutdownProcessor) Initialize(*kcl.InitializationInput) {}
func (p *shutdownProcessor) ProcessRecords(in *kcl.ProcessRecordsInput) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if n := len(in.Records); n > 0 {
		p.last = in.Records[n-1].SequenceNumber
		if p.processed != nil {
			p.once.Do(func() { close(p.processed) })
		}
	}
	return nil
}
func (p *shutdownProcessor) Shutdown(in *kcl.ShutdownInput) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reasons = append(p.reasons, in.ShutdownReason)
	if in.ShutdownReason == kcl.ZOMBIE && p.last != nil {
		p.err = in.Checkpointer.Checkpoint(p.last)
	}
}

// recordsKinesis serves one record per GetRecords call, never closing the shard.
type recordsKinesis struct {
	mu  sync.Mutex
	seq int
}

func (k *recordsKinesis) GetShardIterator(context.Context, *kinesis.GetShardIteratorInput, ...func(*kinesis.Options)) (*kinesis.GetShardIteratorOutput, error) {
	return &kinesis.GetShardIteratorOutput{ShardIterator: aws.String("it")}, nil
}
func (k *recordsKinesis) GetRecords(context.Context, *kinesis.GetRecordsInput, ...func(*kinesis.Options)) (*kinesis.GetRecordsOutput, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.seq++
	return &kinesis.GetRecordsOutput{
		Records:            []types.Record{{SequenceNumber: aws.String(string(rune('a' + k.seq%26))), Data: []byte("x"), PartitionKey: aws.String("k")}},
		NextShardIterator:  aws.String("it"),
		MillisBehindLatest: aws.Int64(0),
	}, nil
}
func (k *recordsKinesis) SubscribeToShard(context.Context, *kinesis.SubscribeToShardInput, ...func(*kinesis.Options)) (*kinesis.SubscribeToShardOutput, error) {
	return nil, errors.New("not used")
}

func handOverConfig() *config.KinesisClientLibConfiguration {
	return config.NewKinesisClientLibConfig("app", "stream", "us-east-1", "worker-1").
		WithLeaseStealing(true).
		WithLeaseRefreshWaitTime(10).
		WithIdleTimeBetweenReadsInMillis(1)
}

func handOverShard() *par.ShardStatus {
	shard := &par.ShardStatus{ID: "s1", Mux: &sync.RWMutex{}}
	shard.SetLeaseOwner("worker-1")
	shard.SetLeaseTimeout(time.Now().Add(time.Minute))
	return shard
}

// #26: a polling consumer whose shard is claimed shuts its processor down with
// ZOMBIE while it still holds the lease, so the processor's checkpoint is
// written, then releases the lease. Nothing is reported as an error.
func TestPollingConsumer_HandsAClaimedShardOverGracefully(t *testing.T) {
	cp := &handOverCheckpointer{}
	rp := &shutdownProcessor{processed: make(chan struct{})}
	stop := make(chan struct{})
	var logs bytes.Buffer
	cfg := handOverConfig().WithLogger(logger.NewSlogLogger(slog.New(slog.NewJSONHandler(&logs, nil))))
	sc := &PollingShardConsumer{
		commonShardConsumer: commonShardConsumer{
			shard:           handOverShard(),
			kc:              &recordsKinesis{},
			checkpointer:    cp,
			recordProcessor: rp,
			kclConfig:       cfg,
			mService:        metrics.NoopMonitoringService{},
		},
		stop:       &stop,
		consumerID: "worker-1",
		mService:   metrics.NoopMonitoringService{},
	}

	done := make(chan error, 1)
	go func() { done <- sc.getRecords() }()
	select {
	case <-rp.processed:
	case <-time.After(5 * time.Second):
		close(stop)
		t.Fatal("no records were processed")
	}
	cp.claim()

	select {
	case err := <-done:
		require.NoError(t, err, "a handover is not an error")
	case <-time.After(5 * time.Second):
		close(stop)
		t.Fatal("getRecords did not hand the claimed shard over")
	}

	rp.mu.Lock()
	defer rp.mu.Unlock()
	assert.Equal(t, []kcl.ShutdownReason{kcl.ZOMBIE}, rp.reasons)
	require.NoError(t, rp.err, "the checkpoint is made while the lease is still held")
	cp.mu.Lock()
	defer cp.mu.Unlock()
	require.NotEmpty(t, cp.checkpoints)
	assert.Equal(t, aws.ToString(rp.last), cp.checkpoints[len(cp.checkpoints)-1])
	assert.True(t, cp.released, "the lease is released after Shutdown")
	assert.NotContains(t, logs.String(), `"level":"ERROR"`)
}

func newFanOutConsumer(cp chk.Checkpointer, rp kcl.IRecordProcessor, cfg *config.KinesisClientLibConfiguration) *FanOutShardConsumer {
	return &FanOutShardConsumer{
		commonShardConsumer: commonShardConsumer{
			shard:           handOverShard(),
			checkpointer:    cp,
			recordProcessor: rp,
			kclConfig:       cfg,
			mService:        metrics.NoopMonitoringService{},
		},
		consumerID: "worker-1",
	}
}

// #26: the fan-out consumer renewed only shortly before the lease expired, so
// it noticed a claim up to FailoverTimeMillis - LeaseRefreshPeriodMillis late.
// With lease stealing it now renews every LeaseRefreshWaitTime, like polling.
func TestFanOutConsumer_NextLeaseRefresh(t *testing.T) {
	cfg := config.NewKinesisClientLibConfig("app", "stream", "us-east-1", "worker-1").
		WithFailoverTimeMillis(60000)
	sc := newFanOutConsumer(&handOverCheckpointer{}, &shutdownProcessor{}, cfg)

	nearExpiry := time.Until(sc.shard.GetLeaseTimeout().Add(-time.Duration(cfg.LeaseRefreshPeriodMillis) * time.Millisecond))
	assert.InDelta(t, nearExpiry, sc.nextLeaseRefresh(), float64(time.Second), "without lease stealing: shortly before expiry")

	cfg.WithLeaseStealing(true)
	assert.Equal(t, time.Duration(cfg.LeaseRefreshWaitTime)*time.Millisecond, sc.nextLeaseRefresh(), "with lease stealing: every LeaseRefreshWaitTime")

	sc.shard.SetLeaseTimeout(time.Now().Add(time.Duration(cfg.LeaseRefreshPeriodMillis) * time.Millisecond))
	assert.LessOrEqual(t, sc.nextLeaseRefresh(), time.Duration(0), "a lease about to expire is renewed at once")
}

func TestFanOutConsumer_HandsAClaimedShardOverGracefully(t *testing.T) {
	cp := &handOverCheckpointer{claimed: true}
	rp := &shutdownProcessor{last: aws.String("seq-9")}
	var logs bytes.Buffer
	cfg := handOverConfig().WithLogger(logger.NewSlogLogger(slog.New(slog.NewJSONHandler(&logs, nil))))
	sc := newFanOutConsumer(cp, rp, cfg)

	_, done, err := sc.refreshLease(NewRecordProcessorCheckpoint(sc.shard, cp))
	require.NoError(t, err, "a handover is not an error")
	assert.True(t, done)
	assert.Equal(t, []kcl.ShutdownReason{kcl.ZOMBIE}, rp.reasons)
	require.NoError(t, rp.err)
	assert.Equal(t, []string{"seq-9"}, cp.checkpoints, "the checkpoint is made while the lease is still held")
	assert.NotContains(t, logs.String(), `"level":"ERROR"`)
}

func TestFanOutConsumer_RefreshLease(t *testing.T) {
	cfg := handOverConfig()

	t.Run("renewed", func(t *testing.T) {
		rp := &shutdownProcessor{}
		sc := newFanOutConsumer(&handOverCheckpointer{}, rp, cfg)
		next, done, err := sc.refreshLease(nil)
		require.NoError(t, err)
		assert.False(t, done)
		assert.Equal(t, 10*time.Millisecond, next)
		assert.Empty(t, rp.reasons)
	})
	t.Run("transient error while the lease is held", func(t *testing.T) {
		rp := &shutdownProcessor{}
		sc := newFanOutConsumer(&renewalCheckpointer{errs: []error{errStoreTimeout}}, rp, cfg)
		next, done, err := sc.refreshLease(nil)
		require.NoError(t, err)
		assert.False(t, done, "retried while the lease is held")
		assert.Equal(t, 10*time.Millisecond, next)
		assert.Empty(t, rp.reasons)
	})
	t.Run("lease taken", func(t *testing.T) {
		rp := &shutdownProcessor{}
		sc := newFanOutConsumer(&renewalCheckpointer{errs: []error{chk.ErrLeaseNotAcquired{Cause: "taken"}}}, rp, cfg)
		_, done, err := sc.refreshLease(nil)
		require.NoError(t, err)
		assert.True(t, done)
		assert.Empty(t, rp.reasons, "no handover once the lease has moved")
	})
}

// A claim noticed after the lease has expired (e.g. after a slow batch): the
// processor is still shut down, so it can release its resources, but the
// checkpoint it makes is refused because the lease has moved, so it can't
// overwrite the new owner's progress.
//
// The refusal itself comes from the fake here; the checkpointers' refusal is
// tested in TestCheckpointSequenceRefusesALeaseHeldByAnotherWorker (DynamoDB)
// and TestCheckpointSequence_RefusesALeaseHeldByAnotherWorker (Redis).
func TestHandOverClaimedShard_LateCheckpointIsRefused(t *testing.T) {
	cp := &handOverCheckpointer{claimed: true, released: true} // the lease has moved on
	rp := &shutdownProcessor{last: aws.String("seq-9")}
	sc := newFanOutConsumer(cp, rp, handOverConfig())
	sc.shard.SetLeaseTimeout(time.Now().Add(-time.Second))

	_, done, err := sc.refreshLease(NewRecordProcessorCheckpoint(sc.shard, cp))
	require.NoError(t, err)
	assert.True(t, done, "the consumer stops and releases the lease")
	assert.Equal(t, []kcl.ShutdownReason{kcl.ZOMBIE}, rp.reasons)
	assert.ErrorAs(t, rp.err, &chk.ErrLeaseNotAcquired{})
	assert.Empty(t, cp.checkpoints)
}

// The Redis release keeps the lease timeout, so on its next acquireLeases the
// previous owner (or any other worker) can still try a claimed shard; the
// refusal is expected and not logged as an error.
func TestAcquireLeases_DoesNotLogAClaimedShardAsAnError(t *testing.T) {
	var logs bytes.Buffer
	cfg := config.NewKinesisClientLibConfig("app", "stream", "us-east-1", "worker-1").
		WithLeaseStealing(true).
		WithLogger(logger.NewSlogLogger(slog.New(slog.NewJSONHandler(&logs, nil))))
	w, _ := newAcquireWorker(cfg, []string{"s1"}, nil, false)
	w.checkpointer = &claimedCheckpointer{w.checkpointer.(*fakeCheckpointer)}

	assert.Empty(t, w.acquireLeases())
	assert.NotContains(t, logs.String(), `"level":"ERROR"`)
}

type claimedCheckpointer struct{ *fakeCheckpointer }

func (c *claimedCheckpointer) GetLease(*par.ShardStatus, string) error {
	return errors.New(chk.ErrShardClaimed)
}

// throttledKinesis fails every GetRecords with a throughput error, as under
// sustained throttling, and records the Limit asked for.
type throttledKinesis struct {
	recordsKinesis
	mu     sync.Mutex
	limits []int32
}

func (k *throttledKinesis) reads() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.limits)
}

// waitForReads waits until the consumer has made n reads.
func waitForReads(t *testing.T, reads func() int, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return reads() >= n }, 5*time.Second, time.Millisecond, "the consumer didn't read")
}

func (k *throttledKinesis) GetRecords(_ context.Context, in *kinesis.GetRecordsInput, _ ...func(*kinesis.Options)) (*kinesis.GetRecordsOutput, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.limits = append(k.limits, aws.ToInt32(in.Limit))
	return nil, &types.ProvisionedThroughputExceededException{Message: aws.String("slow down")}
}

// The retry paths (throttling, local TPS, byte budget, KMS, expired iterator)
// used to skip the shutdown and handover check at the end of the loop, so
// under sustained throttling a claimed shard wasn't handed over until the
// retries ran out, possibly after its lease had expired.
func TestPollingConsumer_HandsOverWhileThrottled(t *testing.T) {
	cp := &handOverCheckpointer{}
	rp := &shutdownProcessor{}
	stop := make(chan struct{})
	kc := &throttledKinesis{}
	cfg := handOverConfig().WithMaxRetryCount(1000)
	sc := &PollingShardConsumer{
		commonShardConsumer: commonShardConsumer{
			shard: handOverShard(), kc: kc, checkpointer: cp, recordProcessor: rp,
			kclConfig: cfg, mService: metrics.NoopMonitoringService{},
		},
		stop: &stop, consumerID: "worker-1", mService: metrics.NoopMonitoringService{},
	}

	done := make(chan error, 1)
	go func() { done <- sc.getRecords() }()
	waitForReads(t, kc.reads, 1) // throttled, and waiting about a second before its retry
	claimed := time.Now()
	cp.claim()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		close(stop)
		t.Fatal("a throttled consumer did not hand the claimed shard over")
	}
	assert.Less(t, time.Since(claimed), 500*time.Millisecond, "the retry wait ends on the claim")
	assert.Equal(t, []kcl.ShutdownReason{kcl.ZOMBIE}, rp.reasons)
}

// A shutdown isn't held up by throttling either: the consumer stops before
// its next read instead of retrying until the retries run out.
func TestPollingConsumer_ShutsDownWhileThrottled(t *testing.T) {
	rp := &shutdownProcessor{}
	stop := make(chan struct{})
	kc := &throttledKinesis{}
	cfg := handOverConfig().WithMaxRetryCount(1000)
	sc := &PollingShardConsumer{
		commonShardConsumer: commonShardConsumer{
			shard: handOverShard(), kc: kc, checkpointer: &handOverCheckpointer{}, recordProcessor: rp,
			kclConfig: cfg, mService: metrics.NoopMonitoringService{},
		},
		stop: &stop, consumerID: "worker-1", mService: metrics.NoopMonitoringService{},
	}

	done := make(chan error, 1)
	go func() { done <- sc.getRecords() }()
	waitForReads(t, kc.reads, 1) // throttled, and waiting about a second before its retry
	stopped := time.Now()
	close(stop)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("a throttled consumer did not shut down")
	}
	assert.Less(t, time.Since(stopped), 500*time.Millisecond, "the retry wait ends on the shutdown")
	assert.Equal(t, []kcl.ShutdownReason{kcl.REQUESTED}, rp.reasons)
}

// idleKinesis returns no records, so the consumer waits
// IdleTimeBetweenReadsInMillis between reads.
type idleKinesis struct {
	recordsKinesis
	mu sync.Mutex
	n  int
}

func (k *idleKinesis) GetRecords(context.Context, *kinesis.GetRecordsInput, ...func(*kinesis.Options)) (*kinesis.GetRecordsOutput, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.n++
	return &kinesis.GetRecordsOutput{NextShardIterator: aws.String("it"), MillisBehindLatest: aws.Int64(0)}, nil
}

func (k *idleKinesis) reads() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.n
}

// The waits between reads end early on a shutdown or a claim: with an hour
// between reads, both are handled within the test's timeout.
func TestPollingConsumer_WaitsEndOnShutdownOrClaim(t *testing.T) {
	for name, tc := range map[string]struct {
		act  func(stop chan struct{}, cp *handOverCheckpointer)
		want kcl.ShutdownReason
	}{
		"shutdown": {func(stop chan struct{}, _ *handOverCheckpointer) { close(stop) }, kcl.REQUESTED},
		"claim":    {func(_ chan struct{}, cp *handOverCheckpointer) { cp.claim() }, kcl.ZOMBIE},
	} {
		t.Run(name, func(t *testing.T) {
			cp := &handOverCheckpointer{}
			rp := &shutdownProcessor{}
			stop := make(chan struct{})
			kc := &idleKinesis{}
			cfg := handOverConfig().WithIdleTimeBetweenReadsInMillis(int(time.Hour / time.Millisecond))
			sc := &PollingShardConsumer{
				commonShardConsumer: commonShardConsumer{
					shard: handOverShard(), kc: kc, checkpointer: cp, recordProcessor: rp,
					kclConfig: cfg, mService: metrics.NoopMonitoringService{},
				},
				stop: &stop, consumerID: "worker-1", mService: metrics.NoopMonitoringService{},
			}

			done := make(chan error, 1)
			go func() { done <- sc.getRecords() }()
			waitForReads(t, kc.reads, 1) // now in the hour-long wait
			tc.act(stop, cp)

			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				if name == "claim" {
					close(stop)
				}
				t.Fatal("the wait between reads was not interrupted")
			}
			assert.Equal(t, []kcl.ShutdownReason{tc.want}, rp.reasons)
			assert.Equal(t, 1, kc.reads(), "no read after the interrupted wait")
		})
	}
}

// MaxRecords set directly (not through WithMaxRecords) is clamped to the
// Kinesis maximum instead of overflowing the int32 Limit, and an unset one
// falls back to the default.
func TestPollingConsumer_ClampsMaxRecords(t *testing.T) {
	for set, want := range map[int]int32{math.MaxInt: 10000, 0: 10000, -1: 10000, 500: 500} {
		kc := &throttledKinesis{}
		stop := make(chan struct{})
		cfg := handOverConfig()
		cfg.MaxRetryCount = 0 // give up after the first throttled read
		cfg.MaxRecords = set
		sc := &PollingShardConsumer{
			commonShardConsumer: commonShardConsumer{
				shard: handOverShard(), kc: kc, checkpointer: &handOverCheckpointer{}, recordProcessor: &shutdownProcessor{},
				kclConfig: cfg, mService: metrics.NoopMonitoringService{},
			},
			stop: &stop, consumerID: "worker-1", mService: metrics.NoopMonitoringService{},
		}
		_ = sc.getRecords() // gives up after the first throttled read
		require.NotEmpty(t, kc.limits)
		assert.Equal(t, want, kc.limits[0], "MaxRecords %d", set)
	}
}

func TestIsShardClaimed(t *testing.T) {
	assert.True(t, isShardClaimed(chk.ErrClaimedByAnotherWorker))
	assert.True(t, isShardClaimed(fmt.Errorf("renewal: %w", chk.ErrClaimedByAnotherWorker)))
	assert.True(t, isShardClaimed(errors.New(chk.ErrShardClaimed)), "a custom checkpointer's plain error")
	assert.True(t, isShardClaimed(errors.Join(io.EOF, chk.ErrClaimedByAnotherWorker)), "inside errors.Join")
	assert.True(t, isShardClaimed(fmt.Errorf("renewal: %w", errors.New(chk.ErrShardClaimed))), "a custom checkpointer's plain error, wrapped")
	assert.False(t, isShardClaimed(chk.ErrLeaseNotAcquired{Cause: "taken"}))
	assert.False(t, isShardClaimed(nil))
}

// blockingKinesis blocks every GetRecords until its context is cancelled, as
// a call does while the SDK retries a throttled request internally.
type blockingKinesis struct {
	recordsKinesis
	mu    sync.Mutex
	calls int
}

func (k *blockingKinesis) GetRecords(ctx context.Context, _ *kinesis.GetRecordsInput, _ ...func(*kinesis.Options)) (*kinesis.GetRecordsOutput, error) {
	k.mu.Lock()
	k.calls++
	k.mu.Unlock()
	<-ctx.Done()
	return nil, fmt.Errorf("operation error Kinesis: GetRecords, %w", ctx.Err())
}

func (k *blockingKinesis) reads() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.calls
}

// A Kinesis call in progress (including the SDK's own retries) is cancelled
// on a shutdown or a claim, instead of holding up either until it returns.
func TestPollingConsumer_CancelsAReadInProgress(t *testing.T) {
	for name, tc := range map[string]struct {
		act  func(stop chan struct{}, cp *handOverCheckpointer)
		want kcl.ShutdownReason
	}{
		"shutdown": {func(stop chan struct{}, _ *handOverCheckpointer) { close(stop) }, kcl.REQUESTED},
		"claim":    {func(_ chan struct{}, cp *handOverCheckpointer) { cp.claim() }, kcl.ZOMBIE},
	} {
		t.Run(name, func(t *testing.T) {
			cp := &handOverCheckpointer{}
			rp := &shutdownProcessor{}
			stop := make(chan struct{})
			kc := &blockingKinesis{}
			sc := &PollingShardConsumer{
				commonShardConsumer: commonShardConsumer{
					shard: handOverShard(), kc: kc, checkpointer: cp, recordProcessor: rp,
					kclConfig: handOverConfig(), mService: metrics.NoopMonitoringService{},
				},
				stop: &stop, consumerID: "worker-1", mService: metrics.NoopMonitoringService{},
			}

			done := make(chan error, 1)
			go func() { done <- sc.getRecords() }()
			waitForReads(t, kc.reads, 1) // the read is in progress
			tc.act(stop, cp)

			select {
			case err := <-done:
				require.NoError(t, err, "a cancelled read is not an error")
			case <-time.After(5 * time.Second):
				if name == "claim" {
					close(stop)
				}
				t.Fatal("the read in progress was not cancelled")
			}
			assert.Equal(t, []kcl.ShutdownReason{tc.want}, rp.reasons)
			assert.Equal(t, 1, kc.reads(), "no read after the cancelled one")
		})
	}
}

// parentCheckpointer reports the parent shard as still being processed.
type parentCheckpointer struct{ handOverCheckpointer }

func (c *parentCheckpointer) FetchCheckpoint(s *par.ShardStatus) error {
	s.SetCheckpoint("c1")
	return nil
}

// A child shard's consumer waiting for its parent to finish stops on a
// shutdown instead of polling the parent until it does.
func TestPollingConsumer_StopsWaitingForTheParentShardOnShutdown(t *testing.T) {
	rp := &shutdownProcessor{}
	stop := make(chan struct{})
	cfg := handOverConfig()
	cfg.ParentShardPollIntervalMillis = int(time.Hour / time.Millisecond)
	shard := handOverShard()
	shard.ParentShardId = "parent"
	sc := &PollingShardConsumer{
		commonShardConsumer: commonShardConsumer{
			shard: shard, kc: &recordsKinesis{}, checkpointer: &parentCheckpointer{}, recordProcessor: rp,
			kclConfig: cfg, mService: metrics.NoopMonitoringService{},
		},
		stop: &stop, consumerID: "worker-1", mService: metrics.NoopMonitoringService{},
	}

	done := make(chan error, 1)
	go func() { done <- sc.getRecords() }()
	close(stop)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the wait for the parent shard did not end on shutdown")
	}
	assert.Empty(t, rp.reasons, "the processor was never initialised, so it isn't shut down")
}

// scriptedKinesis answers GetRecords and GetShardIterator with the given
// functions, and counts the GetRecords calls.
type scriptedKinesis struct {
	recordsKinesis
	mu         sync.Mutex
	calls      int
	getRecords func(ctx context.Context, call int) (*kinesis.GetRecordsOutput, error)
	// getShardIterator, if set, answers every GetShardIterator call after the first.
	getShardIterator func(ctx context.Context) (*kinesis.GetShardIteratorOutput, error)
	iterators        int
}

func (k *scriptedKinesis) GetRecords(ctx context.Context, _ *kinesis.GetRecordsInput, _ ...func(*kinesis.Options)) (*kinesis.GetRecordsOutput, error) {
	k.mu.Lock()
	k.calls++
	call := k.calls
	k.mu.Unlock()
	return k.getRecords(ctx, call)
}

func (k *scriptedKinesis) GetShardIterator(ctx context.Context, in *kinesis.GetShardIteratorInput, opts ...func(*kinesis.Options)) (*kinesis.GetShardIteratorOutput, error) {
	k.mu.Lock()
	k.iterators++
	first := k.iterators == 1
	k.mu.Unlock()
	if first || k.getShardIterator == nil {
		return k.recordsKinesis.GetShardIterator(ctx, in, opts...)
	}
	return k.getShardIterator(ctx)
}

func (k *scriptedKinesis) reads() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.calls
}

func newScriptedConsumer(kc KinesisSubscriberGetter, cp chk.Checkpointer, rp kcl.IRecordProcessor, stop *chan struct{}) *PollingShardConsumer {
	cfg := handOverConfig().WithMaxRetryCount(1000)
	return &PollingShardConsumer{
		commonShardConsumer: commonShardConsumer{
			shard: handOverShard(), kc: kc, checkpointer: cp, recordProcessor: rp,
			kclConfig: cfg, mService: metrics.NoopMonitoringService{},
		},
		stop: stop, consumerID: "worker-1", mService: metrics.NoopMonitoringService{},
	}
}

func busyRecords(data []byte) *kinesis.GetRecordsOutput {
	return &kinesis.GetRecordsOutput{
		Records:            []types.Record{{SequenceNumber: aws.String("s"), Data: data, PartitionKey: aws.String("k")}},
		NextShardIterator:  aws.String("it"),
		MillisBehindLatest: aws.Int64(int64(time.Hour / time.Millisecond)), // behind, so no idle wait
	}
}

// Each retry wait ends on a shutdown or a claim: the consumer is put into the
// wait by the reads it needs, then interrupted well before the wait would end.
func TestPollingConsumer_EachRetryWaitEndsOnShutdownOrClaim(t *testing.T) {
	waits := map[string]struct {
		getRecords func(ctx context.Context, call int) (*kinesis.GetRecordsOutput, error)
		// reads after which the consumer is in a wait of at least a second
		reads int
	}{
		// 5 reads a second, then errLocalTPSExceeded and a wait for the next second.
		"local TPS limit": {func(context.Context, int) (*kinesis.GetRecordsOutput, error) { return busyRecords([]byte("x")), nil }, kinesisReadTPSLimit},
		// More than the byte budget per read: the budget goes negative after
		// the first read, so the second is followed by a cool-down of seconds.
		"byte budget": {func(context.Context, int) (*kinesis.GetRecordsOutput, error) {
			return busyRecords(make([]byte, MaxBytes+MaxBytesPerSecond)), nil
		}, 2},
		// KMS backoff doubles from 200ms: after the 4th throttled read it is 1.6s.
		"KMS backoff": {func(context.Context, int) (*kinesis.GetRecordsOutput, error) {
			return nil, &types.KMSThrottlingException{Message: aws.String("slow down")}
		}, 4},
	}
	for name, w := range waits {
		for event, want := range map[string]kcl.ShutdownReason{"shutdown": kcl.REQUESTED, "claim": kcl.ZOMBIE} {
			t.Run(name+"/"+event, func(t *testing.T) {
				cp := &handOverCheckpointer{}
				rp := &shutdownProcessor{}
				stop := make(chan struct{})
				kc := &scriptedKinesis{getRecords: w.getRecords}
				sc := newScriptedConsumer(kc, cp, rp, &stop)

				done := make(chan error, 1)
				go func() { done <- sc.getRecords() }()
				waitForReads(t, kc.reads, w.reads)
				time.Sleep(20 * time.Millisecond) // into the wait after the last read
				start := time.Now()
				if event == "shutdown" {
					close(stop)
				} else {
					cp.claim()
				}

				select {
				case err := <-done:
					require.NoError(t, err)
				case <-time.After(10 * time.Second):
					if event == "claim" {
						close(stop)
					}
					t.Fatal("the wait was not interrupted")
				}
				assert.Less(t, time.Since(start), 500*time.Millisecond, "the wait ends early")
				assert.Equal(t, []kcl.ShutdownReason{want}, rp.reasons)
				assert.Equal(t, w.reads, kc.reads(), "no read after the interrupted wait")
			})
		}
	}
}

// Renewing an expired iterator is cancelled on a shutdown or a claim like a
// read is, and the processor is still shut down rather than the consumer
// failing with the cancellation error.
func TestPollingConsumer_CancelsAnIteratorRenewalInProgress(t *testing.T) {
	for event, want := range map[string]kcl.ShutdownReason{"shutdown": kcl.REQUESTED, "claim": kcl.ZOMBIE} {
		t.Run(event, func(t *testing.T) {
			cp := &handOverCheckpointer{}
			rp := &shutdownProcessor{}
			stop := make(chan struct{})
			renewing := make(chan struct{})
			var once sync.Once
			kc := &scriptedKinesis{
				getRecords: func(context.Context, int) (*kinesis.GetRecordsOutput, error) {
					return nil, &types.ExpiredIteratorException{Message: aws.String("expired")}
				},
				getShardIterator: func(ctx context.Context) (*kinesis.GetShardIteratorOutput, error) {
					once.Do(func() { close(renewing) })
					<-ctx.Done()
					return nil, ctx.Err()
				},
			}
			sc := newScriptedConsumer(kc, cp, rp, &stop)

			done := make(chan error, 1)
			go func() { done <- sc.getRecords() }()
			select {
			case <-renewing:
			case <-time.After(5 * time.Second):
				close(stop)
				t.Fatal("the iterator was not renewed")
			}
			if event == "shutdown" {
				close(stop)
			} else {
				cp.claim()
			}

			select {
			case err := <-done:
				require.NoError(t, err, "a cancelled renewal is not an error")
			case <-time.After(5 * time.Second):
				if event == "claim" {
					close(stop)
				}
				t.Fatal("the iterator renewal was not cancelled")
			}
			assert.Equal(t, []kcl.ShutdownReason{want}, rp.reasons)
		})
	}
}

// The first GetShardIterator call is cancelled on a shutdown too. The record
// processor hasn't been initialised yet, so it isn't shut down.
func TestPollingConsumer_CancelsTheFirstIteratorCallOnShutdown(t *testing.T) {
	rp := &shutdownProcessor{}
	stop := make(chan struct{})
	calling := make(chan struct{})
	kc := &blockingIteratorKinesis{calling: calling}
	sc := newScriptedConsumer(kc, &handOverCheckpointer{}, rp, &stop)

	done := make(chan error, 1)
	go func() { done <- sc.getRecords() }()
	select {
	case <-calling:
	case <-time.After(5 * time.Second):
		t.Fatal("GetShardIterator was not called")
	}
	close(stop)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the first GetShardIterator call was not cancelled")
	}
	assert.Empty(t, rp.reasons)
}

// blockingIteratorKinesis blocks every GetShardIterator until it is cancelled.
type blockingIteratorKinesis struct {
	recordsKinesis
	calling chan struct{}
	once    sync.Once
}

func (k *blockingIteratorKinesis) GetShardIterator(ctx context.Context, _ *kinesis.GetShardIteratorInput, _ ...func(*kinesis.Options)) (*kinesis.GetShardIteratorOutput, error) {
	k.once.Do(func() { close(k.calling) })
	<-ctx.Done()
	return nil, ctx.Err()
}

// The fan-out consumer of a child shard stops waiting for its parent on a
// shutdown too.
func TestFanOutConsumer_StopsWaitingForTheParentShardOnShutdown(t *testing.T) {
	stop := make(chan struct{})
	cfg := handOverConfig()
	cfg.ParentShardPollIntervalMillis = int(time.Hour / time.Millisecond)
	rp := &shutdownProcessor{}
	sc := newFanOutConsumer(&parentCheckpointer{}, rp, cfg)
	sc.shard.ParentShardId = "parent"
	sc.kc = &recordsKinesis{}
	sc.stop = &stop

	done := make(chan error, 1)
	go func() { done <- sc.getRecords() }()
	time.Sleep(20 * time.Millisecond) // waiting for the parent
	close(stop)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the wait for the parent shard did not end on shutdown")
	}
	assert.Empty(t, rp.reasons)
}

package worker

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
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
		return errors.New(chk.ErrShardClaimed)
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

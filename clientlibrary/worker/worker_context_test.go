package worker

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	"github.com/ODudek/go-kcl/clientlibrary/config"
	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
	"github.com/ODudek/go-kcl/clientlibrary/metrics"
	par "github.com/ODudek/go-kcl/clientlibrary/partition"
)

// The tests in this file run whole workers in synctest bubbles: the clock is
// fake, so the waits take no time and their length can be checked exactly, and a
// goroutine that is left behind fails the test.

// memCheckpointer is a lease table in memory. Unlike fakeCheckpointer it can be
// used by a running worker, and it honours contexts.
type memCheckpointer struct {
	mu   sync.Mutex
	rows map[string]*storedLease
	// onCall, if set, is called first, without the lock, with the name of the
	// method. An error it returns is that of the method.
	onCall func(ctx context.Context, method string) error
	// calls counts the calls by method, and lastCtx holds the context of the last.
	calls   map[string]int
	lastCtx map[string]context.Context
}

func newMemCheckpointer() *memCheckpointer {
	return &memCheckpointer{rows: map[string]*storedLease{}, calls: map[string]int{}, lastCtx: map[string]context.Context{}}
}

// begin returns with the lock held unless it returns an error.
func (c *memCheckpointer) begin(ctx context.Context, method string) error {
	c.mu.Lock()
	c.calls[method]++
	c.lastCtx[method] = ctx
	onCall := c.onCall
	c.mu.Unlock()
	if onCall != nil {
		if err := onCall(ctx, method); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	return nil
}

func (c *memCheckpointer) row(id string) storedLease {
	c.mu.Lock()
	defer c.mu.Unlock()
	if row, ok := c.rows[id]; ok {
		return *row
	}
	return storedLease{}
}

func (c *memCheckpointer) update(id string, f func(*storedLease)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f(c.rows[id])
}

func (c *memCheckpointer) count(method string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[method]
}

// contextOf returns the context of the last call of the method.
func (c *memCheckpointer) contextOf(method string) context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastCtx[method]
}

func (c *memCheckpointer) Init(ctx context.Context) error {
	if err := c.begin(ctx, "Init"); err != nil {
		return err
	}
	c.mu.Unlock()
	return nil
}

func (c *memCheckpointer) GetLease(ctx context.Context, s *par.ShardStatus, worker string) error {
	if err := c.begin(ctx, "GetLease"); err != nil {
		return err
	}
	defer c.mu.Unlock()
	row, ok := c.rows[s.ID]
	if !ok {
		row = &storedLease{}
		c.rows[s.ID] = row
	}
	if row.claim != "" && row.claim != worker {
		return chk.ErrClaimedByAnotherWorker
	}
	if row.owner != "" && row.owner != worker && row.timeout.After(time.Now()) {
		return chk.ErrLeaseNotAcquired{Cause: "held by " + row.owner}
	}
	row.owner, row.timeout = worker, time.Now().Add(config.DefaultFailoverTimeMillis*time.Millisecond)
	s.SetLeaseOwner(worker)
	s.SetLeaseTimeout(row.timeout)
	return nil
}

func (c *memCheckpointer) CheckpointSequence(ctx context.Context, s *par.ShardStatus) error {
	if err := c.begin(ctx, "CheckpointSequence"); err != nil {
		return err
	}
	defer c.mu.Unlock()
	row := c.rows[s.ID]
	if row.owner != testWorkerID {
		return chk.ErrLeaseNotAcquired{Cause: "held by " + row.owner}
	}
	row.checkpoint = s.GetCheckpoint()
	return nil
}

func (c *memCheckpointer) FetchCheckpoint(ctx context.Context, s *par.ShardStatus) error {
	if err := c.begin(ctx, "FetchCheckpoint"); err != nil {
		return err
	}
	defer c.mu.Unlock()
	row, ok := c.rows[s.ID]
	if !ok {
		return chk.ErrSequenceIDNotFound
	}
	s.SetLeaseOwner(row.owner)
	s.SetLeaseTimeout(row.timeout)
	s.SetClaimRequest(row.claim)
	if row.checkpoint == "" {
		return chk.ErrSequenceIDNotFound
	}
	s.SetCheckpoint(row.checkpoint)
	return nil
}

func (c *memCheckpointer) RemoveLeaseInfo(ctx context.Context, id string) error {
	if err := c.begin(ctx, "RemoveLeaseInfo"); err != nil {
		return err
	}
	defer c.mu.Unlock()
	delete(c.rows, id)
	return nil
}

func (c *memCheckpointer) RemoveLeaseOwner(ctx context.Context, id string) error {
	if err := c.begin(ctx, "RemoveLeaseOwner"); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if row := c.rows[id]; row.owner != testWorkerID {
		return chk.ErrLeaseNotAcquired{Cause: "held by " + row.owner}
	}
	c.rows[id].owner = ""
	return nil
}

func (c *memCheckpointer) GetLeaseOwner(_ context.Context, id string) (string, error) {
	return c.row(id).owner, nil
}

func (c *memCheckpointer) ListActiveWorkers(context.Context, map[string]*par.ShardStatus) (map[string][]*par.ShardStatus, error) {
	return nil, nil
}

func (c *memCheckpointer) ClaimShard(context.Context, *par.ShardStatus, string) error {
	return nil
}

// monitor counts the shutdowns of a monitoring service, and its uses after one.
type monitor struct {
	metrics.NoopMonitoringService
	mu                        sync.Mutex
	starts, shutdowns, misuse int
}

func (m *monitor) Start() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.starts++
	return nil
}

func (m *monitor) Shutdown() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shutdowns++
}

func (m *monitor) LeaseLost(string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.shutdowns == m.starts {
		m.misuse++
	}
}

func (m *monitor) stopped() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.shutdowns
}

// hookProcessor calls the functions that are set. By default it checkpoints
// nothing during a batch, and the last record on REQUESTED and ZOMBIE.
type hookProcessor struct {
	onInitialize func(*kcl.InitializationInput)
	onRecords    func(*kcl.ProcessRecordsInput) error

	mu            sync.Mutex
	last          *string
	batches       int
	shutdowns     []*kcl.ShutdownInput
	shutdownCtx   error // of the context, during Shutdown
	checkpointErr error
}

func (p *hookProcessor) CreateProcessor() kcl.IRecordProcessor { return p }

func (p *hookProcessor) Initialize(in *kcl.InitializationInput) {
	if p.onInitialize != nil {
		p.onInitialize(in)
	}
}

func (p *hookProcessor) ProcessRecords(in *kcl.ProcessRecordsInput) error {
	p.mu.Lock()
	p.batches++
	p.mu.Unlock()
	if p.onRecords != nil {
		if err := p.onRecords(in); err != nil {
			return err
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.last = in.Records[len(in.Records)-1].SequenceNumber
	return nil
}

func (p *hookProcessor) Shutdown(in *kcl.ShutdownInput) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.shutdowns = append(p.shutdowns, in)
	p.shutdownCtx = in.Context.Err()
	if in.ShutdownReason == kcl.TERMINATE {
		p.checkpointErr = in.Checkpointer.Checkpoint(nil)
	} else if p.last != nil {
		p.checkpointErr = in.Checkpointer.Checkpoint(p.last)
	}
}

func (p *hookProcessor) reasons() []kcl.ShutdownReason {
	p.mu.Lock()
	defer p.mu.Unlock()
	reasons := []kcl.ShutdownReason{}
	for _, in := range p.shutdowns {
		reasons = append(reasons, in.ShutdownReason)
	}
	return reasons
}

const testWorkerID = "worker-1"

// workerTest is a worker reading shard s, which has 3 records.
type workerTest struct {
	*Worker
	stream  *fakeStream
	cp      *memCheckpointer
	rp      *hookProcessor
	monitor *monitor
}

func newWorkerTest() *workerTest {
	wt := &workerTest{stream: &fakeStream{}, cp: newMemCheckpointer(), rp: &hookProcessor{}, monitor: &monitor{}}
	wt.stream.add("s")
	wt.stream.put("s", 3)
	cfg := config.NewKinesisClientLibConfig("app", "stream", "us-east-1", testWorkerID).
		WithInitialPositionInStream(config.TRIM_HORIZON).
		WithMonitoringService(wt.monitor)
	wt.Worker = NewWorker(wt.rp, cfg).WithKinesis(wt.stream.client()).WithCheckpointer(wt.cp)
	return wt
}

// runIn calls Run in a goroutine and returns its result.
func (wt *workerTest) runIn(ctx context.Context) <-chan error {
	result := make(chan error, 1)
	go func() { result <- wt.Run(ctx) }()
	return result
}

// stuck makes ProcessRecords ignore its context until release is called.
func (wt *workerTest) stuck() (batch <-chan *kcl.ProcessRecordsInput, release func()) {
	in, done := make(chan *kcl.ProcessRecordsInput, 1), make(chan struct{})
	wt.rp.onRecords = func(input *kcl.ProcessRecordsInput) error {
		in <- input
		<-done
		return nil
	}
	return in, func() { close(done) }
}

// elapse lets d pass, and then everything happen that is due.
func elapse(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

// ---- Run ----

// The last checkpoint, which the record processor makes in Shutdown, is stored,
// and then the lease is released.
func TestRun_StopsCleanlyWhenItsContextIsCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		var order []string
		wt.cp.onCall = func(_ context.Context, method string) error {
			if method == "CheckpointSequence" || method == "RemoveLeaseOwner" {
				order = append(order, method)
			}
			return nil
		}
		ctx, cancel := context.WithCancel(t.Context())
		result := wt.runIn(ctx)
		elapse(time.Minute)
		require.Equal(t, testWorkerID, wt.cp.row("s").owner)
		require.Empty(t, wt.cp.row("s").checkpoint)

		cancel()
		require.NoError(t, <-result)

		assert.Equal(t, []kcl.ShutdownReason{kcl.REQUESTED}, wt.rp.reasons())
		require.NoError(t, wt.rp.shutdownCtx)
		require.NoError(t, wt.rp.checkpointErr)
		assert.Equal(t, "2", wt.cp.row("s").checkpoint)
		assert.Empty(t, wt.cp.row("s").owner, "the lease is released")
		assert.Equal(t, []string{"CheckpointSequence", "RemoveLeaseOwner"}, order)
		assert.Equal(t, 1, wt.monitor.stopped())
		assert.Zero(t, wt.monitor.misuse)
	})
}

// A batch longer than the lease is finished and checkpointed within the grace
// period: its context stays valid, and the lease is renewed until the end.
func TestRun_FinishesTheBatchInProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		const batch = 15 * time.Second
		var during error
		wt.rp.onRecords = func(in *kcl.ProcessRecordsInput) error {
			time.Sleep(batch)
			during = in.Context.Err()
			return in.Checkpointer.Checkpoint(in.Records[1].SequenceNumber)
		}
		ctx, cancel := context.WithCancel(t.Context())
		result := wt.runIn(ctx)
		elapse(time.Second)
		start := time.Now()
		cancel()
		elapse(13 * time.Second)
		assert.True(t, wt.cp.row("s").timeout.After(time.Now()), "the lease is still renewed")

		require.NoError(t, <-result)
		assert.Equal(t, batch-time.Second, time.Since(start))
		require.NoError(t, during)
		assert.Equal(t, 1, wt.rp.batches)
		assert.Equal(t, "2", wt.cp.row("s").checkpoint)
		assert.Empty(t, wt.cp.row("s").owner)
	})
}

// Run doesn't wait for a record processor that is stuck. Nor does it release the
// lease, or another worker would read the shard while this one is still at it.
func TestRun_GraceRunsOutWithAStuckProcessor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		batch, release := wt.stuck()
		ctx, cancel := context.WithCancel(t.Context())
		result := wt.runIn(ctx)
		in := <-batch
		start := time.Now()
		cancel()

		err := <-result
		assert.Equal(t, config.DefaultShutdownGraceMillis*time.Millisecond, time.Since(start))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.ErrorContains(t, err, "ShutdownGraceMillis (20000 ms)")
		require.ErrorIs(t, in.Context.Err(), context.Canceled)
		assert.ErrorIs(t, in.Checkpointer.Checkpoint(nil), context.Canceled, "a late checkpoint is refused")

		synctest.Wait() // a renewal is due right now
		renewals := wt.cp.count("GetLease")
		elapse(time.Minute)
		assert.Equal(t, renewals, wt.cp.count("GetLease"), "the lease is left to expire")
		assert.Equal(t, testWorkerID, wt.cp.row("s").owner, "and not released")
		assert.Zero(t, wt.monitor.stopped(), "the consumer still reports to the monitoring service")
		require.ErrorIs(t, wt.Start(t.Context()), ErrAlreadyStarted)

		release()
		require.NoError(t, wt.Shutdown(t.Context()), "waits again")
		assert.Empty(t, wt.cp.row("s").owner, "released once nobody processes the shard any more")
		assert.Empty(t, wt.cp.row("s").checkpoint)
		assert.Equal(t, 1, wt.monitor.stopped())
		assert.Zero(t, wt.monitor.misuse)
	})
}

// A record processor that heeds its context is shut down once the grace has run
// out, so it can clean up, and its lease is released with a context of its own.
func TestRun_GraceRunsOutWithACooperativeProcessor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		wt.kclConfig.WithShutdownGraceMillis(3000)
		wt.rp.onRecords = func(in *kcl.ProcessRecordsInput) error {
			<-in.Context.Done()
			return in.Context.Err()
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		require.ErrorIs(t, wt.Run(ctx), context.DeadlineExceeded)
		synctest.Wait()
		assert.Equal(t, []kcl.ShutdownReason{kcl.REQUESTED}, wt.rp.reasons())
		assert.ErrorIs(t, wt.rp.shutdownCtx, context.Canceled)
		assert.Empty(t, wt.cp.row("s").owner)
		assert.Equal(t, 1, wt.monitor.stopped())
	})
}

func TestRun_ZeroGraceHasNoLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		wt.kclConfig.WithShutdownGraceMillis(0)
		wt.rp.onRecords = func(*kcl.ProcessRecordsInput) error { time.Sleep(time.Hour); return nil }
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		require.NoError(t, wt.Run(ctx))
		assert.Equal(t, "2", wt.cp.row("s").checkpoint)
	})
}

func TestRun_ReturnsTheStartError(t *testing.T) {
	assert.ErrorIs(t, NewWorker(nil, newTestConfig()).Run(t.Context()), ErrNoKinesisClient)
}

// Shutdown called from elsewhere ends Run too, with its own result.
func TestRun_ReturnsAfterShutdown(t *testing.T) {
	t.Run("clean", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			wt := newWorkerTest()
			result := wt.runIn(t.Context())
			elapse(time.Second)
			require.NoError(t, wt.Shutdown(t.Context()))
			require.NoError(t, <-result)
		})
	})
	t.Run("out of time", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			wt := newWorkerTest()
			batch, release := wt.stuck()
			result := wt.runIn(t.Context())
			<-batch
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			require.ErrorIs(t, wt.Shutdown(ctx), context.DeadlineExceeded)
			require.ErrorIs(t, <-result, context.DeadlineExceeded)
			release()
		})
	})
}

// ---- Shutdown ----

// Shutdown was called elsewhere and ran out of time: Run returns with it and
// doesn't start a grace period of its own.
func TestRun_ReturnsWhenAShutdownElsewhereRunsOutOfTime(t *testing.T) {
	for _, graceMillis := range []int{20000, 0} {
		synctest.Test(t, func(t *testing.T) {
			wt := newWorkerTest()
			wt.kclConfig.WithShutdownGraceMillis(graceMillis)
			batch, release := wt.stuck()
			res := wt.runIn(t.Context())
			<-batch
			start := time.Now()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			require.Equal(t, context.DeadlineExceeded, wt.Shutdown(ctx))
			require.ErrorIs(t, <-res, context.DeadlineExceeded)
			assert.Equal(t, 5*time.Second, time.Since(start))
			release()
		})
	}
}

func TestShutdown_BeforeStartAndRepeated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		require.NoError(t, wt.Shutdown(t.Context()))
		assert.Zero(t, wt.monitor.stopped())

		require.NoError(t, wt.Start(t.Context()), "the call before Start had no effect")
		require.ErrorIs(t, wt.Start(t.Context()), ErrAlreadyStarted)
		elapse(time.Second)
		require.NoError(t, wt.Shutdown(t.Context()))
		require.NoError(t, wt.Shutdown(t.Context()))
		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		require.NoError(t, wt.Shutdown(cancelled), "there is nothing to wait for any more")
		assert.Equal(t, 1, wt.monitor.stopped())
		assert.Len(t, wt.rp.reasons(), 1)

		// A worker that has stopped can be started, and stopped, again.
		wt.stream.put("s", 1)
		require.NoError(t, wt.Start(t.Context()))
		elapse(time.Second)
		require.NoError(t, wt.Shutdown(t.Context()))
		assert.Equal(t, "3", wt.cp.row("s").checkpoint)
		assert.Equal(t, 2, wt.monitor.stopped())
	})
}

// Each caller waits as long as its own context allows.
func TestShutdown_Concurrent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		batch, release := wt.stuck()
		require.NoError(t, wt.Start(t.Context()))
		in := <-batch

		start := time.Now()
		var wg sync.WaitGroup
		for i := range 10 {
			wg.Go(func() {
				timeout := time.Duration(i+1) * time.Second
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				assert.Equal(t, context.DeadlineExceeded, wt.Shutdown(ctx))
				assert.Equal(t, timeout, time.Since(start))
			})
		}
		for range 10 {
			wg.Go(func() { assert.NoError(t, wt.Shutdown(t.Context())) })
		}
		elapse(500 * time.Millisecond)
		require.NoError(t, in.Context.Err())
		elapse(time.Second)
		require.Error(t, in.Context.Err(), "the shortest one ends the grace period")
		elapse(time.Minute)
		release()
		wg.Wait()
		assert.Equal(t, 1, wt.monitor.stopped())
		assert.Len(t, wt.rp.reasons(), 1)
	})
}

// Shutdown doesn't wait for what isn't worth waiting for, wherever the worker is.
func TestShutdown_EndsSleepsAndReadsAtOnce(t *testing.T) {
	hang := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	for name, setup := range map[string]func(*workerTest){
		"between shard syncs": func(*workerTest) {},
		"during ListShards": func(wt *workerTest) {
			wt.WithKinesis(hangingClient("ListShards", wt.stream))
		},
		"during GetShardIterator": func(wt *workerTest) {
			wt.WithKinesis(hangingClient("GetShardIterator", wt.stream))
		},
		"during GetRecords": func(wt *workerTest) {
			wt.WithKinesis(hangingClient("GetRecords", wt.stream))
		},
		"while reading the leases": func(wt *workerTest) {
			wt.cp.onCall = func(ctx context.Context, method string) error {
				if method == "FetchCheckpoint" {
					return hang(ctx)
				}
				return nil
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				wt := newWorkerTest()
				setup(wt)
				require.NoError(t, wt.Start(t.Context()))
				elapse(time.Minute)

				start := time.Now()
				require.NoError(t, wt.Shutdown(t.Context()))
				assert.Zero(t, time.Since(start))
				assert.Empty(t, wt.cp.row("s").owner)
			})
		})
	}
}

// After a failed shard sync the event loop sleeps for up to 1.5 times the shard
// sync interval, except after the first one.
func TestShutdown_EndsTheSleepAfterAFailedShardSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		wt.kclConfig.WithShardSyncIntervalMillis(anHour)
		const errs = 100
		wt.stream.listErrs = errs
		failures := func() int {
			wt.stream.mu.Lock()
			defer wt.stream.mu.Unlock()
			return errs - wt.stream.listErrs
		}
		require.NoError(t, wt.Start(t.Context()))
		for failures() < 2 {
			elapse(time.Minute) // the sleep is at least half an hour
		}

		start := time.Now()
		require.NoError(t, wt.Shutdown(t.Context()))
		assert.Zero(t, time.Since(start))
		assert.Equal(t, 2, failures())
	})
}

// A lease that is being taken when the worker is told to stop isn't cut off: it
// may have been taken by then, and nobody would release it.
func TestShutdown_ReleasesALeaseTakenMeanwhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		leasing := make(chan struct{})
		wt.cp.onCall = func(_ context.Context, method string) error {
			if method == "GetLease" {
				close(leasing)
				time.Sleep(time.Second)
			}
			return nil
		}
		initialized := false
		wt.rp.onInitialize = func(*kcl.InitializationInput) { initialized = true }
		require.NoError(t, wt.Start(t.Context()))
		<-leasing

		require.NoError(t, wt.Shutdown(t.Context()))
		assert.False(t, wt.cp.row("s").timeout.IsZero(), "it was leased")
		assert.Empty(t, wt.cp.row("s").owner, "and released")
		assert.False(t, initialized)
	})
}

// Calls that hang are cancelled when the shutdown runs out of time, a release
// after releaseTimeout.
func TestShutdown_CancelsCallsInProgressWhenOutOfTime(t *testing.T) {
	for _, method := range []string{"GetLease", "CheckpointSequence", "RemoveLeaseOwner"} {
		t.Run(method, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				wt := newWorkerTest()
				hangs := false
				require.NoError(t, wt.Start(t.Context()))
				elapse(time.Second)
				wt.cp.mu.Lock()
				wt.cp.onCall = func(ctx context.Context, called string) error {
					if called != method {
						return nil
					}
					hangs = true
					<-ctx.Done()
					return ctx.Err()
				}
				wt.cp.mu.Unlock()
				elapse(5 * time.Second) // into a renewal

				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				require.Equal(t, context.DeadlineExceeded, wt.Shutdown(ctx))
				start := time.Now()
				require.NoError(t, wt.Shutdown(t.Context()))
				assert.True(t, hangs)
				if method == "RemoveLeaseOwner" {
					assert.Equal(t, releaseTimeout-3*time.Second, time.Since(start))
				} else {
					assert.Zero(t, time.Since(start))
					assert.Empty(t, wt.cp.row("s").owner)
				}
			})
		})
	}
}

// ---- Start ----

func TestStart_WithACancelledContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		require.ErrorIs(t, wt.Start(ctx), context.Canceled)
		require.ErrorIs(t, wt.Run(ctx), context.Canceled)
		assert.Zero(t, wt.cp.count("Init"))
		assert.Zero(t, wt.monitor.starts)
		require.NoError(t, wt.Shutdown(t.Context()))

		require.NoError(t, wt.Start(t.Context()), "a failed start can be repeated")
		require.NoError(t, wt.Shutdown(t.Context()))
	})
}

// Its context, or a Shutdown, ends a Start that is in progress.
func TestStart_IsInterrupted(t *testing.T) {
	for name, tc := range map[string]struct {
		interrupt func(t *testing.T, wt *workerTest, cancel func())
		message   string
	}{
		"by its context": {interrupt: func(_ *testing.T, _ *workerTest, cancel func()) { cancel() }},
		"by Shutdown": {
			interrupt: func(t *testing.T, wt *workerTest, _ func()) { assert.NoError(t, wt.Shutdown(t.Context())) },
			message:   "shut down while it was starting",
		},
	} {
		for _, heeds := range []bool{true, false} {
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					wt := newWorkerTest()
					wt.cp.onCall = func(ctx context.Context, _ string) error {
						<-ctx.Done()
						if heeds {
							return ctx.Err()
						}
						return nil // a checkpointer that doesn't tell
					}
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					result := make(chan error, 1)
					go func() { result <- wt.Start(ctx) }()
					synctest.Wait()

					tc.interrupt(t, wt, cancel)
					err := <-result
					require.ErrorIs(t, err, context.Canceled)
					assert.ErrorContains(t, err, tc.message)
					assert.Zero(t, wt.monitor.starts)
				})
			})
		}
	}
}

// The context of Start only bounds the initialization, but its values are kept.
func TestStart_ContextHasNoEffectAfterwards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		type key struct{}
		ctx, cancel := context.WithCancel(context.WithValue(t.Context(), key{}, "v"))
		var batch, initialize context.Context
		wt.rp.onInitialize = func(in *kcl.InitializationInput) { initialize = in.Context }
		wt.rp.onRecords = func(in *kcl.ProcessRecordsInput) error { batch = in.Context; return nil }
		require.NoError(t, wt.Start(ctx))
		cancel()
		elapse(time.Minute)

		require.Equal(t, 1, wt.rp.batches)
		for _, got := range []context.Context{initialize, batch} {
			require.NoError(t, got.Err())
			assert.Equal(t, "v", got.Value(key{}))
		}
		// A renewal has a context of its own, which ends with the call.
		assert.Equal(t, "v", wt.cp.contextOf("GetLease").Value(key{}))
		assert.True(t, wt.cp.row("s").timeout.After(time.Now()), "the lease is still being renewed")
		wt.stream.put("s", 1)
		elapse(time.Minute)
		assert.Equal(t, 2, wt.rp.batches)
		require.NoError(t, wt.Shutdown(t.Context()))
		assert.Error(t, initialize.Err(), "cancelled once the worker is done with the shard")
		assert.Equal(t, "v", wt.cp.contextOf("RemoveLeaseOwner").Value(key{}))
	})
}

// ---- lease loss and claim ----

// The batch's context is cancelled when another worker has taken the lease. The
// record processor gives up without an error, but although it was the last batch
// of the shard, that isn't taken for the end of the shard.
func TestProcessRecordsContext_CancelledOnLeaseLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		wt.stream.shards[0].closed = true
		var lost time.Time
		wt.rp.onRecords = func(in *kcl.ProcessRecordsInput) error {
			wt.cp.update("s", func(row *storedLease) {
				row.owner, row.timeout = "worker-2", time.Now().Add(time.Hour)
			})
			<-in.Context.Done()
			lost = time.Now()
			return nil
		}
		start := time.Now()
		require.NoError(t, wt.Start(t.Context()))
		elapse(time.Minute)

		assert.Equal(t, config.DefaultLeaseRefreshWaitTime*time.Millisecond, lost.Sub(start), "at the next renewal")
		assert.Empty(t, wt.rp.reasons())
		assert.Equal(t, "worker-2", wt.cp.row("s").owner)
		require.NoError(t, wt.Shutdown(t.Context()))
		assert.Equal(t, 1, wt.rp.batches)
	})
}

// A claim leaves the batch alone: it is finished, and the record processor
// checkpoints it before the lease is released.
// The lease table doesn't answer the renewals, as in a network partition.
// Another worker can take the shard over when the lease has expired, so the
// batch is cancelled then, and a shutdown doesn't wait for the call either.
func TestProcessRecordsContext_CancelledWhenARenewalHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		wt.cp.onCall = func(ctx context.Context, method string) error {
			if method != "GetLease" || wt.cp.count(method) == 1 {
				return nil
			}
			<-ctx.Done()
			return ctx.Err()
		}
		batch, release := wt.stuck()
		start := time.Now()
		require.NoError(t, wt.Start(t.Context()))
		in := <-batch
		lease := wt.cp.row("s").timeout.Sub(start)

		elapse(lease - time.Since(start) - time.Millisecond)
		require.NoError(t, in.Context.Err())
		elapse(time.Millisecond)
		require.Error(t, in.Context.Err())
		release()
		require.NoError(t, wt.Shutdown(t.Context()))
	})
}

func TestProcessRecordsContext_NotCancelledOnAClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wt := newWorkerTest()
		var during error
		wt.rp.onRecords = func(in *kcl.ProcessRecordsInput) error {
			wt.cp.update("s", func(row *storedLease) { row.claim = "worker-2" })
			time.Sleep(8 * time.Second)
			during = in.Context.Err()
			return nil
		}
		require.NoError(t, wt.Start(t.Context()))
		elapse(30 * time.Second)

		require.NoError(t, during)
		assert.Equal(t, []kcl.ShutdownReason{kcl.ZOMBIE}, wt.rp.reasons())
		require.NoError(t, wt.rp.shutdownCtx)
		require.NoError(t, wt.rp.checkpointErr)
		assert.Equal(t, "2", wt.cp.row("s").checkpoint)
		assert.Empty(t, wt.cp.row("s").owner)
		require.NoError(t, wt.Shutdown(t.Context()))
	})
}

// ---- the enhanced fan-out consumer's ARN ----

// kinesisFunc is the HTTP client of a Kinesis client. It gets the operation, and
// answers with the code of an error, or fails.
type kinesisFunc func(ctx context.Context, operation string) (code string, err error)

func (f kinesisFunc) Do(r *http.Request) (*http.Response, error) {
	_, operation, _ := strings.Cut(r.Header.Get("X-Amz-Target"), ".")
	code, err := f(r.Context(), operation)
	if err != nil {
		return nil, err
	}
	return &http.Response{
		StatusCode: http.StatusBadRequest,
		Header:     http.Header{"Content-Type": {"application/x-amz-json-1.1"}},
		Body:       io.NopCloser(strings.NewReader(`{"__type":"` + code + `"}`)),
		Request:    r,
	}, nil
}

type httpClientFunc func(*http.Request) (*http.Response, error)

func (f httpClientFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

func clientOf(c kinesis.HTTPClient) *kinesis.Client {
	return kinesis.New(kinesis.Options{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("key", "secret", ""),
		HTTPClient:  c,
	})
}

// hangingClient hangs on one operation until its context is cancelled, and
// leaves the others to stream.
func hangingClient(operation string, stream *fakeStream) *kinesis.Client {
	return clientOf(httpClientFunc(func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.Header.Get("X-Amz-Target"), "."+operation) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		return stream.Do(r)
	}))
}

// Errors that won't pass end the lookup at once, others are retried.
func TestFetchConsumerARN_OnlyRetriesWhatCanPass(t *testing.T) {
	for code, permanent := range map[string]bool{
		"AccessDeniedException":     true,
		"ResourceNotFoundException": true, // the stream, from DescribeStream
		"InvalidArgumentException":  true,
		"LimitExceededException":    false,
		"InternalFailureException":  false,
	} {
		t.Run(code, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var operations []string
				w := NewWorker(nil, newTestConfig()).WithKinesis(clientOf(kinesisFunc(func(_ context.Context, operation string) (string, error) {
					operations = append(operations, operation)
					return code, nil
				})))
				start := time.Now()
				_, err := w.fetchConsumerARNWithRetry(t.Context())

				var apiErr interface{ ErrorCode() string }
				require.ErrorAs(t, err, &apiErr)
				assert.Equal(t, code, apiErr.ErrorCode())
				if permanent {
					assert.Equal(t, []string{"DescribeStream"}, operations)
					assert.Zero(t, time.Since(start))
				} else {
					assert.GreaterOrEqual(t, len(operations), 11)
					assert.GreaterOrEqual(t, time.Since(start), time.Minute)
				}
			})
		})
	}
}

// The context of Start ends the wait before a retry, or a call.
func TestFetchConsumerARN_EndsWithTheContext(t *testing.T) {
	for name, answer := range map[string]kinesisFunc{
		"waiting": func(context.Context, string) (string, error) { return "LimitExceededException", nil },
		"calling": func(ctx context.Context, _ string) (string, error) { <-ctx.Done(); return "", ctx.Err() },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				wt := newWorkerTest()
				wt.kclConfig.WithEnhancedFanOutConsumerName("app")
				wt.WithKinesis(clientOf(answer))
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				start := time.Now()

				require.ErrorIs(t, wt.Start(ctx), context.DeadlineExceeded)
				assert.Equal(t, 10*time.Second, time.Since(start))
				assert.Zero(t, wt.cp.count("Init"))
			})
		})
	}
}

// ---- both consumers ----

// What cancels the context of a batch in progress, and what doesn't, for both
// consumers.
func TestConsumers_BatchContext(t *testing.T) {
	taken := chk.ErrLeaseNotAcquired{Cause: "taken"}
	for name, tc := range map[string]struct {
		renewal   error // that a renewal during the batch fails with, if any
		stop      bool  // whether the worker is told to stop during the batch
		cancelled bool
		reasons   []kcl.ShutdownReason
	}{
		"lease lost":        {renewal: taken, cancelled: true},
		"store unreachable": {renewal: errStoreTimeout, cancelled: true},
		"claim":             {renewal: chk.ErrClaimedByAnotherWorker, reasons: []kcl.ShutdownReason{kcl.ZOMBIE}},
		"graceful shutdown": {stop: true, reasons: []kcl.ShutdownReason{kcl.REQUESTED}},
	} {
		for _, consumer := range []string{"polling", "fan-out"} {
			t.Run(name+"/"+consumer, func(t *testing.T) {
				stopping, stop := context.WithCancel(context.Background())
				defer stop()
				cp := &renewalHook{}
				var batch error
				rp := &hookProcessor{onRecords: func(in *kcl.ProcessRecordsInput) error {
					if tc.stop {
						stop()
					} else {
						cp.fail(tc.renewal)
						// The renewal has failed, and what follows from it is done.
						assert.Eventually(t, func() bool {
							return cp.failed() && !strings.Contains(goroutines(), "renewLease")
						}, testTimeout, time.Millisecond)
					}
					if tc.cancelled {
						<-in.Context.Done()
					}
					batch = in.Context.Err()
					return batch
				}}
				cfg := handOverConfig()
				if errors.Is(tc.renewal, errStoreTimeout) {
					// Longer than the lease, so there is no time for a retry.
					cp.lease = time.Millisecond
				}
				common := commonShardConsumer{
					shard: handOverShard(), kc: &recordsKinesis{}, checkpointer: cp, recordProcessor: rp,
					kclConfig: cfg, mService: metrics.NoopMonitoringService{},
				}
				var sc shardConsumer = &pollingShardConsumer{commonShardConsumer: common, consumerID: testWorkerID, mService: common.mService}
				if consumer == "fan-out" {
					next := "c1"
					if tc.cancelled {
						// An interrupted batch isn't the end of the shard, even if
						// it is the last one.
						next = ""
					}
					common.kc = newFanOutKinesis(t, func(s *streamWriter) { s.accept(); s.event(next, "1"); s.hold() }).client
					sc = &fanOutShardConsumer{commonShardConsumer: common, consumerID: testWorkerID}
				}

				err := sc.getRecords(context.Background(), stopping)

				if tc.cancelled {
					require.ErrorIs(t, batch, context.Canceled)
				} else {
					require.NoError(t, batch)
				}
				assert.NotErrorIs(t, err, context.Canceled, "the cause is reported, not the interrupted batch")
				assert.Equal(t, 1, rp.batches)
				assert.ElementsMatch(t, tc.reasons, rp.reasons())
				assert.NoError(t, rp.checkpointErr)
				assert.True(t, cp.released)
			})
		}
	}
}

// renewalHook is a handOverCheckpointer whose renewals can be made to fail.
type renewalHook struct {
	handOverCheckpointer
	err      error
	lease    time.Duration
	failures int
}

func (c *renewalHook) failed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.failures > 0
}

func (c *renewalHook) fail(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.err = err
}

func (c *renewalHook) GetLease(ctx context.Context, s *par.ShardStatus, worker string) error {
	c.mu.Lock()
	err := c.err
	if err != nil {
		c.failures++
	}
	c.mu.Unlock()
	if err != nil {
		s.SetLeaseTimeout(time.Now().Add(c.lease))
		return err
	}
	return c.handOverCheckpointer.GetLease(ctx, s, worker)
}

// The release is made with a context of its own, bounded by releaseTimeout.
func TestReleaseLease_IgnoresACancelledContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newMemCheckpointer()
		cp.rows["s1"] = &storedLease{owner: testWorkerID}
		sc := &commonShardConsumer{shard: handOverShard(), checkpointer: cp, kclConfig: newTestConfig(), mService: metrics.NoopMonitoringService{}}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		sc.releaseLease(ctx)

		assert.Empty(t, cp.row("s1").owner)
		deadline, ok := cp.contextOf("RemoveLeaseOwner").Deadline()
		require.True(t, ok)
		assert.Equal(t, releaseTimeout, time.Until(deadline))
	})
}

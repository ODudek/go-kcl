package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	chkredis "github.com/ODudek/go-kcl/clientlibrary/checkpoint/redis"
	"github.com/ODudek/go-kcl/clientlibrary/config"
	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
	par "github.com/ODudek/go-kcl/clientlibrary/partition"
)

// The tests in this file run whole workers against an in-memory Kinesis stream
// and the Redis checkpointer, and look only at the records delivered and at the
// lease table.

// anHour is an interval in milliseconds that never elapses in a test.
const anHour = 3600 * 1000

// fakeStream is an in-memory Kinesis stream that can be resharded. It answers
// the requests of a real Kinesis client as its HTTP client.
type fakeStream struct {
	mu         sync.Mutex
	shards     []*fakeShard
	listShards int // ListShards calls answered
	listErrs   int // ListShards calls still to fail
}

type fakeShard struct {
	id, parent, adjacent string
	records              []string
	closed               bool
}

func (s *fakeStream) find(id string) *fakeShard {
	for _, shard := range s.shards {
		if shard.id == id {
			return shard
		}
	}
	return nil
}

// add creates an open shard with the given parents (none, one or two).
func (s *fakeStream) add(id string, parents ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	shard := &fakeShard{id: id}
	for i, p := range parents {
		s.find(p).closed = true
		if i == 0 {
			shard.parent = p
		} else {
			shard.adjacent = p
		}
	}
	s.shards = append(s.shards, shard)
}

// put writes n records to a shard, named "<shard>/<index>".
func (s *fakeStream) put(id string, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	shard := s.find(id)
	for range n {
		shard.records = append(shard.records, fmt.Sprintf("%s/%d", id, len(shard.records)))
	}
}

// trim drops a shard from the stream, as the end of the retention period does.
func (s *fakeStream) trim(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, shard := range s.shards {
		if shard.id == id {
			s.shards = append(s.shards[:i:i], s.shards[i+1:]...)
			return
		}
	}
}

func (s *fakeStream) syncs() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listShards
}

// Do implements the HTTP client of the Kinesis client (awsJson 1.1).
func (s *fakeStream) Do(r *http.Request) (*http.Response, error) {
	var in struct {
		ShardId, ShardIteratorType, StartingSequenceNumber, ShardIterator string
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	type object = map[string]any
	reply := func(status int, body object) (*http.Response, error) {
		data, err := json.Marshal(body)
		return &http.Response{
			StatusCode: status,
			Header:     http.Header{"Content-Type": {"application/x-amz-json-1.1"}},
			Body:       io.NopCloser(bytes.NewReader(data)),
			Request:    r,
		}, err
	}
	switch _, operation, _ := strings.Cut(r.Header.Get("X-Amz-Target"), "."); operation {
	case "ListShards":
		if s.listErrs > 0 {
			s.listErrs--
			return reply(http.StatusBadRequest, object{"__type": "InvalidArgumentException"})
		}
		s.listShards++
		var shards []object
		for _, shard := range s.shards {
			sequence := object{"StartingSequenceNumber": "0"}
			if shard.closed {
				sequence["EndingSequenceNumber"] = strconv.Itoa(len(shard.records))
			}
			entry := object{"ShardId": shard.id, "SequenceNumberRange": sequence,
				"HashKeyRange": object{"StartingHashKey": "0", "EndingHashKey": "1"}}
			if shard.parent != "" {
				entry["ParentShardId"] = shard.parent
			}
			if shard.adjacent != "" {
				entry["AdjacentParentShardId"] = shard.adjacent
			}
			shards = append(shards, entry)
		}
		return reply(http.StatusOK, object{"Shards": shards})
	case "GetShardIterator":
		shard := s.find(in.ShardId)
		if shard == nil {
			return reply(http.StatusBadRequest, object{"__type": "ResourceNotFoundException"})
		}
		next := 0
		switch in.ShardIteratorType {
		case "LATEST":
			next = len(shard.records)
		case "AFTER_SEQUENCE_NUMBER":
			last, err := strconv.Atoi(in.StartingSequenceNumber)
			if err != nil {
				return reply(http.StatusBadRequest, object{"__type": "InvalidArgumentException"})
			}
			next = last + 1
		}
		return reply(http.StatusOK, object{"ShardIterator": fmt.Sprintf("%s|%d", shard.id, next)})
	case "GetRecords":
		id, position, _ := strings.Cut(in.ShardIterator, "|")
		shard := s.find(id)
		if shard == nil {
			return reply(http.StatusBadRequest, object{"__type": "ResourceNotFoundException"})
		}
		next, _ := strconv.Atoi(position)
		records := []object{}
		for ; next < len(shard.records); next++ {
			records = append(records, object{"SequenceNumber": strconv.Itoa(next), "PartitionKey": "k", "Data": []byte(shard.records[next])})
		}
		body := object{"Records": records, "MillisBehindLatest": 0}
		if !shard.closed {
			body["NextShardIterator"] = fmt.Sprintf("%s|%d", id, next)
		}
		return reply(http.StatusOK, body)
	}
	return nil, fmt.Errorf("unexpected request %q", r.Header.Get("X-Amz-Target"))
}

func (s *fakeStream) client() *kinesis.Client {
	return kinesis.New(kinesis.Options{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("key", "secret", ""),
		HTTPClient:  s,
	})
}

// recordLog collects the records delivered to the processors of all workers.
type recordLog struct {
	mu      sync.Mutex
	records []string
	// skipCheckpoints makes the processors checkpoint only the end of a shard.
	skipCheckpoints bool
}

func (l *recordLog) CreateProcessor() kcl.IRecordProcessor { return &logProcessor{log: l} }

func (l *recordLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.records...)
}

// waitFor waits until every given record has been delivered.
func (l *recordLog) waitFor(t *testing.T, records ...string) {
	t.Helper()
	if !assert.Eventually(t, func() bool {
		got := map[string]bool{}
		for _, r := range l.all() {
			got[r] = true
		}
		for _, r := range records {
			if !got[r] {
				return false
			}
		}
		return true
	}, 10*time.Second, 5*time.Millisecond) {
		t.Fatalf("want %v delivered, got %v", records, l.all())
	}
}

type logProcessor struct{ log *recordLog }

func (p *logProcessor) Initialize(*kcl.InitializationInput) {}
func (p *logProcessor) ProcessRecords(in *kcl.ProcessRecordsInput) error {
	if len(in.Records) == 0 {
		return nil
	}
	p.log.mu.Lock()
	for _, r := range in.Records {
		p.log.records = append(p.log.records, string(r.Data))
	}
	skip := p.log.skipCheckpoints
	p.log.mu.Unlock()
	if !skip {
		_ = in.Checkpointer.Checkpoint(in.Records[len(in.Records)-1].SequenceNumber)
	}
	return nil
}
func (p *logProcessor) Shutdown(in *kcl.ShutdownInput) {
	if in.ShutdownReason == kcl.TERMINATE {
		_ = in.Checkpointer.Checkpoint(nil)
	}
}

// reshardConfig polls quickly and never syncs the shards again on its own, so
// a child shard is only found because the end of its parent woke the worker.
func reshardConfig(worker string, position config.InitialPositionInStream) *config.KinesisClientLibConfiguration {
	cfg := config.NewKinesisClientLibConfig("app", "stream", "us-east-1", worker).
		WithInitialPositionInStream(position).
		WithIdleTimeBetweenReadsInMillis(210). // below the limit of 5 reads a second
		WithShardSyncIntervalMillis(anHour).
		WithLeaseAcquisitionIntervalMillis(anHour)
	cfg.ParentShardPollIntervalMillis = anHour
	return cfg
}

func redisCheckpointer(t *testing.T, mr *miniredis.Miniredis, cfg *config.KinesisClientLibConfiguration) chk.Checkpointer {
	t.Helper()
	cp := chkredis.NewRedisCheckpoint(cfg, chkredis.RedisConfig{Address: mr.Addr()})
	require.NoError(t, cp.Init(t.Context()))
	return cp
}

func startWorker(t *testing.T, stream *fakeStream, cp chk.Checkpointer, cfg *config.KinesisClientLibConfiguration, log *recordLog) (stop func()) {
	t.Helper()
	w := NewWorker(log, cfg).WithKinesis(stream.client()).WithCheckpointer(cp)
	require.NoError(t, w.Start(t.Context()))
	var once sync.Once
	stop = func() { once.Do(func() { assert.NoError(t, w.Shutdown(context.Background())) }) }
	t.Cleanup(stop)
	return stop
}

// storedRow reads a shard's row back, as any worker would.
func storedRow(t *testing.T, cp chk.Checkpointer, id string) *par.ShardStatus {
	t.Helper()
	shard := &par.ShardStatus{ID: id, Mux: &sync.RWMutex{}}
	if err := cp.FetchCheckpoint(t.Context(), shard); !errors.Is(err, chk.ErrSequenceIDNotFound) {
		require.NoError(t, err)
	}
	return shard
}

func waitForCheckpoint(t *testing.T, cp chk.Checkpointer, id, checkpoint string) {
	t.Helper()
	require.Eventually(t, func() bool { return storedRow(t, cp, id).GetCheckpoint() == checkpoint },
		10*time.Second, 5*time.Millisecond, "%s never got checkpoint %s", id, checkpoint)
}

func names(shard string, n int) []string {
	records := make([]string, 0, n)
	for i := range n {
		records = append(records, fmt.Sprintf("%s/%d", shard, i))
	}
	return records
}

// requireOrder checks that every record of the shard before was delivered
// before any record of the shard after.
func requireOrder(t *testing.T, records []string, before, after string) {
	t.Helper()
	last, first := -1, len(records)
	for i, r := range records {
		if strings.HasPrefix(r, before+"/") {
			last = i
		}
		if strings.HasPrefix(r, after+"/") && first == len(records) {
			first = i
		}
	}
	require.Less(t, last, first, "%s must be read to its end before %s: %v", before, after, records)
}

// A split while a LATEST application is running: nothing written to the
// children before the worker found them is lost, the parent comes first, and
// the children start as soon as the parent has ended, without waiting for the
// next shard sync.
func TestResharding_SplitUnderLatestLosesNothing(t *testing.T) {
	stream, log := &fakeStream{}, &recordLog{}
	stream.add("p")
	stream.put("p", 3) // before the application started
	cfg := reshardConfig("worker-1", config.LATEST)
	cp := redisCheckpointer(t, miniredis.RunT(t), cfg)
	startWorker(t, stream, cp, cfg, log)

	require.Eventually(t, func() bool { return storedRow(t, cp, "p").GetLeaseTimeout() != time.Time{} }, 10*time.Second, time.Millisecond)
	time.Sleep(100 * time.Millisecond) // past the LATEST iterator
	stream.put("p", 2)
	stream.add("a", "p")
	stream.add("b", "p")
	stream.put("a", 2)
	stream.put("b", 2)

	log.waitFor(t, "p/3", "p/4", "a/0", "a/1", "b/0", "b/1")
	got := log.all()
	assert.ElementsMatch(t, []string{"p/3", "p/4", "a/0", "a/1", "b/0", "b/1"}, got)
	requireOrder(t, got, "p", "a")
	requireOrder(t, got, "p", "b")
}

// A merge waits for both parents, although one of them ends much later.
func TestResharding_MergeWaitsForBothParents(t *testing.T) {
	stream, log := &fakeStream{}, &recordLog{}
	stream.add("a")
	stream.add("b")
	stream.put("a", 1)
	stream.put("b", 1)
	stream.add("m", "a", "b")
	stream.put("m", 1)
	stream.find("b").closed = false // still being read
	cfg := reshardConfig("worker-1", config.TRIM_HORIZON)
	cp := redisCheckpointer(t, miniredis.RunT(t), cfg)
	startWorker(t, stream, cp, cfg, log)

	log.waitFor(t, "a/0", "b/0")
	waitForCheckpoint(t, cp, "a", chk.ShardEnd)
	time.Sleep(300 * time.Millisecond) // the end of a has woken the worker
	assert.NotContains(t, log.all(), "m/0")
	assert.False(t, hasStoredLease(t, cp, "m"), "no lease is held while waiting for the parents")

	stream.put("b", 1)
	stream.mu.Lock()
	stream.find("b").closed = true
	stream.mu.Unlock()
	log.waitFor(t, "m/0")
	got := log.all()
	requireOrder(t, got, "a", "m")
	requireOrder(t, got, "b", "m")
}

func hasStoredLease(t *testing.T, cp chk.Checkpointer, id string) bool {
	t.Helper()
	row := storedRow(t, cp, id)
	return row.GetLeaseOwner() != "" || !row.GetLeaseTimeout().IsZero()
}

// With room for one lease, a worker that leased a child first waited forever
// for a parent it had no room for. Map order is random, so without the gate
// this deadlocks in nearly every run: five generations must be leased in order.
func TestResharding_OneLeaseReadsEveryGenerationInOrder(t *testing.T) {
	stream, log := &fakeStream{}, &recordLog{}
	var want []string
	generations := []string{"g0", "g1", "g2", "g3", "g4"}
	for i, id := range generations {
		if i == 0 {
			stream.add(id)
		} else {
			stream.add(id, generations[i-1])
		}
		stream.put(id, 2)
		want = append(want, names(id, 2)...)
	}
	cfg := reshardConfig("worker-1", config.TRIM_HORIZON).WithMaxLeasesForWorker(1)
	startWorker(t, stream, redisCheckpointer(t, miniredis.RunT(t), cfg), cfg, log)

	log.waitFor(t, want...)
	assert.Equal(t, want, log.all())
}

// A new LATEST application on a stream that was resharded before: the closed
// shards are never leased, and the open ones start at LATEST rather than
// replaying the children's history.
func TestResharding_NewLatestApplicationSkipsTheHistory(t *testing.T) {
	stream, log := &fakeStream{}, &recordLog{}
	stream.add("p")
	stream.put("p", 5)
	stream.add("a", "p")
	stream.add("b", "p")
	stream.put("a", 5)
	stream.put("b", 5)
	stream.add("c", "a", "b")
	stream.put("c", 5)
	cfg := reshardConfig("worker-1", config.LATEST)
	cp := redisCheckpointer(t, miniredis.RunT(t), cfg)
	startWorker(t, stream, cp, cfg, log)

	require.Eventually(t, func() bool { return hasStoredLease(t, cp, "c") }, 10*time.Second, time.Millisecond, "the open shard isn't blocked by its closed parents")
	time.Sleep(100 * time.Millisecond) // past the LATEST iterator
	stream.put("c", 1)
	log.waitFor(t, "c/5")

	assert.Equal(t, []string{"c/5"}, log.all())
	for _, id := range []string{"p", "a", "b"} {
		assert.False(t, hasStoredLease(t, cp, id), "%s is history", id)
	}
}

// The application was down for longer than the retention period: the parent
// has left the stream with an old checkpoint. It can't be finished any more, so
// the child isn't held up by it, and starts at its first record.
func TestResharding_TrimmedUnfinishedParentDoesNotBlock(t *testing.T) {
	stream, log := &fakeStream{}, &recordLog{}
	stream.add("p")
	stream.add("a", "p")
	stream.put("a", 2)
	stream.trim("p")
	mr := miniredis.RunT(t)
	previous := reshardConfig("worker-0", config.LATEST)
	old := redisCheckpointer(t, mr, previous)
	p := storedRow(t, old, "p")
	require.NoError(t, old.GetLease(t.Context(), p, "worker-0"))
	p.SetCheckpoint("17")
	require.NoError(t, old.CheckpointSequence(t.Context(), p))

	cfg := reshardConfig("worker-1", config.LATEST)
	startWorker(t, stream, redisCheckpointer(t, mr, cfg), cfg, log)

	log.waitFor(t, "a/0", "a/1")
}

// The child's first worker stops before it has checkpointed anything. The next
// one, which never saw the split happen, still starts at the first record.
func TestResharding_ReleasedChildWithoutACheckpointStartsOver(t *testing.T) {
	stream := &fakeStream{}
	stream.add("p")
	mr := miniredis.RunT(t)
	cfg1 := reshardConfig("worker-1", config.LATEST)
	cp := redisCheckpointer(t, mr, cfg1)
	log1 := &recordLog{skipCheckpoints: true}
	stop := startWorker(t, stream, cp, cfg1, log1)
	require.Eventually(t, func() bool { return hasStoredLease(t, cp, "p") }, 10*time.Second, time.Millisecond)
	stream.add("a", "p")
	stream.put("a", 2)
	log1.waitFor(t, "a/0", "a/1")
	stop()
	require.Empty(t, storedRow(t, cp, "a").GetCheckpoint())

	log2 := &recordLog{}
	cfg2 := reshardConfig("worker-2", config.LATEST)
	startWorker(t, stream, redisCheckpointer(t, mr, cfg2), cfg2, log2)
	log2.waitFor(t, "a/0", "a/1")
}

// endFailingCheckpointer fails to store the first failures SHARD_ENDs.
type endFailingCheckpointer struct {
	chk.Checkpointer
	mu       sync.Mutex
	failures int
	failed   int
}

func (c *endFailingCheckpointer) CheckpointSequence(ctx context.Context, s *par.ShardStatus) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.GetCheckpoint() == chk.ShardEnd && c.failed < c.failures {
		c.failed++
		return errStoreTimeout
	}
	return c.Checkpointer.CheckpointSequence(ctx, s)
}

func (c *endFailingCheckpointer) attempts() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.failed
}

// A SHARD_END that couldn't be stored doesn't count, although the checkpoint in
// memory says it: the parent is leased and read again, and its children wait
// until its end has been stored. Both with and without an earlier checkpoint.
func TestResharding_FailedShardEndIsRetriedAndBlocksTheChildren(t *testing.T) {
	for name, skip := range map[string]bool{"checkpointed before": false, "no checkpoint before": true} {
		t.Run(name, func(t *testing.T) {
			stream, log := &fakeStream{}, &recordLog{skipCheckpoints: skip}
			stream.add("p")
			stream.put("p", 1)
			stream.add("a", "p")
			stream.put("a", 1)
			cfg := reshardConfig("worker-1", config.TRIM_HORIZON).WithLeaseAcquisitionIntervalMillis(50)
			cp := &endFailingCheckpointer{Checkpointer: redisCheckpointer(t, miniredis.RunT(t), cfg), failures: 3}
			startWorker(t, stream, cp, cfg, log)

			require.Eventually(t, func() bool {
				read := log.all()
				ended := cp.attempts()
				if ended < 3 {
					assert.NotContains(t, read, "a/0", "the child started after %d failed SHARD_ENDs", ended)
				}
				return ended == 3
			}, 10*time.Second, time.Millisecond, "the parent was not leased again")
			log.waitFor(t, "a/0")
			assert.Equal(t, chk.ShardEnd, storedRow(t, cp, "p").GetCheckpoint())
			requireOrder(t, log.all(), "p", "a")
		})
	}
}

// When SHARD_END can never be stored, the parent's consumer ends over and over.
// That doesn't wake the worker: it leases the parent again after the normal
// interval.
func TestResharding_FailingShardEndDoesNotSpin(t *testing.T) {
	stream, log := &fakeStream{}, &recordLog{}
	stream.add("p")
	stream.put("p", 1)
	stream.add("a", "p")
	cfg := reshardConfig("worker-1", config.TRIM_HORIZON)
	cp := &endFailingCheckpointer{Checkpointer: redisCheckpointer(t, miniredis.RunT(t), cfg), failures: 1 << 30}
	startWorker(t, stream, cp, cfg, log)

	require.Eventually(t, func() bool { return cp.attempts() == 1 }, 10*time.Second, time.Millisecond)
	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, 1, cp.attempts())
	assert.Equal(t, 1, stream.syncs(), "only the one at the start")
}

// A shard sync that fails right after a shard ended is retried after
// LeaseAcquisitionIntervalMillis, not after a full ShardSyncIntervalMillis.
func TestResharding_FailedSyncAfterAShardEndIsRetriedSoon(t *testing.T) {
	stream, log := &fakeStream{}, &recordLog{}
	stream.add("p")
	cfg := reshardConfig("worker-1", config.TRIM_HORIZON).WithLeaseAcquisitionIntervalMillis(50)
	startWorker(t, stream, redisCheckpointer(t, miniredis.RunT(t), cfg), cfg, log)
	// The first sync leases p, the second one finds nothing to do and is
	// followed by the hour-long wait.
	require.Eventually(t, func() bool { return stream.syncs() == 2 }, 10*time.Second, time.Millisecond)

	stream.mu.Lock()
	stream.listErrs = 2
	stream.mu.Unlock()
	stream.add("a", "p")
	stream.put("a", 1)

	log.waitFor(t, "a/0")
}

// Two workers: the one that doesn't hold the parent finds out that it has ended
// by polling, every ParentShardPollIntervalMillis.
func TestResharding_AnotherWorkerTakesTheChildAfterTheParentPoll(t *testing.T) {
	stream := &fakeStream{}
	stream.add("p")
	stream.add("a", "p")
	stream.put("a", 1)
	mr := miniredis.RunT(t)
	cfg := reshardConfig("worker-1", config.TRIM_HORIZON).WithFailoverTimeMillis(60000)
	other := redisCheckpointer(t, mr, reshardConfig("worker-2", config.TRIM_HORIZON).WithFailoverTimeMillis(60000))
	p := storedRow(t, other, "p")
	require.NoError(t, other.GetLease(t.Context(), p, "worker-2"))

	cfg.ParentShardPollIntervalMillis = 50
	log := &recordLog{}
	startWorker(t, stream, redisCheckpointer(t, mr, cfg), cfg, log)
	require.Eventually(t, func() bool { return stream.syncs() >= 3 }, 10*time.Second, time.Millisecond, "the worker polls while the child is blocked")
	require.Empty(t, log.all())

	p.SetCheckpoint(chk.ShardEnd)
	require.NoError(t, other.CheckpointSequence(t.Context(), p))
	log.waitFor(t, "a/0")
	time.Sleep(100 * time.Millisecond)
	settled := stream.syncs()
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, settled, stream.syncs(), "nothing is blocked any more, so the worker stops polling")
}

func TestSyncShard_ReadsBothParents(t *testing.T) {
	stream := &fakeStream{}
	stream.add("a")
	stream.add("b")
	stream.add("m", "a", "b")
	w := NewWorker(&recordLog{}, reshardConfig("worker-1", config.LATEST)).WithKinesis(stream.client()).WithCheckpointer(&fakeCheckpointer{})
	require.NoError(t, w.initialize(t.Context()))

	require.NoError(t, w.syncShard(t.Context()))

	require.Len(t, w.shardStatus, 3)
	assert.Equal(t, []string{"a", "b"}, parentIDs(w.shardStatus["m"]))
	assert.Empty(t, parentIDs(w.shardStatus["a"]))
}

package worker

import (
	"context"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	"github.com/ODudek/go-kcl/clientlibrary/config"
	"github.com/ODudek/go-kcl/clientlibrary/metrics"
	par "github.com/ODudek/go-kcl/clientlibrary/partition"
)

// lineageCheckpointer is a fakeCheckpointer whose rows can be unreadable, and
// which removes rows and counts the reads of each.
type lineageCheckpointer struct {
	fakeCheckpointer
	unreadable map[string]bool
	reads      map[string]int
	removed    []string
	removeErr  error
}

func (c *lineageCheckpointer) FetchCheckpoint(ctx context.Context, s *par.ShardStatus) error {
	c.reads[s.ID]++
	if c.unreadable[s.ID] {
		return errStoreTimeout
	}
	return c.fakeCheckpointer.FetchCheckpoint(ctx, s)
}

func (c *lineageCheckpointer) RemoveLeaseInfo(ctx context.Context, id string) error {
	if c.removeErr != nil {
		return c.removeErr
	}
	delete(c.store, id)
	c.removed = append(c.removed, id)
	return nil
}

func shardWith(id string, closed bool, parents ...string) *par.ShardStatus {
	s := &par.ShardStatus{ID: id, Mux: &sync.RWMutex{}}
	if closed {
		s.EndingSequenceNumber = "9"
	}
	if len(parents) > 0 {
		s.ParentShardId = parents[0]
	}
	if len(parents) > 1 {
		s.AdjacentParentShardId = parents[1]
	}
	return s
}

func open(id string, parents ...string) *par.ShardStatus   { return shardWith(id, false, parents...) }
func closed(id string, parents ...string) *par.ShardStatus { return shardWith(id, true, parents...) }

// rows is the lease table of a test.
type rows map[string]*storedLease

// expired is the row of a shard whose worker is gone.
func expired(checkpoint string) *storedLease {
	return &storedLease{owner: "worker-gone", timeout: time.Now().Add(-time.Minute), checkpoint: checkpoint}
}

// held is the row of a shard another worker is reading.
func held(checkpoint string) *storedLease {
	return &storedLease{owner: "worker-2", timeout: time.Now().Add(time.Minute), checkpoint: checkpoint}
}

func newLineageWorker(position config.InitialPositionInStream, table rows, shards ...*par.ShardStatus) (*Worker, *lineageCheckpointer) {
	if table == nil {
		table = rows{}
	}
	cp := &lineageCheckpointer{fakeCheckpointer: fakeCheckpointer{store: table}, unreadable: map[string]bool{}, reads: map[string]int{}}
	now := time.Now()
	cfg := config.NewKinesisClientLibConfig("app", "stream", "us-east-1", "worker-1").
		WithInitialPositionInStream(position).WithLeaseStealing(true)
	if position == config.AT_TIMESTAMP {
		cfg.WithTimestampAtInitialPositionInStream(&now)
	}
	w := &Worker{
		workerID: "worker-1", kclConfig: cfg, checkpointer: cp, processorFactory: &recordLog{},
		mService: metrics.NoopMonitoringService{}, shardStatus: map[string]*par.ShardStatus{},
		consumers: map[string]bool{}, delistedShards: map[string]bool{},
		shardEnded: make(chan struct{}, 1),
	}
	for _, s := range shards {
		w.shardStatus[s.ID] = s
	}
	return w, cp
}

func idsOf(shards []*par.ShardStatus) []string {
	ids := []string{}
	for _, s := range shards {
		ids = append(ids, s.ID)
	}
	sort.Strings(ids)
	return ids
}

// startOf returns where a consumer of the shard would start reading.
func startOf(t *testing.T, w *Worker, id string) types.ShardIteratorType {
	t.Helper()
	shard := w.shardStatus[id]
	sc, ok := w.newShardConsumer(shard, w.currentLineage().startsAtTrimHorizon(t.Context(), shard)).(*PollingShardConsumer)
	require.True(t, ok)
	position, err := sc.getStartingPosition(t.Context())
	require.NoError(t, err)
	return position.Type
}

const (
	latest      = types.ShardIteratorTypeLatest
	trimHorizon = types.ShardIteratorTypeTrimHorizon
	atTimestamp = types.ShardIteratorTypeAtTimestamp
	afterNumber = types.ShardIteratorTypeAfterSequenceNumber
)

// Which free shards acquireLeases leases, and where they start.
func TestAcquireLeases_ParentGate(t *testing.T) {
	for name, tc := range map[string]struct {
		position   config.InitialPositionInStream
		table      rows
		unreadable []string
		shards     []*par.ShardStatus
		// want maps the leased shards to where they start.
		want    map[string]types.ShardIteratorType
		blocked bool
	}{
		"split, parent unfinished": {
			position: config.LATEST, table: rows{"p": held("5")},
			shards:  []*par.ShardStatus{closed("p"), open("a", "p"), open("b", "p")},
			blocked: true,
		},
		"split, parent leased but never checkpointed": {
			position: config.LATEST, table: rows{"p": held("")},
			shards:  []*par.ShardStatus{closed("p"), open("a", "p")},
			blocked: true,
		},
		"split, parent finished": {
			position: config.LATEST, table: rows{"p": expired(chk.ShardEnd)},
			shards: []*par.ShardStatus{closed("p"), open("a", "p"), open("b", "p")},
			want:   map[string]types.ShardIteratorType{"a": trimHorizon, "b": trimHorizon},
		},
		"unfinished parent without a worker goes first": {
			position: config.LATEST, table: rows{"p": expired("5")},
			shards:  []*par.ShardStatus{closed("p"), open("a", "p")},
			want:    map[string]types.ShardIteratorType{"p": afterNumber},
			blocked: true,
		},
		"merge, only the parent finished": {
			position: config.LATEST, table: rows{"p": expired(chk.ShardEnd), "q": held("5")},
			shards:  []*par.ShardStatus{closed("p"), closed("q"), open("m", "p", "q")},
			blocked: true,
		},
		"merge, only the adjacent parent finished": {
			position: config.LATEST, table: rows{"p": held("5"), "q": expired(chk.ShardEnd)},
			shards:  []*par.ShardStatus{closed("p"), closed("q"), open("m", "p", "q")},
			blocked: true,
		},
		"merge, both parents finished": {
			position: config.LATEST, table: rows{"p": expired(chk.ShardEnd), "q": expired(chk.ShardEnd)},
			shards: []*par.ShardStatus{closed("p"), closed("q"), open("m", "p", "q")},
			want:   map[string]types.ShardIteratorType{"m": trimHorizon},
		},
		"merge, lineage known only through the adjacent parent": {
			position: config.LATEST, table: rows{"q": expired(chk.ShardEnd)},
			shards: []*par.ShardStatus{closed("p"), closed("q"), open("m", "p", "q")},
			want:   map[string]types.ShardIteratorType{"m": trimHorizon},
		},
		// a was split off and split again while the application was down: it is
		// closed and nobody has leased it, but its records are still to be read.
		"closed middle generation is read before its children": {
			position: config.LATEST, table: rows{"p": expired(chk.ShardEnd)},
			shards:  []*par.ShardStatus{closed("p"), closed("a", "p"), open("c", "a"), open("d", "a")},
			want:    map[string]types.ShardIteratorType{"a": trimHorizon},
			blocked: true,
		},
		"several unread generations wait for the oldest": {
			position: config.LATEST, table: rows{"p": held("5")},
			shards:  []*par.ShardStatus{closed("p"), closed("a", "p"), closed("b", "a"), open("c", "b")},
			blocked: true,
		},
		"new LATEST application on a resharded stream": {
			position: config.LATEST,
			shards:   []*par.ShardStatus{closed("p"), closed("a", "p"), closed("b", "p"), open("m", "a", "b"), open("s")},
			want:     map[string]types.ShardIteratorType{"m": latest, "s": latest},
		},
		"new TRIM_HORIZON application reads the oldest first": {
			position: config.TRIM_HORIZON,
			shards:   []*par.ShardStatus{closed("p"), closed("q"), closed("a", "p"), open("m", "a", "q")},
			want:     map[string]types.ShardIteratorType{"p": trimHorizon, "q": trimHorizon},
			blocked:  true,
		},
		"new AT_TIMESTAMP application reads the oldest first": {
			position: config.AT_TIMESTAMP,
			shards:   []*par.ShardStatus{closed("p"), open("a", "p")},
			want:     map[string]types.ShardIteratorType{"p": atTimestamp},
			blocked:  true,
		},
		"AT_TIMESTAMP child keeps the timestamp": {
			position: config.AT_TIMESTAMP, table: rows{"p": expired(chk.ShardEnd)},
			shards: []*par.ShardStatus{closed("p"), open("a", "p")},
			want:   map[string]types.ShardIteratorType{"a": atTimestamp},
		},
		// It started at LATEST after the splits, so p and a have no row.
		"TRIM_HORIZON set later doesn't go back to the history of a LATEST application": {
			position: config.TRIM_HORIZON, table: rows{"c": expired("7"), "d": held("8")},
			shards: []*par.ShardStatus{closed("p"), closed("a", "p"), open("c", "a"), open("d", "a")},
			want:   map[string]types.ShardIteratorType{"c": afterNumber},
		},
		"AT_TIMESTAMP set later doesn't either": {
			position: config.AT_TIMESTAMP, table: rows{"c": expired("7")},
			shards: []*par.ShardStatus{closed("p"), closed("a", "p"), open("c", "a")},
			want:   map[string]types.ShardIteratorType{"c": afterNumber},
		},
		// Version 0.9.0 could lease c before a. The application has read p, so
		// a is a gap and not history.
		"closed shard between two that were read is still to be read": {
			position: config.TRIM_HORIZON, table: rows{"p": expired(chk.ShardEnd), "c": expired("7")},
			shards:  []*par.ShardStatus{closed("p"), closed("a", "p"), open("c", "a")},
			want:    map[string]types.ShardIteratorType{"a": trimHorizon},
			blocked: true,
		},
		// c's row would show that a is history. Leasing a would make it not so.
		"unreadable child decides whether its parent is history": {
			position: config.TRIM_HORIZON, table: rows{"c": expired("7")}, unreadable: []string{"c"},
			shards:  []*par.ShardStatus{closed("a"), open("c", "a")},
			blocked: true,
		},
		"trimmed parent with an unfinished checkpoint": {
			position: config.LATEST, table: rows{"p": expired("5")},
			shards: []*par.ShardStatus{open("a", "p")},
			want:   map[string]types.ShardIteratorType{"a": trimHorizon},
		},
		"trimmed parent never consumed": {
			position: config.LATEST,
			shards:   []*par.ShardStatus{open("a", "p")},
			want:     map[string]types.ShardIteratorType{"a": latest},
		},
		"trimmed grandparent makes the closed parent consumable": {
			position: config.LATEST, table: rows{"p": expired("5")},
			shards:  []*par.ShardStatus{closed("a", "p"), open("b", "a")},
			want:    map[string]types.ShardIteratorType{"a": trimHorizon},
			blocked: true,
		},
		"child released before its first checkpoint": {
			position: config.LATEST, table: rows{"p": expired(chk.ShardEnd), "a": expired("")},
			shards: []*par.ShardStatus{closed("p"), open("a", "p")},
			want:   map[string]types.ShardIteratorType{"a": trimHorizon},
		},
		"child with a checkpoint resumes from it": {
			position: config.LATEST, table: rows{"p": expired(chk.ShardEnd), "a": expired("7")},
			shards: []*par.ShardStatus{closed("p"), open("a", "p")},
			want:   map[string]types.ShardIteratorType{"a": afterNumber},
		},
		"unreadable parent": {
			position: config.LATEST, table: rows{"p": expired(chk.ShardEnd)}, unreadable: []string{"p"},
			shards:  []*par.ShardStatus{closed("p"), open("a", "p")},
			blocked: true,
		},
		// Leasing b here would start it at LATEST: only p's row shows that the
		// application was reading its ancestors.
		"unreadable grandparent": {
			position: config.LATEST, table: rows{"p": expired(chk.ShardEnd)}, unreadable: []string{"p"},
			shards:  []*par.ShardStatus{closed("p"), closed("a", "p"), open("b", "a")},
			blocked: true,
		},
		"unreadable trimmed parent decides the start, so it is waited for": {
			position: config.LATEST, table: rows{"p": expired("5")}, unreadable: []string{"p"},
			shards:  []*par.ShardStatus{open("a", "p")},
			blocked: true,
		},
		"unreadable trimmed parent doesn't matter to a child with a checkpoint": {
			position: config.LATEST, table: rows{"p": expired("5"), "a": expired("7")}, unreadable: []string{"p"},
			shards: []*par.ShardStatus{open("a", "p")},
			want:   map[string]types.ShardIteratorType{"a": afterNumber},
		},
		"shard listed as its own ancestor": {
			position: config.LATEST,
			shards:   []*par.ShardStatus{closed("a", "b"), closed("b", "a"), open("s")},
			want:     map[string]types.ShardIteratorType{"s": latest},
		},
	} {
		t.Run(name, func(t *testing.T) {
			w, cp := newLineageWorker(tc.position, tc.table, tc.shards...)
			for _, id := range tc.unreadable {
				cp.unreadable[id] = true
			}

			got := map[string]types.ShardIteratorType{}
			for _, id := range idsOf(w.acquireLeases(t.Context(), t.Context())) {
				got[id] = startOf(t, w, id)
			}

			if tc.want == nil {
				tc.want = map[string]types.ShardIteratorType{}
			}
			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.blocked, w.hasBlockedShards(t.Context()))
		})
	}
}

// With room for one lease, the parent is always the one leased, whatever the
// map order.
func TestAcquireLeases_OneLeaseNeverGoesToAChildFirst(t *testing.T) {
	for range 50 {
		w, cp := newLineageWorker(config.TRIM_HORIZON, nil,
			closed("p"), closed("a", "p"), closed("b", "p"), open("m", "a", "b"))
		w.kclConfig.MaxLeasesForWorker = 1
		w.acquireLeases(t.Context(), t.Context())
		require.Equal(t, []string{"p"}, cp.leased)
	}
}

// A shard first seen open is consumed even if it closes before anyone leases it.
func TestAcquireLeases_ShardClosedAfterItWasFoundIsLeased(t *testing.T) {
	stream := &fakeStream{}
	stream.add("p")
	w, _ := newLineageWorker(config.LATEST, nil)
	w.streamName, w.kc = "stream", stream.client()
	require.NoError(t, w.syncShard(t.Context()))
	stream.add("a", "p")
	require.NoError(t, w.syncShard(t.Context()))

	assert.Equal(t, []string{"p"}, idsOf(w.acquireLeases(t.Context(), t.Context())))
	assert.True(t, w.hasBlockedShards(t.Context()))
}

// The record processor's checkpointer sets the checkpoint in memory before
// storing it, so while this worker still consumes the parent, its SHARD_END may
// not be stored yet, and may never be.
func TestAcquireLeases_ParentStillConsumedBlocksWhateverItsCheckpointInMemory(t *testing.T) {
	w, cp := newLineageWorker(config.LATEST, rows{"p": {owner: "worker-1", timeout: time.Now().Add(time.Minute), checkpoint: "5"}},
		closed("p"), open("a", "p"))
	p := w.shardStatus["p"]
	p.SetLeaseOwner("worker-1")
	p.SetCheckpoint(chk.ShardEnd)
	w.setConsuming("p", true)

	assert.Empty(t, w.acquireLeases(t.Context(), t.Context()))
	assert.Empty(t, cp.leased)

	// The write failed and the consumer exited: p is read again, a waits.
	w.consumerExited(p)
	assert.Equal(t, []string{"p"}, idsOf(w.acquireLeases(t.Context(), t.Context())))
	assert.True(t, w.hasBlockedShards(t.Context()))
}

// The same when p has never been checkpointed: there is no stored checkpoint to
// replace the SHARD_END in memory.
func TestAcquireLeases_UnstoredShardEndWithoutAStoredCheckpointIsDropped(t *testing.T) {
	w, _ := newLineageWorker(config.LATEST, rows{"p": {timeout: time.Now()}}, closed("p"), open("a", "p"))
	w.shardStatus["p"].SetCheckpoint(chk.ShardEnd)

	assert.Equal(t, []string{"p"}, idsOf(w.acquireLeases(t.Context(), t.Context())))
	assert.True(t, w.hasBlockedShards(t.Context()))
}

// Another worker's sync noticed first that the finished p has left the stream,
// and removed its row, while this worker still lists it.
func TestAcquireLeases_FinishedShardWhoseRowWasRemovedIsNotLeasedAgain(t *testing.T) {
	for _, position := range []config.InitialPositionInStream{config.LATEST, config.TRIM_HORIZON} {
		w, cp := newLineageWorker(position, rows{"p": expired(chk.ShardEnd), "a": held("7")}, closed("p"), open("a", "p"))
		require.Empty(t, w.acquireLeases(t.Context(), t.Context()))
		require.NoError(t, cp.RemoveLeaseInfo(t.Context(), "p"))

		assert.Empty(t, w.acquireLeases(t.Context(), t.Context()))
		assert.Empty(t, cp.leased)
		assert.False(t, w.hasBlockedShards(t.Context()))
	}
}

// eventLoop must find the shard no longer consumed when it is woken, and is
// woken only for a shard that ended.
func TestConsumerExited_WakesTheLoopForAnEndedShard(t *testing.T) {
	w, _ := newLineageWorker(config.LATEST, nil, open("s"), closed("p"), closed("q"))
	exit := func(id, checkpoint string) (woken bool) {
		w.setConsuming(id, true)
		w.shardStatus[id].SetCheckpoint(checkpoint)
		w.consumerExited(w.shardStatus[id])
		require.False(t, w.isConsuming(id))
		select {
		case <-w.shardEnded:
			return true
		default:
			return false
		}
	}

	assert.False(t, exit("s", "5"), "an error or a handover, not the end of the shard")
	assert.True(t, exit("p", chk.ShardEnd))
	assert.True(t, exit("q", chk.ShardEnd))

	// Two shards that end before the loop gets to it share one wake-up.
	w.consumerExited(w.shardStatus["p"])
	w.consumerExited(w.shardStatus["q"])
	assert.Len(t, w.shardEnded, 1)
}

// Shards nobody may lease yet, or ever, are no load to share: they don't count
// as open, while a blocked shard that is held counts for its holder.
func TestActiveWorkers_CountsOnlyShardsThatCanBeRead(t *testing.T) {
	w, _ := newLineageWorker(config.LATEST, rows{"p": held("5"), "b": held("")},
		closed("p"), open("a", "p"), // a is blocked and free
		open("b", "p"), // blocked, leased by an older version
		closed("history"), open("s"))
	w.refreshShards(t.Context())

	workers, open := w.activeWorkers(t.Context())

	assert.Equal(t, 3, open, "p, b and s")
	assert.Equal(t, []string{"b", "p"}, idsOf(workers["worker-2"]))
}

// rebalance doesn't steal while a shard is free, but a free shard that can't be
// leased yet must not keep it from stealing.
func TestRebalance_BlockedAndHistoryShardsDontPreventStealing(t *testing.T) {
	w, cp := newLineageWorker(config.LATEST,
		rows{"p": held("5"), "s1": held("1"), "s2": held("2"), "s3": held("3")},
		closed("p"), open("a", "p"), closed("history"), open("s1"), open("s2"), open("s3"))
	require.Empty(t, w.acquireLeases(t.Context(), t.Context()))

	require.NoError(t, w.rebalance(t.Context()))

	assert.Len(t, cp.claims, 2, "4 open shards over 2 workers")
	assert.NotContains(t, cp.claims, "a")
}

// A child leased early by an older version is not claimed: this worker wouldn't
// lease it while its parent is unfinished, so the claim would only tie it up.
func TestRebalance_DoesNotClaimABlockedShard(t *testing.T) {
	for range 20 {
		w, cp := newLineageWorker(config.LATEST, rows{"p": held("5"), "a": held(""), "b": held("")},
			closed("p"), open("a", "p"), open("b", "p"))
		require.Empty(t, w.acquireLeases(t.Context(), t.Context()))

		require.NoError(t, w.rebalance(t.Context()))
		require.Equal(t, []string{"p"}, cp.claims)
	}
}

// The row of a trimmed parent is read once per refresh, however many shards ask,
// and not at all when no shard's start depends on it.
func TestLineage_ReadsTrimmedParentsOnlyWhenNeeded(t *testing.T) {
	w, cp := newLineageWorker(config.LATEST, rows{"p": expired("5")}, open("a", "p"), open("b", "p"))
	require.Len(t, w.acquireLeases(t.Context(), t.Context()), 2)
	assert.Equal(t, 1, cp.reads["p"])

	w, cp = newLineageWorker(config.LATEST, rows{"p": expired("5"), "a": expired("7")}, open("a", "p"))
	require.Len(t, w.acquireLeases(t.Context(), t.Context()), 1)
	assert.Zero(t, cp.reads["p"], "a resumes from its checkpoint")

	w, cp = newLineageWorker(config.TRIM_HORIZON, nil, open("a", "p"))
	require.Len(t, w.acquireLeases(t.Context(), t.Context()), 1)
	assert.Zero(t, cp.reads["p"], "TRIM_HORIZON is what the answer could change it to")
}

// A stream that splits and merges over and over has 2^n paths to its oldest
// shard.
func TestLineage_ManyGenerationsOfSplitsAndMerges(t *testing.T) {
	shards := []*par.ShardStatus{closed("m0")}
	name := func(prefix string, i int) string { return prefix + string(rune('0'+i/10)) + string(rune('0'+i%10)) }
	previous := "m0"
	for i := 1; i < 60; i++ {
		a, b, m := name("a", i), name("b", i), name("m", i)
		shards = append(shards, closed(a, previous), closed(b, previous), closed(m, a, b))
		previous = m
	}
	shards = append(shards, open("last", previous))
	w, _ := newLineageWorker(config.LATEST, nil, shards...)

	assert.Equal(t, []string{"last"}, idsOf(w.acquireLeases(t.Context(), t.Context())))
	assert.Equal(t, latest, startOf(t, w, "last"))
}

// The fan-out consumer starts a child where the polling one does.
func TestFanOutConsumer_StartsAChildAtTrimHorizon(t *testing.T) {
	w, _ := newLineageWorker(config.LATEST, nil, open("a", "p"))
	w.kclConfig.EnableEnhancedFanOutConsumer = true
	for startAtTrimHorizon, want := range map[bool]types.ShardIteratorType{true: trimHorizon, false: latest} {
		sc, ok := w.newShardConsumer(w.shardStatus["a"], startAtTrimHorizon).(*FanOutShardConsumer)
		require.True(t, ok)
		position, err := sc.getStartingPosition(t.Context())
		require.NoError(t, err)
		assert.Equal(t, want, position.Type)
	}
}

func TestNextLoopDelayMillis_WhileAShardIsBlockedUsesTheParentPollInterval(t *testing.T) {
	cfg := config.NewKinesisClientLibConfig("app", "stream", "us-east-1", "worker-1").
		WithShardSyncIntervalMillis(60000).
		WithLeaseAcquisitionIntervalMillis(2000)
	cfg.ParentShardPollIntervalMillis = 10000
	between := func(low, high int, acquired bool) {
		t.Helper()
		for range 200 {
			d := nextLoopDelayMillis(cfg, false, acquired, true)
			require.GreaterOrEqual(t, d, low)
			require.Less(t, d, high)
		}
	}

	between(5000, 15000, false)
	between(1000, 3000, true) // the shorter one wins
	cfg.WithShardSyncIntervalMillis(4000)
	between(2000, 6000, false) // never later than the shard sync
	cfg.ParentShardPollIntervalMillis = 0
	between(2000, 6000, false) // unset in a hand-built config
}

// The row of a shard that left the stream is what makes its children start at
// TRIM_HORIZON, so it is kept until they all have a stored checkpoint.
func TestSyncShard_KeepsTheRowOfATrimmedParentUntilItsChildrenHaveStarted(t *testing.T) {
	stream := &fakeStream{}
	stream.add("p")
	stream.add("q")
	stream.add("gone")
	stream.add("a", "p")
	stream.add("m", "p", "q")
	w, cp := newLineageWorker(config.LATEST, rows{
		"p": expired(chk.ShardEnd), "q": expired(chk.ShardEnd), "gone": expired(chk.ShardEnd),
	})
	w.streamName, w.kc = "stream", stream.client()
	require.NoError(t, w.syncShard(t.Context()))
	for _, id := range []string{"p", "q", "gone"} {
		stream.trim(id)
	}

	require.NoError(t, w.syncShard(t.Context()))
	assert.Equal(t, []string{"gone"}, cp.removed, "no children")
	assert.NotContains(t, w.shardStatus, "p", "it is no longer consumed, only its row stays")

	require.Equal(t, []string{"a", "m"}, idsOf(w.acquireLeases(t.Context(), t.Context())))
	assert.Equal(t, trimHorizon, startOf(t, w, "a"))
	assert.Equal(t, trimHorizon, startOf(t, w, "m"))
	require.NoError(t, w.syncShard(t.Context()))
	assert.Equal(t, []string{"gone"}, cp.removed, "leased, but not checkpointed yet")

	// a's checkpoint is only in memory: storing it failed.
	w.shardStatus["a"].SetCheckpoint("1")
	w.shardStatus["m"].SetCheckpoint("1")
	cp.store["m"].checkpoint = "1"
	require.NoError(t, w.syncShard(t.Context()))
	assert.Equal(t, []string{"gone", "q"}, cp.removed, "m has started, a hasn't")

	cp.store["a"].checkpoint = "1"
	cp.removeErr = errStoreTimeout
	require.NoError(t, w.syncShard(t.Context()))
	assert.Contains(t, cp.store, "p")
	cp.removeErr = nil
	require.NoError(t, w.syncShard(t.Context()))
	assert.Equal(t, []string{"gone", "q", "p"}, cp.removed, "a failed removal is tried again")
	assert.Empty(t, w.delistedShards)

	require.NoError(t, w.syncShard(t.Context()))
	assert.Len(t, cp.removed, 3, "and not again once it succeeded")
}

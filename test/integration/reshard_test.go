package integration

import (
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/ODudek/go-kcl/clientlibrary/config"
	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
)

// gates blocks the processors of single shards inside ProcessRecords.
type gates struct {
	mu      sync.Mutex
	closed  map[string]chan struct{}
	blocked map[string]bool
}

func newGates() *gates {
	return &gates{closed: map[string]chan struct{}{}, blocked: map[string]bool{}}
}

func (g *gates) close(shards ...string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, s := range shards {
		g.closed[s] = make(chan struct{})
	}
}

func (g *gates) open(shards ...string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, s := range shards {
		if ch := g.closed[s]; ch != nil {
			close(ch)
			delete(g.closed, s)
		}
	}
}

func (g *gates) wait(shard string, _ []record) {
	g.mu.Lock()
	ch := g.closed[shard]
	if ch != nil {
		g.blocked[shard] = true
	}
	g.mu.Unlock()
	if ch != nil {
		<-ch
	}
}

func (g *gates) allBlocked(shards []string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return !slices.ContainsFunc(shards, func(s string) bool { return !g.blocked[s] })
}

// A stream is split or merged while a worker is in the middle of a batch of
// the parent shard(s), and records are written to the children before the
// worker knows that they exist. Whatever position the application started
// from, it gets every record, in order per partition key, and starts a child
// only once all its parents are finished.
func TestReshardWhileConsuming(t *testing.T) {
	t.Parallel()
	for _, reshard := range []struct {
		name    string
		parents int
		do      func(e *env, parents []string) (children []string)
	}{
		{"split", 1, func(e *env, parents []string) []string { return e.split(parents[0]) }},
		{"merge", 2, func(e *env, parents []string) []string { return e.merge(parents[0], parents[1]) }},
	} {
		for _, position := range []struct {
			name string
			config.InitialPositionInStream
		}{
			{"TRIM_HORIZON", config.TRIM_HORIZON},
			{"LATEST", config.LATEST},
		} {
			t.Run(fmt.Sprintf("%s/%s", reshard.name, position.name), func(t *testing.T) {
				t.Parallel()
				forEach(t, all, func(t *testing.T, s setup) {
					e := newEnv(t, s, reshard.parents)
					parents := e.openShards()
					g := newGates()
					w := e.startWorker(workerOptions{
						id:        "worker",
						position:  position.InitialPositionInStream,
						processor: processorOptions{onRecords: g.wait},
					})
					t.Cleanup(func() { g.open(parents...) })

					// The parents have a checkpoint, and then a batch in progress
					// and more records after it.
					e.awaitEvent(initialized, parents)
					e.awaitDelivery("", e.put(1))
					e.awaitCheckpoint()
					g.close(parents...)
					e.put(3)
					e.await("the parents to be in the middle of a batch", func() bool { return g.allBlocked(parents) })

					// The worker cannot see the new shards until they hold records.
					w.wire.hold("ListShards")
					children := reshard.do(e, parents)
					e.put(2)
					w.wire.release("ListShards")

					// Finish the parents one after the other, with time for the
					// worker to start a child too early before each.
					for _, parent := range parents {
						e.awaitShardSyncs(w, 3)
						g.open(parent)
						e.awaitTerminated(parent)
					}
					e.awaitEvent(initialized, children)
					e.put(1)
					e.awaitDelivery("", e.sent)
					w.shutdown()

					e.checkDelivery()
					e.checkNoRedelivery()
					e.checkLineage()
					e.checkShutdownReasons("worker", kcl.REQUESTED)
				})
			})
		}
	}
}

// Until a processor checkpoints, the lease of its shard has no checkpoint. A
// child must wait for such a parent too, not take it for one that is gone.
func TestChildWaitsForParentWithoutCheckpoint(t *testing.T) {
	t.Parallel()
	forEach(t, polling, func(t *testing.T, s setup) {
		e := newEnv(t, s, 1)
		parent := e.openShards()
		e.put(2)
		g := newGates()
		g.close(parent...)
		w := e.startWorker(workerOptions{id: "worker", processor: processorOptions{onRecords: g.wait}})
		t.Cleanup(func() { g.open(parent...) })
		e.await("the first batch of the parent", func() bool { return g.allBlocked(parent) })

		e.split(parent[0])
		e.put(2)
		e.awaitShardSyncs(w, 3)
		g.open(parent...)
		e.awaitDelivery("", e.sent)

		e.checkDelivery()
		e.checkNoRedelivery()
		e.checkLineage()
	})
}

// makeGenerations writes records to a stream of one shard and reshards it,
// three times over, and returns the shards still open. The lineage, with
// records on every shard:
//
//	0 ─┬─ 1 ─┬─ 3      (open)
//	   │     └─ 4 ─┐
//	   └─ 2 ───────┴─ 5 (open)
func makeGenerations(e *env) []string {
	e.t.Helper()
	e.put(3)
	first := e.split(e.openShards()[0])
	e.put(3)
	second := e.split(first[0])
	e.put(3)
	e.merge(second[1], first[1])
	e.put(3)
	return e.openShards()
}

// An application that starts from TRIM_HORIZON on a stream that was resharded
// before reads all of its generations, in order. A worker that may hold only
// one lease has to pick the shards in the right order to get anywhere.
func TestTrimHorizonOnReshardedStream(t *testing.T) {
	t.Parallel()
	for _, limit := range []struct {
		name      string
		maxLeases int
		setups    []setup
	}{
		{"no lease limit", config.DefaultMaxLeasesForWorker, all},
		{"one lease at a time", 1, polling}, // leases are taken the same way with fan-out
	} {
		t.Run(limit.name, func(t *testing.T) {
			t.Parallel()
			forEach(t, limit.setups, func(t *testing.T, s setup) {
				e := newEnv(t, s, 1)
				open := makeGenerations(e)
				if limit.maxLeases == 1 {
					// An open shard never ends, so a worker with one lease only
					// ever reads one of them: close them all but one.
					e.merge(open[0], open[1])
					e.put(1)
				}

				w := e.startWorker(workerOptions{
					id:     "worker",
					config: func(cfg *config.KinesisClientLibConfiguration) { cfg.WithMaxLeasesForWorker(limit.maxLeases) },
				})
				e.awaitDelivery("", e.sent)
				w.shutdown()

				e.checkDelivery()
				e.checkNoRedelivery()
				e.checkLineage()
				e.checkShutdownReasons("worker", kcl.REQUESTED)
			})
		})
	}
}

// An application that starts from LATEST on a stream that was resharded
// before gets what is written from then on, and none of the old records.
func TestLatestOnReshardedStream(t *testing.T) {
	t.Parallel()
	forEach(t, all, func(t *testing.T, s setup) {
		e := newEnv(t, s, 1)
		open := makeGenerations(e)
		old := e.sent
		e.sent = nil

		w := e.startWorker(workerOptions{id: "worker", position: config.LATEST})
		e.awaitEvent(initialized, open)
		e.awaitDelivery("", e.put(3))
		w.shutdown()

		isOld := map[string]bool{}
		for _, r := range old {
			isOld[r.data] = true
		}
		var replayed []string
		for _, r := range e.rec.delivered("") {
			if isOld[r.data] {
				replayed = append(replayed, r.data+"@"+r.shard)
			}
		}
		if len(replayed) > 0 {
			t.Fatalf("records from before the application started were delivered: %v", replayed)
		}
		e.checkDelivery()
		e.checkNoRedelivery()
	})
}

// An application that started at LATEST on a resharded stream is restarted
// with TRIM_HORIZON. It goes on from its checkpoints: what was written before
// it first started stays history.
func TestLaterTrimHorizonLeavesHistoryAlone(t *testing.T) {
	t.Parallel()
	forEach(t, all, func(t *testing.T, s setup) {
		e := newEnv(t, s, 1)
		open := makeGenerations(e)
		e.sent = nil // history, not to be delivered
		first := e.startWorker(workerOptions{id: "first", position: config.LATEST})
		e.awaitEvent(initialized, open)
		e.awaitDelivery("first", e.put(2))
		e.awaitCheckpoint()
		first.shutdown()

		e.startWorker(workerOptions{id: "second", position: config.TRIM_HORIZON})
		e.awaitDelivery("second", e.put(2))
		e.checkDelivery()
		e.checkNoRedelivery()
	})
}

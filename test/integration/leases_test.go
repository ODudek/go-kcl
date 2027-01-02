package integration

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ODudek/go-kcl/clientlibrary/config"
	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
)

// A worker is cut off from AWS and Redis: it can neither renew nor release
// its leases, nor tell anyone. Once they expire another worker takes its
// shards and goes on from the last checkpoints, so nothing is lost.
func TestFailover(t *testing.T) {
	t.Parallel()
	forEach(t, all, func(t *testing.T, s setup) {
		e := newEnv(t, s, 2)
		var behind atomic.Bool // the first worker does not checkpoint any more
		first := e.startWorker(workerOptions{
			id: "first", config: shortLease, processor: processorOptions{skipCheckpoint: behind.Load},
		})
		done := e.put(3)
		e.awaitDelivery("first", done)
		e.awaitCheckpoint()

		// The second worker stands by: the first one holds every lease.
		e.startWorker(workerOptions{id: "second", config: func(cfg *config.KinesisClientLibConfiguration) {
			shortLease(cfg)
			cfg.WithShardSyncIntervalMillis(200)
		}})

		behind.Store(true)
		inProgress := e.put(3)
		e.awaitDelivery("first", inProgress)
		first.wire.cutOff()
		unread := e.put(3)

		e.awaitDelivery("second", inProgress)
		e.awaitDelivery("second", unread)
		e.checkDelivery()
		redelivered := map[string]bool{}
		for _, r := range e.rec.delivered("second") {
			redelivered[r.data] = true
		}
		for _, r := range done {
			if redelivered[r.data] {
				t.Errorf("record %s was checkpointed by the first worker and delivered to the second", r.data)
			}
		}
	})
}

// A second worker joins one that holds every shard, or as many as it may, and
// the shards end up shared evenly, while records keep coming. None is lost.
func TestLeaseStealing(t *testing.T) {
	t.Parallel()
	const shards = 4
	for _, limit := range []struct {
		name      string
		maxLeases int
		alone     int // the shards the first worker holds before the second joins
	}{
		{"no lease limit", config.DefaultMaxLeasesForWorker, shards},
		{"three leases at most", 3, 3},
	} {
		t.Run(limit.name, func(t *testing.T) {
			t.Parallel()
			forEach(t, polling, func(t *testing.T, s setup) {
				e := newEnv(t, s, shards)
				stealing := func(cfg *config.KinesisClientLibConfiguration) {
					cfg.WithLeaseStealing(true).
						WithMaxLeasesForWorker(limit.maxLeases).
						WithLeaseStealingIntervalMillis(400).
						WithLeaseSyncingIntervalMillis(200).
						WithLeaseRefreshWaitTime(400)
				}
				held := func() map[string]int {
					n := map[string]int{}
					for _, owner := range e.leaseOwners() {
						n[owner]++
					}
					return n
				}
				first := e.startWorker(workerOptions{id: "first", config: stealing})
				e.put(2)
				e.await(fmt.Sprintf("the first worker to hold %d shards", limit.alone), func() bool {
					return held()["first"] == limit.alone
				})
				e.awaitShardSyncs(first, 3)
				if n := held()["first"]; n != limit.alone {
					t.Fatalf("the first worker holds %d shards, want %d", n, limit.alone)
				}

				second := e.startWorker(workerOptions{id: "second", config: stealing})
				var evenSince time.Time
				e.await("each worker to hold two shards, for a second", func() bool {
					e.put(1)
					if n := held(); n["first"] != 2 || n["second"] != 2 {
						evenSince = time.Time{}
						return false
					}
					if evenSince.IsZero() {
						evenSince = time.Now()
					}
					return time.Since(evenSince) > time.Second
				})
				e.awaitDelivery("", e.sent)
				first.shutdown()
				second.shutdown()

				e.checkDelivery()
				e.checkNoRedelivery()
				if len(e.rec.delivered("second")) == 0 {
					t.Error("the second worker got no records")
				}
				if e.rec.find(func(ev event) bool { return ev.worker == "first" && ev.reason == kcl.ZOMBIE }) < 0 {
					t.Error("the first worker handed no shard over")
				}
			})
		})
	}
}

// A record processor takes longer than the lease lasts. The worker keeps
// renewing it meanwhile, so another worker that is waiting for a shard does
// not take it over and process the same records.
func TestSlowProcessorKeepsItsShard(t *testing.T) {
	t.Parallel()
	forEach(t, all, func(t *testing.T, s setup) {
		e := newEnv(t, s, 1)
		shard := e.openShards()
		g := newGates()
		slow := e.startWorker(workerOptions{id: "slow", config: shortLease, processor: processorOptions{onRecords: g.wait}})
		t.Cleanup(func() { g.open(shard...) })
		e.awaitDelivery("slow", e.put(1))
		e.awaitCheckpoint()
		waiting := e.startWorker(workerOptions{id: "waiting", config: shortLease})

		g.close(shard...)
		e.put(1)
		e.await("the processor to be busy", func() bool { return g.allBlocked(shard) })
		// Watch the lease rather than what the waiting worker is given: with
		// fan-out Kinesis would refuse it a subscription for a few seconds.
		for busy := time.Now(); time.Since(busy) < 4*time.Second; time.Sleep(20 * time.Millisecond) {
			if owner := e.leaseOwners()[shard[0]]; owner != "slow" {
				t.Fatalf("after %s in ProcessRecords the lease, which lasts 2.5s, belongs to %q",
					time.Since(busy).Round(100*time.Millisecond), owner)
			}
		}
		g.open(shard...)
		e.awaitDelivery("slow", e.put(1))
		waiting.shutdown()
		slow.shutdown()

		e.checkDelivery()
		e.checkNoRedelivery()
		if got := e.rec.delivered("waiting"); len(got) > 0 {
			t.Errorf("the waiting worker took the shard over and got %d records", len(got))
		}
		e.checkShutdownReasons("slow", kcl.REQUESTED)
	})
}

// Kinesis ends every fan-out subscription after 5 minutes. The worker
// subscribes again and goes on after the last record it got.
func TestFanOutSubscriptionEnds(t *testing.T) {
	t.Parallel()
	forEach(t, fanOut, func(t *testing.T, s setup) {
		e := newEnv(t, s, 2)
		w := e.startWorker(workerOptions{id: "worker"})
		e.awaitDelivery("", e.put(2))
		e.awaitCheckpoint()

		// Kinesis refuses a new subscription within 5 seconds of the last one.
		time.Sleep(5 * time.Second)
		subscriptions := w.wire.count("SubscribeToShard")
		w.wire.endStreams()
		e.put(2)
		e.awaitDelivery("", e.sent)
		w.shutdown()

		if got := w.wire.count("SubscribeToShard") - subscriptions; got != 2 {
			t.Errorf("%d new subscriptions, want one per shard", got)
		}
		e.checkDelivery()
		e.checkNoRedelivery()
		e.checkShutdownReasons("worker", kcl.REQUESTED)
	})
}

// Every worker was down for longer than a claim lasts, so the workers that
// start together find only leases that expired long ago. They must not take
// shards from each other that one of them has just leased.
func TestStartTogetherAfterALongDowntime(t *testing.T) {
	t.Parallel()
	forEach(t, polling, func(t *testing.T, s setup) {
		const claimTimeout = 100 * time.Millisecond
		stealing := func(cfg *config.KinesisClientLibConfiguration) {
			cfg.WithLeaseStealing(true)
			cfg.LeaseStealingClaimTimeoutMillis = int(claimTimeout.Milliseconds())
		}
		e := newEnv(t, s, 16)
		before := e.startWorker(workerOptions{id: "before", config: func(cfg *config.KinesisClientLibConfiguration) {
			stealing(cfg)
			cfg.WithFailoverTimeMillis(1000).WithLeaseRefreshPeriodMillis(500).WithLeaseRefreshWaitTime(300)
		}})
		e.awaitEvent(initialized, e.openShards())
		before.wire.cutOff() // its leases stay, and expire
		before.shutdown()
		time.Sleep(time.Second + 2*claimTimeout)

		// Let them go for the leases at the same moment.
		var workers []*kclWorker
		for _, id := range []string{"a", "b", "c"} {
			w := e.newWorker(workerOptions{id: id, config: stealing})
			w.wire.hold("ListShards")
			if err := w.Start(t.Context()); err != nil {
				t.Fatalf("start worker %s: %v", id, err)
			}
			workers = append(workers, w)
		}
		for _, w := range workers {
			e.await("worker "+w.id+" to list the shards", func() bool { return w.wire.waiting("ListShards") > 0 })
		}
		for _, w := range workers {
			w.wire.release("ListShards")
		}
		started := time.Now()
		e.await("the shards to be leased", func() bool {
			for _, owner := range e.leaseOwners() {
				if owner == "" || owner == "before" {
					return false
				}
			}
			return true
		})
		time.Sleep(time.Until(started.Add(1500 * time.Millisecond)))

		readers := map[string]map[string]bool{}
		for _, ev := range e.rec.timeline() {
			if ev.worker == "before" {
				continue
			}
			if readers[ev.shard] == nil {
				readers[ev.shard] = map[string]bool{}
			}
			switch ev.kind {
			case initialized:
				readers[ev.shard][ev.worker] = true
			case shutDown:
				delete(readers[ev.shard], ev.worker)
			}
			if len(readers[ev.shard]) > 1 {
				t.Errorf("%s is read by %d workers at once", ev.shard, len(readers[ev.shard]))
			}
		}
	})
}

package integration

import (
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/ODudek/go-kcl/clientlibrary/config"
	"github.com/ODudek/go-kcl/clientlibrary/metrics"
)

// shardMetrics is what a monitoring service was told about one shard.
type shardMetrics struct {
	records, gained, lost int
	bytes                 int64
}

// monitor is a monitoring service that keeps what it is told.
type monitor struct {
	metrics.NoopMonitoringService

	mu     sync.Mutex
	calls  []string // Init, with its arguments, Start and Shutdown
	shards map[string]shardMetrics
}

func (m *monitor) call(s string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, s)
}

func (m *monitor) update(shard string, f func(*shardMetrics)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.shards[shard]
	f(&s)
	m.shards[shard] = s
}

func (m *monitor) Init(app, stream, worker string) error {
	m.call("Init " + app + " " + stream + " " + worker)
	return nil
}
func (m *monitor) Start() error { m.call("Start"); return nil }
func (m *monitor) Shutdown()    { m.call("Shutdown") }

func (m *monitor) IncrRecordsProcessed(shard string, n int) {
	m.update(shard, func(s *shardMetrics) { s.records += n })
}
func (m *monitor) IncrBytesProcessed(shard string, n int64) {
	m.update(shard, func(s *shardMetrics) { s.bytes += n })
}
func (m *monitor) LeaseGained(shard string) { m.update(shard, func(s *shardMetrics) { s.gained++ }) }
func (m *monitor) LeaseLost(shard string)   { m.update(shard, func(s *shardMetrics) { s.lost++ }) }

// The monitoring service is started before the first metric and shut down
// after the last, and counts every record, and every lease taken and given up.
func TestMetrics(t *testing.T) {
	t.Parallel()
	forEach(t, all, func(t *testing.T, s setup) {
		e := newEnv(t, s, 2)
		m := &monitor{shards: map[string]shardMetrics{}}
		w := e.startWorker(workerOptions{id: "worker", config: func(cfg *config.KinesisClientLibConfiguration) {
			cfg.WithMonitoringService(m)
		}})
		e.awaitDelivery("", e.put(3))
		w.shutdown()

		want := map[string]shardMetrics{}
		for _, r := range e.sent {
			sm := want[r.shard]
			sm.records++
			sm.bytes += int64(len(r.data))
			sm.gained, sm.lost = 1, 1
			want[r.shard] = sm
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if !maps.Equal(m.shards, want) {
			t.Errorf("metrics per shard: %+v, want %+v", m.shards, want)
		}
		if calls := []string{"Init " + appName + " " + streamName + " worker", "Start", "Shutdown"}; !slices.Equal(m.calls, calls) {
			t.Errorf("calls: %q, want %q", m.calls, calls)
		}
	})
}

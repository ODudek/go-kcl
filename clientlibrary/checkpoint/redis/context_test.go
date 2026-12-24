package redis

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	par "github.com/ODudek/go-kcl/clientlibrary/partition"
)

// The cancellation of a context is returned as such by every method, and nothing
// is written.
func TestCheckpointer_HonoursACancelledContext(t *testing.T) {
	cp, mr := newMiniredisCheckpointer(t)
	shard := newShard("s1")
	require.NoError(t, cp.GetLease(t.Context(), shard, "worker-1"))
	shard.SetCheckpoint("5")
	before := mr.Dump()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	for method, call := range map[string]func() error{
		"Init":               func() error { return cp.Init(ctx) },
		"GetLease":           func() error { return cp.GetLease(ctx, shard, "worker-1") },
		"CheckpointSequence": func() error { return cp.CheckpointSequence(ctx, shard) },
		"FetchCheckpoint":    func() error { return cp.FetchCheckpoint(ctx, shard) },
		"RemoveLeaseInfo":    func() error { return cp.RemoveLeaseInfo(ctx, "s1") },
		"RemoveLeaseOwner":   func() error { return cp.RemoveLeaseOwner(ctx, "s1") },
		"GetLeaseOwner":      func() error { _, err := cp.GetLeaseOwner(ctx, "s1"); return err },
		"ListActiveWorkers": func() error {
			_, err := cp.ListActiveWorkers(ctx, map[string]*par.ShardStatus{"s1": shard})
			return err
		},
		"ClaimShard": func() error { return cp.ClaimShard(ctx, shard, "worker-2") },
	} {
		assert.ErrorIs(t, call(), context.Canceled, method)
	}
	assert.Equal(t, before, mr.Dump())
}

// A client that Init creates gives up on a server that doesn't answer at the
// deadline of the context, not after go-redis's read timeouts and retries.
func TestInit_HonoursTheDeadline(t *testing.T) {
	for name, scheme := range map[string]string{"address": "", "URL": "redis://"} {
		t.Run(name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer listener.Close() //nolint:errcheck // a test listener
			go func() {
				for {
					conn, err := listener.Accept()
					if err != nil {
						return
					}
					go func() { _, _ = io.Copy(io.Discard, conn) }() // never answers
				}
			}()
			cp := NewRedisCheckpoint(newTestConfig(), RedisConfig{Address: scheme + listener.Addr().String()})
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()

			start := time.Now()
			require.Error(t, cp.Init(ctx))
			assert.Less(t, time.Since(start), 2*time.Second)
			assert.NoError(t, cp.client.Close())
		})
	}
}

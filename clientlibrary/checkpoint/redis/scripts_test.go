package redis

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	"github.com/ODudek/go-kcl/clientlibrary/config"
)

// These tests run the Lua scripts against miniredis; the other tests in this
// package mock the scripter, so the scripts themselves never run there.
func newMiniredisCheckpointer(t *testing.T) (*RedisCheckpoint, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	return checkpointerFor(t, mr, "worker-1"), mr
}

// checkpointerFor returns a checkpointer for worker on the given server, e.g.
// another worker sharing the same lease table.
func checkpointerFor(t *testing.T, mr *miniredis.Miniredis, worker string) *RedisCheckpoint {
	t.Helper()
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	cfg := config.NewKinesisClientLibConfig("testApp", "testStream", "us-east-1", worker).WithLeaseStealing(true)
	return NewRedisCheckpoint(cfg, RedisConfig{Address: mr.Addr()}).WithRedisClient(client, client)
}

func storeShard(t *testing.T, cp *RedisCheckpoint, id string, fields ...string) {
	t.Helper()
	values := []interface{}{"ShardID", id}
	for _, f := range fields {
		values = append(values, f)
	}
	require.NoError(t, cp.client.HSet(context.Background(), cp.shardKey(id), values...).Err())
}

func stored(t *testing.T, cp *RedisCheckpoint, id string) map[string]string {
	t.Helper()
	data, err := cp.client.HGetAll(context.Background(), cp.shardKey(id)).Result()
	require.NoError(t, err)
	return data
}

// #26: the claimer's view of a shard is read early in acquireLeases. If the
// previous owner checkpoints (in Shutdown(ZOMBIE)) and releases before the
// claimer's GetLease, that GetLease must not write the older checkpoint back.
func TestGetLeaseScript_AcquisitionKeepsTheStoredCheckpoint(t *testing.T) {
	cp, _ := newMiniredisCheckpointer(t)
	leaseTimeout := time.Now().Add(5 * time.Second).UTC()
	// Released by worker-1 after its last checkpoint c2; claimed by worker-2.
	storeShard(t, cp, "s1", "Checkpoint", "c2", "ClaimRequest", "worker-2", "LeaseTimeout", leaseTimeout.Format(time.RFC3339Nano))

	shard := newShard("s1")
	shard.SetCheckpoint("c1") // read before worker-1's last checkpoint
	shard.SetClaimRequest("worker-2")
	shard.SetLeaseTimeout(leaseTimeout)

	require.NoError(t, cp.GetLease(t.Context(), shard, "worker-2"))
	row := stored(t, cp, "s1")
	assert.Equal(t, "worker-2", row["AssignedTo"])
	assert.Equal(t, "c2", row["Checkpoint"], "the previous owner's last checkpoint is kept")
	assert.Empty(t, row["ClaimRequest"], "the claim is completed")
}

// After a long downtime every lease is older than the claim timeout. A worker
// that read this one before another worker took it must not take it over.
func TestGetLeaseScript_LeavesALiveLeaseAloneWhateverTheCallersView(t *testing.T) {
	cp, _ := newMiniredisCheckpointer(t)
	storeShard(t, cp, "s1", "AssignedTo", "worker-1", "LeaseTimeout", time.Now().Add(5*time.Second).UTC().Format(time.RFC3339Nano))
	shard := newShard("s1")
	shard.SetLeaseTimeout(time.Now().Add(-3 * time.Minute).UTC())

	assert.ErrorAs(t, cp.GetLease(t.Context(), shard, "worker-2"), &chk.ErrLeaseNotAcquired{})
	assert.Equal(t, "worker-1", stored(t, cp, "s1")["AssignedTo"])
}

func TestGetLeaseScript_AcquisitionWritesTheCheckpointWhenNoneIsStored(t *testing.T) {
	cp, _ := newMiniredisCheckpointer(t)
	storeShard(t, cp, "s1")

	shard := newShard("s1")
	shard.SetCheckpoint("c1")
	require.NoError(t, cp.GetLease(t.Context(), shard, "worker-1"))
	assert.Equal(t, "c1", stored(t, cp, "s1")["Checkpoint"])
}

// A renewal leaves the stored checkpoint alone: the record processor writes
// it, possibly after the caller read its in-memory one.
func TestGetLeaseScript_RenewalLeavesTheCheckpointAlone(t *testing.T) {
	cp, _ := newMiniredisCheckpointer(t)
	storeShard(t, cp, "s1", "AssignedTo", "worker-1", "Checkpoint", "c1",
		"LeaseTimeout", time.Now().Add(5*time.Second).UTC().Format(time.RFC3339Nano))

	shard := newShard("s1")
	shard.SetCheckpoint("c0") // read before the processor's last checkpoint
	require.NoError(t, cp.GetLease(t.Context(), shard, "worker-1"))
	assert.Equal(t, "c1", stored(t, cp, "s1")["Checkpoint"])
}

// #26: a checkpoint the owner makes in Shutdown(ZOMBIE) is stored and keeps the
// pending claim, and a renewal is refused while the claim is pending.
func TestCheckpointSequence_KeepsAPendingClaim(t *testing.T) {
	cp, _ := newMiniredisCheckpointer(t)
	leaseTimeout := time.Now().Add(5 * time.Second).UTC()
	storeShard(t, cp, "s1", "AssignedTo", "worker-1", "Checkpoint", "c1", "ClaimRequest", "worker-2",
		"LeaseTimeout", leaseTimeout.Format(time.RFC3339Nano))

	shard := newShard("s1")
	shard.SetLeaseOwner("worker-1")
	shard.SetLeaseTimeout(leaseTimeout)
	shard.SetClaimRequest("worker-2")
	require.ErrorIs(t, cp.GetLease(t.Context(), shard, "worker-1"), chk.ErrClaimedByAnotherWorker)

	shard.SetCheckpoint("c2")
	require.NoError(t, cp.CheckpointSequence(t.Context(), shard))
	row := stored(t, cp, "s1")
	assert.Equal(t, "c2", row["Checkpoint"])
	assert.Equal(t, "worker-2", row["ClaimRequest"], "the claim survives the checkpoint")
}

// CheckpointSequence only writes while this worker holds the lease, so a late
// checkpoint (e.g. from Shutdown(ZOMBIE) after the lease has moved) can't
// overwrite the new owner's checkpoint or put this worker back as the owner.
func TestCheckpointSequence_RefusesALeaseHeldByAnotherWorker(t *testing.T) {
	cp, _ := newMiniredisCheckpointer(t)
	storeShard(t, cp, "s1", "AssignedTo", "worker-2", "Checkpoint", "c5")

	shard := newShard("s1")
	shard.SetLeaseOwner("worker-1")
	shard.SetCheckpoint("c2")
	err := cp.CheckpointSequence(t.Context(), shard)
	require.ErrorAs(t, err, &chk.ErrLeaseNotAcquired{})

	row := stored(t, cp, "s1")
	assert.Equal(t, "worker-2", row["AssignedTo"])
	assert.Equal(t, "c5", row["Checkpoint"])
}

func TestCheckpointSequence_RefusesAReleasedLease(t *testing.T) {
	cp, _ := newMiniredisCheckpointer(t)
	storeShard(t, cp, "s1", "Checkpoint", "c1")

	shard := newShard("s1")
	shard.SetCheckpoint("c2")
	require.ErrorAs(t, cp.CheckpointSequence(t.Context(), shard), &chk.ErrLeaseNotAcquired{})
	assert.Equal(t, "c1", stored(t, cp, "s1")["Checkpoint"])
}

// Only the checkpoint (and parent shard ID) is written: the lease owner and
// timeout stay as the last renewal wrote them, and the shard is registered.
func TestCheckpointSequence_WritesOnlyTheCheckpoint(t *testing.T) {
	cp, _ := newMiniredisCheckpointer(t)
	leaseTimeout := time.Now().Add(5 * time.Second).UTC().Format(time.RFC3339Nano)
	storeShard(t, cp, "s1", "AssignedTo", "worker-1", "LeaseTimeout", leaseTimeout)

	shard := newShard("s1")
	shard.SetCheckpoint("c1")
	shard.ParentShardId = "s0"
	shard.SetLeaseTimeout(time.Now().Add(time.Hour)) // stale in-memory value
	require.NoError(t, cp.CheckpointSequence(t.Context(), shard))

	row := stored(t, cp, "s1")
	assert.Equal(t, "c1", row["Checkpoint"])
	assert.Equal(t, "s0", row["ParentShardId"])
	assert.Equal(t, "worker-1", row["AssignedTo"])
	assert.Equal(t, leaseTimeout, row["LeaseTimeout"])
	isMember, err := cp.client.(*goredis.Client).SIsMember(context.Background(), cp.registryKey(), "s1").Result()
	require.NoError(t, err)
	assert.True(t, isMember)
}

// runGetLease runs the GetLease script with a given "now", so the lease-expiry
// comparison can be tested at exact timestamps.
func runGetLease(t *testing.T, cp *RedisCheckpoint, shardID, worker string, now time.Time) string {
	t.Helper()
	keys := []string{cp.shardKey(shardID), cp.registryKey()}
	args := []interface{}{worker, now.Add(time.Minute).Format(time.RFC3339Nano), shardID,
		now.Format(time.RFC3339Nano), "0", "0", "", ""}
	res, err := cp.getLeaseScript.Run(context.Background(), cp.scripter, keys, args...).Result()
	require.NoError(t, err)
	return res.(string)
}

// RFC3339Nano drops trailing zeros, so "...:00.1Z" sorts before "...:00Z" as
// a string although it is later. The lease-expiry check must compare times.
func TestGetLeaseScript_ComparesLeaseTimeoutsChronologically(t *testing.T) {
	second := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		leaseTimeout, now time.Time
		acquired          bool
	}{
		"expired on the second, now 100ms later":   {second, second.Add(100 * time.Millisecond), true},
		"expires 100ms after now on the second":    {second.Add(100 * time.Millisecond), second, false},
		"expired, both with fractions":             {second.Add(120 * time.Millisecond), second.Add(500 * time.Millisecond), true},
		"held, both with fractions":                {second.Add(500 * time.Millisecond), second.Add(120 * time.Millisecond), false},
		"expired a second ago, both on the second": {second, second.Add(time.Second), true},
		"held until exactly now":                   {second, second, true},
	} {
		t.Run(name, func(t *testing.T) {
			cp, _ := newMiniredisCheckpointer(t)
			storeShard(t, cp, "s1", "AssignedTo", "worker-2", "LeaseTimeout", tc.leaseTimeout.Format(time.RFC3339Nano))

			res := runGetLease(t, cp, "s1", "worker-1", tc.now)
			if tc.acquired {
				assert.Equal(t, "OK", res)
				assert.Equal(t, "worker-1", stored(t, cp, "s1")["AssignedTo"])
			} else {
				assert.Contains(t, res, "LEASE_NOT_ACQUIRED")
				assert.Equal(t, "worker-2", stored(t, cp, "s1")["AssignedTo"])
			}
		})
	}
}

func TestClaimShardScript(t *testing.T) {
	leaseTimeout := time.Now().Add(5 * time.Second).UTC().Format(time.RFC3339Nano)
	held := []string{"AssignedTo", "worker-1", "LeaseTimeout", leaseTimeout, "Checkpoint", "c1"}

	t.Run("claims a shard that is unchanged since it was read", func(t *testing.T) {
		owner, mr := newMiniredisCheckpointer(t)
		storeShard(t, owner, "s1", held...)
		cp := checkpointerFor(t, mr, "worker-2")
		shard := newShard("s1")

		require.NoError(t, cp.ClaimShard(t.Context(), shard, "worker-2"))
		assert.Equal(t, "worker-2", stored(t, cp, "s1")["ClaimRequest"])
		assert.Equal(t, "worker-2", shard.GetClaimRequest())
	})
	// The claimer must be another worker: a worker's own lease looks
	// unowned to it (FetchCheckpoint), so its claim fails on "owner mismatch"
	// before the check under test.
	t.Run("refuses a shard that already has a claim", func(t *testing.T) {
		owner, mr := newMiniredisCheckpointer(t)
		storeShard(t, owner, "s1", append(held, "ClaimRequest", "worker-3")...)
		cp := checkpointerFor(t, mr, "worker-2")

		err := cp.ClaimShard(t.Context(), newShard("s1"), "worker-2")
		require.ErrorAs(t, err, &chk.ErrLeaseNotAcquired{})
		require.ErrorContains(t, err, "claim already exists")
		assert.Equal(t, "worker-3", stored(t, cp, "s1")["ClaimRequest"])
	})
	t.Run("refuses a shard at SHARD_END", func(t *testing.T) {
		owner, mr := newMiniredisCheckpointer(t)
		storeShard(t, owner, "s1", "AssignedTo", "worker-1", "LeaseTimeout", leaseTimeout, "Checkpoint", chk.ShardEnd)
		cp := checkpointerFor(t, mr, "worker-2")

		err := cp.ClaimShard(t.Context(), newShard("s1"), "worker-2")
		require.ErrorAs(t, err, &chk.ErrLeaseNotAcquired{})
		require.ErrorContains(t, err, "SHARD_END")
		assert.Empty(t, stored(t, cp, "s1")["ClaimRequest"])
	})
	t.Run("claims a shard without a checkpoint", func(t *testing.T) {
		owner, mr := newMiniredisCheckpointer(t)
		storeShard(t, owner, "s1", "AssignedTo", "worker-1", "LeaseTimeout", leaseTimeout)
		cp := checkpointerFor(t, mr, "worker-2")

		require.NoError(t, cp.ClaimShard(t.Context(), newShard("s1"), "worker-2"))
		row := stored(t, cp, "s1")
		assert.Equal(t, "worker-2", row["ClaimRequest"])
		assert.NotContains(t, row, "Checkpoint", "no empty checkpoint is stored")
	})
}

// The script itself compares the expected values ClaimShard read: a shard that
// changed after the read (checkpoint, renewal, new owner) isn't claimed.
func TestClaimShardScript_RefusesAShardThatChangedSinceItWasRead(t *testing.T) {
	leaseTimeout := time.Now().Add(5 * time.Second).UTC().Format(time.RFC3339Nano)
	stored0 := []string{"AssignedTo", "worker-1", "LeaseTimeout", leaseTimeout, "Checkpoint", "c1"}
	// args: shardID, claimID, expected lease timeout, owner, checkpoint, parent.
	for name, tc := range map[string]struct {
		stored []string
		args   []interface{}
		reason string
	}{
		"checkpoint changed": {stored0, []interface{}{"s1", "worker-2", leaseTimeout, "worker-1", "c0", ""}, "checkpoint mismatch"},
		// The claimer read the shard before its first checkpoint.
		"checkpoint written": {stored0, []interface{}{"s1", "worker-2", leaseTimeout, "worker-1", "", ""}, "checkpoint mismatch"},
		"lease timeout":      {stored0, []interface{}{"s1", "worker-2", "2000-01-01T00:00:00Z", "worker-1", "c1", ""}, "lease timeout mismatch"},
		"owner changed":      {stored0, []interface{}{"s1", "worker-2", leaseTimeout, "worker-3", "c1", ""}, "owner mismatch"},
		// The claimer read the shard while it had no owner.
		"owner set":      {stored0, []interface{}{"s1", "worker-2", leaseTimeout, "", "c1", ""}, "owner mismatch"},
		"parent changed": {stored0, []interface{}{"s1", "worker-2", leaseTimeout, "worker-1", "c1", "s0"}, "parent shard mismatch"},
		"parent set":     {append(append([]string{}, stored0...), "ParentShardId", "s0"), []interface{}{"s1", "worker-2", leaseTimeout, "worker-1", "c1", ""}, "parent shard mismatch"},
	} {
		t.Run(name, func(t *testing.T) {
			cp, _ := newMiniredisCheckpointer(t)
			storeShard(t, cp, "s1", tc.stored...)

			res, err := cp.claimShardScript.Run(context.Background(), cp.scripter, []string{cp.shardKey("s1")}, tc.args...).Result()
			require.NoError(t, err)
			assert.Equal(t, "CONDITIONAL_CHECK_FAILED:"+tc.reason, res)
			assert.Empty(t, stored(t, cp, "s1")["ClaimRequest"])
		})
	}
}

func TestRemoveLeaseOwnerScript(t *testing.T) {
	t.Run("releases this worker's lease and keeps the rest", func(t *testing.T) {
		cp, _ := newMiniredisCheckpointer(t)
		storeShard(t, cp, "s1", "AssignedTo", "worker-1", "Checkpoint", "c1", "ClaimRequest", "worker-2")

		require.NoError(t, cp.RemoveLeaseOwner(t.Context(), "s1"))
		row := stored(t, cp, "s1")
		assert.NotContains(t, row, "AssignedTo")
		assert.Equal(t, "c1", row["Checkpoint"])
		assert.Equal(t, "worker-2", row["ClaimRequest"], "a pending claim survives the release")
	})
	t.Run("leaves another worker's lease alone", func(t *testing.T) {
		cp, _ := newMiniredisCheckpointer(t)
		storeShard(t, cp, "s1", "AssignedTo", "worker-2")

		require.ErrorAs(t, cp.RemoveLeaseOwner(t.Context(), "s1"), &chk.ErrLeaseNotAcquired{})
		assert.Equal(t, "worker-2", stored(t, cp, "s1")["AssignedTo"])
	})
}

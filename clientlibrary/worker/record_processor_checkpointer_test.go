package worker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	par "github.com/ODudek/go-kcl/clientlibrary/partition"
)

var errStoreUnavailable = errors.New("store unavailable")

// storeCheckpointer records the checkpoints written. While err is set, writes
// fail with it. onWrite, if set, runs during each write.
type storeCheckpointer struct {
	fakeCheckpointer
	err     error
	onWrite func(*par.ShardStatus)
	written []string
}

func (c *storeCheckpointer) CheckpointSequence(ctx context.Context, s *par.ShardStatus) error {
	checkpoint := s.GetCheckpoint()
	if c.onWrite != nil {
		c.onWrite(s)
	}
	if c.err != nil {
		return c.err
	}
	c.written = append(c.written, checkpoint)
	return nil
}

func checkpointedShard(checkpoint string) *par.ShardStatus {
	return &par.ShardStatus{ID: "shard-0", Checkpoint: checkpoint, Mux: &sync.RWMutex{}}
}

func TestPrepareCheckpoint_CommitsThePreparedSequenceNumber(t *testing.T) {
	cp, shard := &storeCheckpointer{}, checkpointedShard("c1")
	rc := NewRecordProcessorCheckpoint(t.Context(), shard, cp)

	seq := "c2"
	prepared, err := rc.PrepareCheckpoint(&seq)
	require.NoError(t, err)
	seq = "c3" // the caller reuses its variable

	require.NotNil(t, prepared.GetPendingCheckpoint())
	assert.Equal(t, "c2", aws.ToString(prepared.GetPendingCheckpoint().SequenceNumber))
	assert.Empty(t, cp.written, "preparing must not write")
	assert.Equal(t, "c1", shard.GetCheckpoint(), "nor change the shard")

	require.NoError(t, prepared.Checkpoint())
	assert.Equal(t, []string{"c2"}, cp.written)
	assert.Equal(t, "c2", shard.GetCheckpoint())
}

func TestPrepareCheckpoint_NilIsShardEnd(t *testing.T) {
	cp, shard := &storeCheckpointer{}, checkpointedShard("c1")

	prepared, err := NewRecordProcessorCheckpoint(t.Context(), shard, cp).PrepareCheckpoint(nil)
	require.NoError(t, err)
	require.NotNil(t, prepared.GetPendingCheckpoint())
	assert.Equal(t, chk.ShardEnd, aws.ToString(prepared.GetPendingCheckpoint().SequenceNumber))

	require.NoError(t, prepared.Checkpoint())
	assert.Equal(t, []string{chk.ShardEnd}, cp.written)
	assert.Equal(t, chk.ShardEnd, shard.GetCheckpoint())
}

func TestPrepareCheckpoint_CanBeRetriedAfterAFailedCommit(t *testing.T) {
	cp, shard := &storeCheckpointer{err: errStoreUnavailable}, checkpointedShard("c1")
	prepared, err := NewRecordProcessorCheckpoint(t.Context(), shard, cp).PrepareCheckpoint(aws.String("c2"))
	require.NoError(t, err)

	require.ErrorIs(t, prepared.Checkpoint(), errStoreUnavailable)
	assert.Equal(t, "c1", shard.GetCheckpoint())

	cp.err = nil
	require.NoError(t, prepared.Checkpoint())
	assert.Equal(t, []string{"c2"}, cp.written)
	assert.Equal(t, "c2", shard.GetCheckpoint())
}

func TestPreparedCheckpointer_ZeroValueDoesNotPanic(t *testing.T) {
	prepared := &PreparedCheckpointer{}
	assert.Nil(t, prepared.GetPendingCheckpoint())
	assert.Error(t, prepared.Checkpoint())
}

func TestCheckpoint_FailedWriteRestoresThePreviousCheckpoint(t *testing.T) {
	for name, tc := range map[string]struct {
		previous string
		sequence *string
	}{
		"shard end":                       {previous: "c1", sequence: nil},
		"shard end, never checkpointed":   {previous: "", sequence: nil},
		"sequence number":                 {previous: "c1", sequence: aws.String("c2")},
		"same sequence number once again": {previous: "c1", sequence: aws.String("c1")},
	} {
		t.Run(name, func(t *testing.T) {
			cp, shard := &storeCheckpointer{err: errStoreUnavailable}, checkpointedShard(tc.previous)

			err := NewRecordProcessorCheckpoint(t.Context(), shard, cp).Checkpoint(tc.sequence)
			require.ErrorIs(t, err, errStoreUnavailable)
			assert.Equal(t, tc.previous, shard.GetCheckpoint())
		})
	}
}

// A checkpoint FetchCheckpoint read from the lease table during the failed
// write is newer than the one the write replaced.
func TestCheckpoint_FailedWriteKeepsARefreshedCheckpoint(t *testing.T) {
	cp, shard := &storeCheckpointer{err: errStoreUnavailable}, checkpointedShard("c1")
	cp.onWrite = func(s *par.ShardStatus) { s.SetCheckpoint("c5") }

	require.Error(t, NewRecordProcessorCheckpoint(t.Context(), shard, cp).Checkpoint(nil))
	assert.Equal(t, "c5", shard.GetCheckpoint())
}

// Overlapping failed calls must not restore each other's unstored value.
func TestCheckpoint_ConcurrentFailedWritesRestoreTheStoredCheckpoint(t *testing.T) {
	cp, shard := &storeCheckpointer{err: errStoreUnavailable}, checkpointedShard("c1")
	rc := NewRecordProcessorCheckpoint(t.Context(), shard, cp)

	// Without serialization the second call would replace the first one's
	// SHARD_END during its write, and restore it after the first has returned.
	writing, firstDone := make(chan struct{}), make(chan struct{})
	var once sync.Once
	cp.onWrite = func(s *par.ShardStatus) {
		first := false
		once.Do(func() { first = true })
		if !first {
			<-firstDone
			return
		}
		close(writing)
		for deadline := time.Now().Add(50 * time.Millisecond); time.Now().Before(deadline) && s.GetCheckpoint() != "c2"; {
			time.Sleep(time.Millisecond)
		}
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		defer close(firstDone)
		assert.Error(t, rc.Checkpoint(nil))
	})
	<-writing
	wg.Go(func() { assert.Error(t, rc.Checkpoint(aws.String("c2"))) })
	wg.Wait()

	assert.Equal(t, "c1", shard.GetCheckpoint())
}

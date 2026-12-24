/*
 * Copyright (c) 2018 VMware, Inc.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of this software and
 * associated documentation files (the "Software"), to deal in the Software without restriction, including
 * without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is furnished to do
 * so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all copies or substantial
 * portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT
 * NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
 * IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY,
 * WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE
 * SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */

package worker

import (
	"context"
	"errors"
	"sync"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
	par "github.com/ODudek/go-kcl/clientlibrary/partition"
	"github.com/aws/aws-sdk-go-v2/aws"
)

type (
	// PreparedCheckpointer holds a prepared checkpoint at a specific sequence number.
	// It delegates to an IRecordProcessorCheckpointer for persistence, so committing
	// it is the same as calling Checkpoint with that sequence number. The preparation
	// is kept in memory only.
	PreparedCheckpointer struct {
		pendingCheckpointSequenceNumber *kcl.ExtendedSequenceNumber
		checkpointer                    kcl.IRecordProcessorCheckpointer
	}

	// RecordProcessorCheckpointer enables record processors to checkpoint their progress.
	// The library creates one instance per shard assignment and passes it to the
	// IRecordProcessor lifecycle methods.
	RecordProcessorCheckpointer struct {
		// ctx is the context of the writes. It is kept here because
		// IRecordProcessorCheckpointer doesn't take one: when a checkpoint is cut
		// off is up to the worker, and a record processor that passed the context
		// of a batch would lose the last checkpoint.
		ctx        context.Context
		shard      *par.ShardStatus
		checkpoint chk.Checkpointer

		// mu serializes Checkpoint calls: a failed call must not restore a value
		// that another call set but has not stored.
		mu sync.Mutex
	}
)

// errNoPreparedCheckpoint is returned by Checkpoint on a PreparedCheckpointer
// that was not created by PrepareCheckpoint.
var errNoPreparedCheckpoint = errors.New("no checkpoint prepared")

// NewRecordProcessorCheckpoint creates a new checkpointer for the given shard
// that persists progress via the provided Checkpointer backend, for as long as ctx is valid.
func NewRecordProcessorCheckpoint(ctx context.Context, shard *par.ShardStatus, checkpoint chk.Checkpointer) kcl.IRecordProcessorCheckpointer {
	return &RecordProcessorCheckpointer{
		ctx:        ctx,
		shard:      shard,
		checkpoint: checkpoint,
	}
}

// GetPendingCheckpoint returns the prepared sequence number (chk.ShardEnd for a
// checkpoint prepared with nil), or nil for a zero-value PreparedCheckpointer.
func (pc *PreparedCheckpointer) GetPendingCheckpoint() *kcl.ExtendedSequenceNumber {
	return pc.pendingCheckpointSequenceNumber
}

// Checkpoint commits the prepared sequence number through the record processor
// checkpointer that prepared it. It can be retried after an error.
func (pc *PreparedCheckpointer) Checkpoint() error {
	if pc.checkpointer == nil || pc.pendingCheckpointSequenceNumber == nil {
		return errNoPreparedCheckpoint
	}
	return pc.checkpointer.Checkpoint(pc.pendingCheckpointSequenceNumber.SequenceNumber)
}

// Checkpoint persists the sequence number, or SHARD_END for nil. When the write
// fails, the shard gets its previous in-memory checkpoint back.
func (rc *RecordProcessorCheckpointer) Checkpoint(sequenceNumber *string) error {
	rc.mu.Lock()
	defer rc.mu.Unlock()

	checkpoint := checkpointValue(sequenceNumber)
	previous := rc.swapCheckpoint(checkpoint)

	if err := rc.checkpoint.CheckpointSequence(rc.ctx, rc.shard); err != nil {
		rc.restoreCheckpoint(checkpoint, previous)
		return err
	}
	return nil
}

// PrepareCheckpoint returns a checkpointer that commits the sequence number, or
// SHARD_END for nil, when its Checkpoint method is called. Nothing is persisted
// until then.
func (rc *RecordProcessorCheckpointer) PrepareCheckpoint(sequenceNumber *string) (kcl.IPreparedCheckpointer, error) {
	return &PreparedCheckpointer{
		// aws.String copies the value: the caller may reuse its variable.
		pendingCheckpointSequenceNumber: &kcl.ExtendedSequenceNumber{
			SequenceNumber: aws.String(checkpointValue(sequenceNumber)),
		},
		checkpointer: rc,
	}, nil
}

// checkpointValue returns the checkpoint to store for a sequence number passed
// by a record processor: nil checkpoints the end of a closed shard.
func checkpointValue(sequenceNumber *string) string {
	if sequenceNumber == nil {
		return chk.ShardEnd
	}
	return *sequenceNumber
}

// swapCheckpoint sets the in-memory checkpoint and returns the one it replaced.
func (rc *RecordProcessorCheckpointer) swapCheckpoint(checkpoint string) (previous string) {
	rc.shard.Mux.Lock()
	defer rc.shard.Mux.Unlock()
	previous = rc.shard.Checkpoint
	rc.shard.Checkpoint = checkpoint
	return previous
}

// restoreCheckpoint undoes swapCheckpoint after a failed write. Otherwise a
// SHARD_END that was never stored would make the worker treat the shard as
// finished. A checkpoint that has changed since was read from the lease table,
// by FetchCheckpoint for example, and is kept.
func (rc *RecordProcessorCheckpointer) restoreCheckpoint(failed, previous string) {
	rc.shard.Mux.Lock()
	defer rc.shard.Mux.Unlock()
	if rc.shard.Checkpoint == failed {
		rc.shard.Checkpoint = previous
	}
}

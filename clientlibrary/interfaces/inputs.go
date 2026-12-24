/*
 * Copyright (c) 2020 VMware, Inc.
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

// Package interfaces defines the user-facing interfaces for the Kinesis Client Library.
//
// Applications must implement IRecordProcessor and IRecordProcessorFactory to
// consume records from a Kinesis stream. The library manages the lifecycle:
// Initialize -> ProcessRecords (repeated) -> Shutdown.
//
// The inputs of these methods carry a Context field, as http.Request carries
// its context, instead of the methods taking one as their first parameter. The
// inputs are the calls' parameters and live no longer than the call, so the
// usual advice against contexts in structs doesn't apply, and record processors
// that don't need the context are not affected by it.
package interfaces

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

const (
	// REQUESTED indicates the entire application is shutting down.
	// The record processor will be given a final chance to checkpoint.
	REQUESTED ShutdownReason = iota + 1

	// TERMINATE indicates the shard is closed and all records have been delivered.
	// Applications MUST checkpoint their progress so that processing of child
	// shards can begin.
	TERMINATE

	// ZOMBIE indicates processing is moving to a different record processor:
	// another worker has claimed the shard (lease stealing). Shutdown is called
	// while this worker still holds the lease, so the application MAY checkpoint
	// what it has processed, promptly, before the lease is released.
	ZOMBIE
)

type (
	// ShutdownReason indicates why a record processor is being shut down:
	// the worker is stopping (REQUESTED), the shard is closed (TERMINATE), or
	// another worker has claimed it (ZOMBIE). On termination applications MUST
	// checkpoint; otherwise they MAY. See IRecordProcessor.Shutdown.
	ShutdownReason int

	// InitializationInput provides information to the record processor when it
	// starts processing a new shard. Passed to IRecordProcessor.Initialize.
	InitializationInput struct {
		// Context is the one ProcessRecords gets, see ProcessRecordsInput.Context.
		// It stays valid after Initialize has returned, until the worker is done
		// with the shard, so it also suits what the record processor starts here
		// and runs for as long as it has the shard.
		Context context.Context

		// ShardId is the unique identifier of the shard this processor is responsible for.
		ShardId string

		// ExtendedSequenceNumber is the last successfully checkpointed position.
		// Nil indicates no prior checkpoint exists.
		ExtendedSequenceNumber *ExtendedSequenceNumber
	}

	// ProcessRecordsInput contains a batch of records from a Kinesis shard along
	// with metadata and a checkpointer for tracking progress. Passed to
	// IRecordProcessor.ProcessRecords.
	ProcessRecordsInput struct {
		// Context is cancelled when finishing the batch is pointless or has taken
		// too long: this worker has lost the shard's lease, so another worker
		// reads the same records, or the worker's shutdown has run out of time.
		// ProcessRecords should then return promptly, with any error or nil.
		//
		// It is not cancelled when the worker starts to shut down, nor when
		// another worker claims the shard (lease stealing). The batch may be
		// finished and checkpointed then, and Shutdown is called after it.
		//
		// Checkpointer doesn't take a context: it can be used until the worker's
		// shutdown has run out of time.
		Context context.Context

		// CacheEntryTime is when the batch was received from Kinesis.
		CacheEntryTime *time.Time

		// CacheExitTime is when the batch was prepared for delivery to the processor.
		CacheExitTime *time.Time

		// Records are the data records from Kinesis, potentially de-aggregated
		// if published by the KPL.
		Records []types.Record

		// Checkpointer provides methods to checkpoint progress within this batch.
		Checkpointer IRecordProcessorCheckpointer

		// MillisBehindLatest is how far behind the stream tip this batch was when
		// received, in milliseconds. Use this to monitor processing lag.
		MillisBehindLatest int64
	}

	// ShutdownInput provides information and capabilities when a record processor
	// is being shut down. Passed to IRecordProcessor.Shutdown.
	ShutdownInput struct {
		// Context is valid throughout a graceful shutdown, whatever the
		// ShutdownReason, and is only cancelled when the worker's shutdown has run
		// out of time. Checkpointer stops working at that point too.
		Context context.Context

		// ShutdownReason indicates why this processor is shutting down.
		ShutdownReason ShutdownReason

		// Checkpointer provides methods to record final progress before shutdown.
		Checkpointer IRecordProcessorCheckpointer
	}
)

var shutdownReasonMap = map[ShutdownReason]*string{
	REQUESTED: aws.String("REQUESTED"),
	TERMINATE: aws.String("TERMINATE"),
	ZOMBIE:    aws.String("ZOMBIE"),
}

// ShutdownReasonMessage returns a human-readable string for the given ShutdownReason
// (e.g. "TERMINATE", "ZOMBIE", "REQUESTED").
func ShutdownReasonMessage(reason ShutdownReason) *string {
	return shutdownReasonMap[reason]
}

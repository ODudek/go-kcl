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

package interfaces

type (
	// IRecordProcessor defines the interface for processing records from a Kinesis shard.
	//
	// Applications using the Kinesis Client Library must implement this interface.
	// The lifecycle is: Initialize -> (ProcessRecords)* -> Shutdown.
	// This mirrors the Amazon KCL v2 Java IRecordProcessor interface.
	IRecordProcessor interface {
		// Initialize is called once when the record processor is first assigned to a shard.
		// Use this to initialize any resources needed for processing.
		Initialize(initializationInput *InitializationInput)

		// ProcessRecords processes a batch of data records from the shard.
		// Upon failover, the new instance will receive records with sequence numbers
		// greater than the last checkpointed position.
		// If an error is returned, the shard consumer will stop advancing the iterator
		// and retry the same batch of records from the last checkpoint.
		// The library can't interrupt it: use ProcessRecordsInput.Context for calls
		// that may block, or a stuck one holds the shard, and a shutdown, up.
		ProcessRecords(processRecordsInput *ProcessRecordsInput) error

		// Shutdown is called when the record processor is no longer needed.
		// When ShutdownInput.ShutdownReason is TERMINATE, you MUST checkpoint before returning.
		// When it is ZOMBIE, another worker has claimed the shard (lease stealing). This
		// worker still holds the lease, so you MAY checkpoint what you have processed, which
		// saves the new owner reading it again; do it promptly, since the lease isn't renewed
		// any more. A checkpoint made after the lease has moved to another worker fails with
		// ErrLeaseNotAcquired. When it is REQUESTED, the worker is shutting down and you MAY
		// checkpoint.
		// On ZOMBIE and REQUESTED, pass the sequence number of the last record processed:
		// Checkpoint(nil) marks the shard as fully processed (SHARD_END), so it would never
		// be read again. nil is only for TERMINATE.
		Shutdown(shutdownInput *ShutdownInput)
	}

	// IRecordProcessorFactory creates IRecordProcessor instances.
	// The library calls CreateProcessor for each shard assignment. Implementations
	// can create a new processor per shard or reuse instances (if thread-safe).
	IRecordProcessorFactory interface {
		// CreateProcessor returns a new IRecordProcessor for a shard.
		CreateProcessor() IRecordProcessor
	}
)

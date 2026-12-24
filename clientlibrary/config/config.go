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

// Package config provides configuration types and builder methods for the Kinesis Client Library.
//
// The main type is KinesisClientLibConfiguration, which holds all settings for a KCL Worker.
// Use one of the NewKinesisClientLibConfig* constructors to create a configuration with defaults,
// then customize with the fluent WithXxx methods.
package config

import (
	"log"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/ODudek/go-kcl/clientlibrary/metrics"
	"github.com/ODudek/go-kcl/logger"
)

const (
	// LATEST start after the most recent data record (fetch new data).
	LATEST InitialPositionInStream = iota + 1
	// TRIM_HORIZON start from the oldest available data record
	TRIM_HORIZON
	// AT_TIMESTAMP start from the record at or after the specified server-side Timestamp.
	AT_TIMESTAMP

	// DefaultInitialPositionInStream The location in the shard from which the KinesisClientLibrary will start fetching records from
	// when the application starts for the first time and there is no checkpoint for the shard.
	DefaultInitialPositionInStream = LATEST

	// DefaultFailoverTimeMillis Fail over time in milliseconds. A worker which does not renew its lease within this time interval
	// will be regarded as having problems and its shards will be assigned to other workers.
	// With enhanced fan-out a higher number also means fewer renewals, so fewer requests to the lease table.
	DefaultFailoverTimeMillis = 10000

	// DefaultLeaseRefreshPeriodMillis How long before the end of its lease an enhanced fan-out consumer renews it.
	DefaultLeaseRefreshPeriodMillis = 5000

	// DefaultLeaseRefreshWaitTime is the time in milliseconds between the lease renewals of a polling consumer.
	DefaultLeaseRefreshWaitTime = 2500

	// DefaultMaxRecords Max records to fetch from Kinesis in a single GetRecords call.
	DefaultMaxRecords = 10000

	// MaxMaxRecords Upper bound for MaxRecords (Kinesis GetRecords API limit).
	MaxMaxRecords = 10000

	// DefaultIdleTimeBetweenReadsMillis The default value for how long a polling consumer
	// should sleep if no records are returned from the call to GetRecords.
	DefaultIdleTimeBetweenReadsMillis = 1000

	// DefaultDontCallProcessRecordsForEmptyRecordList The default of CallProcessRecordsEvenForEmptyRecordList: ProcessRecords
	// isn't called on the record processor for empty record lists.
	DefaultDontCallProcessRecordsForEmptyRecordList = false

	// DefaultParentShardPollIntervalMillis Interval in milliseconds between polling to check for parent shard completion.
	// Polling frequently will take up more lease table reads and Kinesis ListShards calls (while there are shards
	// waiting on completion of parent shards).
	DefaultParentShardPollIntervalMillis = 10000

	// DefaultShardSyncIntervalMillis Shard sync interval in milliseconds - e.g. wait for this long between shard sync tasks.
	DefaultShardSyncIntervalMillis = 60000

	// DefaultMaxLeasesForWorker The max number of leases (shards) this worker should process.
	// This can be useful to avoid overloading (and thrashing) a worker when a host has resource constraints
	// or during deployment.
	// NOTE: Setting this to a low value can cause data loss if workers are not able to pick up all shards in the
	// stream due to the max limit.
	DefaultMaxLeasesForWorker = math.MaxInt16

	// DefaultMaxLeasesToStealAtOneTime Max lease-stealing claims a worker has in flight at one time. 0 means no
	// limit beyond the worker's share: a worker that joins claims all the shards it is short of in one pass.
	DefaultMaxLeasesToStealAtOneTime = 0

	// DefaultInitialLeaseTableReadCapacity The Amazon DynamoDB table used for tracking leases will be provisioned with this read capacity.
	DefaultInitialLeaseTableReadCapacity = 10

	// DefaultInitialLeaseTableWriteCapacity The Amazon DynamoDB table used for tracking leases will be provisioned with this write capacity.
	DefaultInitialLeaseTableWriteCapacity = 10

	// DefaultShutdownGraceMillis The number of milliseconds Worker.Run waits for a graceful shutdown. It leaves
	// room for the batch in progress, up to DefaultMaxRecords records, and the last checkpoint, and fits in the 30
	// seconds Kubernetes and Amazon ECS give a process by default between SIGTERM and SIGKILL.
	DefaultShutdownGraceMillis = 20000

	// DefaultEnableLeaseStealing Lease stealing defaults to false for backwards compatibility.
	DefaultEnableLeaseStealing = false

	// DefaultLeaseStealingIntervalMillis How long before its lease expires a shard claimed by another worker is no longer tried.
	DefaultLeaseStealingIntervalMillis = 5000

	// DefaultLeaseAcquisitionIntervalMillis Wait before the next lease acquisition attempt after the
	// worker took a lease in the previous iteration, so shards that were contended or released
	// meanwhile are picked up in seconds rather than after a full shard sync interval.
	DefaultLeaseAcquisitionIntervalMillis = 2000

	// DefaultLeaseStealingClaimTimeoutMillis Number of milliseconds after the lease of a claimed shard expired before
	// a worker other than the claimer can acquire it.
	DefaultLeaseStealingClaimTimeoutMillis = 120000

	// DefaultLeaseSyncingIntervalMillis Number of milliseconds to wait before syncing with the lease table (DynamoDB or Redis)
	DefaultLeaseSyncingIntervalMillis = 60000

	// DefaultMaxRetryCount The default maximum number of retries in case of error
	DefaultMaxRetryCount = 5
)

type (
	// InitialPositionInStream Used to specify the Position in the stream where a new application should start from
	// This is used during initial application bootstrap (when a checkpoint doesn't exist for a shard or its parents)
	InitialPositionInStream int

	// InitialPositionInStreamExtended Class that houses the entities needed to specify the Position in the stream from where a new application should
	// start.
	InitialPositionInStreamExtended struct {
		Position InitialPositionInStream

		// The time stamp of the data record from which to start reading. Used with
		// shard iterator type AT_TIMESTAMP. A time stamp is the Unix epoch date with
		// precision in milliseconds. For example, 2016-04-04T19:58:46.480-00:00 or
		// 1459799926.480. If a record with this exact time stamp does not exist, the
		// iterator returned is for the next (later) record. If the time stamp is older
		// than the current trim horizon, the iterator returned is for the oldest untrimmed
		// data record (TRIM_HORIZON).
		Timestamp *time.Time `type:"Timestamp" timestampFormat:"unix"`
	}

	// KinesisClientLibConfiguration Configuration for the Kinesis Client Library.
	// Note: There is no need to configure a credentials provider: without one, the awsclients package uses
	// the AWS SDK's default chain (environment, shared config files, instance or container role, ...).
	KinesisClientLibConfiguration struct {
		// ApplicationName is name of application. Kinesis allows multiple applications to consume the same stream.
		ApplicationName string

		// DynamoDBEndpoint is an optional endpoint URL that overrides the default generated endpoint for a DynamoDB client.
		// If this is empty, the default generated endpoint will be used.
		DynamoDBEndpoint string

		// KinesisEndpoint is an optional endpoint URL that overrides the default generated endpoint for a Kinesis client.
		// If this is empty, the default generated endpoint will be used.
		KinesisEndpoint string

		// KinesisCredentials is used to access Kinesis
		KinesisCredentials aws.CredentialsProvider

		// DynamoDBCredentials is used to access DynamoDB
		DynamoDBCredentials aws.CredentialsProvider

		// TableName is the name of the lease table: a DynamoDB table, or part of the key names in Redis. Defaults
		// to ApplicationName.
		TableName string

		// StreamName is the name of Kinesis stream
		StreamName string

		// StreamARN is the ARN of the Kinesis stream (optional, see WithStreamARN). When it is set, the requests to
		// Kinesis identify the stream by it instead of by StreamName, which consuming a stream of another AWS
		// account requires. The logs and the metrics keep using StreamName.
		StreamARN string

		// EnableEnhancedFanOutConsumer enables enhanced fan-out consumer
		// See: https://docs.aws.amazon.com/streams/latest/dev/enhanced-consumers.html
		// Either consumer name or consumer ARN must be specified when Enhanced Fan-Out is enabled.
		EnableEnhancedFanOutConsumer bool

		// EnhancedFanOutConsumerName is the name of the enhanced fan-out consumer to create. If this isn't set the ApplicationName will be used.
		EnhancedFanOutConsumerName string

		// EnhancedFanOutConsumerARN is the ARN of an already created enhanced fan-out consumer, if this is set no automatic consumer creation will be attempted
		EnhancedFanOutConsumerARN string

		// WorkerID used to distinguish different workers/processes of a Kinesis application
		WorkerID string

		// InitialPositionInStream specifies the Position in the stream where a new application should start from
		InitialPositionInStream InitialPositionInStream

		// InitialPositionInStreamExtended provides actual AT_TIMESTAMP value
		InitialPositionInStreamExtended InitialPositionInStreamExtended

		// FailoverTimeMillis Lease duration (leases not renewed within this period will be claimed by others)
		FailoverTimeMillis int

		// LeaseRefreshPeriodMillis is how long before the end of its lease an enhanced fan-out consumer renews it.
		// A polling consumer renews every LeaseRefreshWaitTime instead.
		LeaseRefreshPeriodMillis int

		// LeaseRefreshWaitTime is the time in milliseconds between the lease renewals of a polling consumer. An
		// enhanced fan-out consumer waits this long before it retries a failed renewal and, with lease stealing,
		// at most this long between renewals.
		LeaseRefreshWaitTime int

		// MaxRecords Max records to read per Kinesis GetRecords call
		MaxRecords int

		// IdleTimeBetweenReadsInMillis Idle time before the next GetRecords call after one that returned no records
		IdleTimeBetweenReadsInMillis int

		// CallProcessRecordsEvenForEmptyRecordList Call IRecordProcessor.ProcessRecords even if
		// Kinesis returned an empty record list.
		CallProcessRecordsEvenForEmptyRecordList bool

		// ParentShardPollIntervalMillis The number of milliseconds (with [-50%, +50%] jitter) to wait before the
		// next shard sync while a child shard waits for its parent shards, if that is shorter than
		// ShardSyncIntervalMillis. After a split or a merge, a child shard is leased only once its parents have been
		// processed to the end. The wait matters when another worker processes the parent: a worker that
		// finishes a parent itself syncs the shards at once. Each sync calls ListShards and reads the lease
		// of every shard the worker doesn't consume.
		ParentShardPollIntervalMillis int

		// ShardSyncIntervalMillis Time between tasks to sync leases and Kinesis shards
		ShardSyncIntervalMillis int

		// RegionName is the region of the clients that the awsclients package builds, for Kinesis and DynamoDB alike.
		RegionName string

		// ShutdownGraceMillis The number of milliseconds Worker.Run waits, once its context is cancelled, for the
		// record processors to finish their batch, checkpoint and shut down. Then their contexts are cancelled and
		// Run returns an error. 0 means no limit. It should be shorter than the time the process has between being
		// told to stop and being killed. Worker.Shutdown doesn't use it, its context sets the limit.
		ShutdownGraceMillis int

		// Operation parameters

		// Max leases this Worker can handle at a time
		MaxLeasesForWorker int

		// MaxLeasesToStealAtOneTime caps the lease-stealing claims this worker has in flight at one time, pending
		// claims included. 0 (the default) means no cap beyond the worker's share of the shards. A lower value
		// spreads a rebalance over more iterations, at the cost of slower convergence.
		MaxLeasesToStealAtOneTime int

		// Read capacity to provision when creating the lease table (DynamoDB only).
		InitialLeaseTableReadCapacity int

		// Write capacity to provision when creating the lease table (DynamoDB only).
		InitialLeaseTableWriteCapacity int

		// Logger used to log message.
		Logger logger.Logger

		// MonitoringService publishes per worker-scoped metrics.
		MonitoringService metrics.MonitoringService

		// EnableLeaseStealing turns on lease stealing
		EnableLeaseStealing bool

		// LeaseStealingIntervalMillis is how long before the lease of a shard expires this worker stops trying to
		// take it if another worker has claimed it. That only spares attempts the checkpointer would refuse: it
		// doesn't set how often shards are rebalanced, which happens after every shard sync.
		LeaseStealingIntervalMillis int

		// LeaseStealingClaimTimeoutMillis The number of milliseconds after the lease of a claimed shard expired
		// before a worker other than the claimer can acquire it
		LeaseStealingClaimTimeoutMillis int

		// LeaseAcquisitionIntervalMillis The number of milliseconds (with [-50%, +50%] jitter) to wait
		// before the next shard sync after this worker acquired a lease, instead of the full
		// ShardSyncIntervalMillis. A worker takes its whole fair share of free shards in one
		// iteration; the quick follow-up picks up what was contended or released meanwhile (a
		// lease another worker raced for, a stolen or child shard).
		LeaseAcquisitionIntervalMillis int

		// LeaseSyncingTimeIntervalMillis The number of milliseconds to wait before syncing with the lease table
		// (DynamoDB or Redis)
		LeaseSyncingTimeIntervalMillis int

		// MaxRetryCount The maximum number of retries in case of error
		MaxRetryCount int
	}
)

var positionMap = map[InitialPositionInStream]*string{
	LATEST:       aws.String("LATEST"),
	TRIM_HORIZON: aws.String("TRIM_HORIZON"),
	AT_TIMESTAMP: aws.String("AT_TIMESTAMP"),
}

// InitialPositionInStreamToShardIteratorType converts an InitialPositionInStream value
// to the corresponding Kinesis ShardIteratorType string ("LATEST", "TRIM_HORIZON", or "AT_TIMESTAMP").
func InitialPositionInStreamToShardIteratorType(pos InitialPositionInStream) *string {
	return positionMap[pos]
}

// streamARNPattern matches the ARN of a stream in any partition (aws, aws-cn,
// aws-us-gov, ...) and captures its region and the name of the stream. The ARN
// of a consumer, which starts with that of its stream, doesn't match.
var streamARNPattern = regexp.MustCompile(`^arn:aws(?:-[a-z]+)*:kinesis:([a-z0-9-]+):[0-9]{12}:stream/([a-zA-Z0-9_.-]{1,128})$`)

func empty(s string) bool {
	return len(strings.TrimSpace(s)) == 0
}

// checkIsValueNotEmpty makes sure the value is not empty.
func checkIsValueNotEmpty(key string, value string) {
	if empty(value) {
		// There is no point to continue for incorrect configuration. Fail fast!
		log.Panicf("Non-empty value expected for %v, actual: %v", key, value)
	}
}

// checkIsValueNotNegative makes sure the value is zero or positive.
func checkIsValueNotNegative(key string, value int) {
	if value < 0 {
		// There is no point to continue for incorrect configuration. Fail fast!
		log.Panicf("Non-negative value expected for %v, actual: %v", key, value)
	}
}

// checkIsValuePositive makes sure the value is possitive.
func checkIsValuePositive(key string, value int) {
	if value <= 0 {
		// There is no point to continue for incorrect configuration. Fail fast!
		log.Panicf("Positive value expected for %v, actual: %v", key, value)
	}
}

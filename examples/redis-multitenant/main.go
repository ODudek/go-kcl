package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/ODudek/go-kcl/clientlibrary/awsclients"
	redischk "github.com/ODudek/go-kcl/clientlibrary/checkpoint/redis"
	cfg "github.com/ODudek/go-kcl/clientlibrary/config"
	kc "github.com/ODudek/go-kcl/clientlibrary/interfaces"
	wk "github.com/ODudek/go-kcl/clientlibrary/worker"
	"github.com/ODudek/go-kcl/logger"
)

// This example demonstrates running two independent KCL applications
// that share a single Redis instance without key collisions.
//
// Each application uses a different ApplicationName (and therefore TableName),
// which namespaces all Redis keys:
//   - App "orders":  kcl:orders:shard:shardId-000000000001
//   - App "events":  kcl:events:shard:shardId-000000000001
//
// Both can safely run against the same Redis.

func main() {
	log := logger.GetDefaultLogger()

	// Cancelled by SIGINT and SIGTERM, which stops both workers gracefully
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	redisAddr := envOrDefault("REDIS_ADDRESS", "localhost:6379")
	redisPwd := os.Getenv("REDIS_PASSWORD")

	// App 1: "orders" — consumes the "orders-stream"
	ordersConfig := cfg.NewKinesisClientLibConfig(
		"orders", // ApplicationName → Redis namespace "orders"
		"orders-stream",
		"us-east-1",
		"orders-worker-1",
	).
		WithInitialPositionInStream(cfg.LATEST).
		WithMaxRecords(100).
		WithLogger(log)

	ordersCheckpointer := redischk.NewRedisCheckpoint(ordersConfig, redischk.RedisConfig{
		Address:  redisAddr,
		Password: redisPwd,
	})

	// Both apps read streams in the same region, so they can share one
	// Kinesis client, here built from the SDK's default credential chain.
	kinesisClient, err := awsclients.NewKinesisClient(ctx, ordersConfig)
	if err != nil {
		log.Fatalf("Failed to create Kinesis client: %v", err)
	}

	ordersWorker := wk.NewWorker(&logFactory{prefix: "orders"}, ordersConfig).
		WithKinesis(kinesisClient).
		WithCheckpointer(ordersCheckpointer)

	// App 2: "events" — consumes the "events-stream"
	eventsConfig := cfg.NewKinesisClientLibConfig(
		"events", // ApplicationName → Redis namespace "events"
		"events-stream",
		"us-east-1",
		"events-worker-1",
	).
		WithInitialPositionInStream(cfg.LATEST).
		WithMaxRecords(100).
		WithLogger(log)

	eventsCheckpointer := redischk.NewRedisCheckpoint(eventsConfig, redischk.RedisConfig{
		Address:  redisAddr,
		Password: redisPwd,
	})

	eventsWorker := wk.NewWorker(&logFactory{prefix: "events"}, eventsConfig).
		WithKinesis(kinesisClient).
		WithCheckpointer(eventsCheckpointer)

	// Run both workers until ctx is cancelled. If one of them fails, the other one
	// is stopped as well.
	var wg sync.WaitGroup
	for name, worker := range map[string]*wk.Worker{"orders": ordersWorker, "events": eventsWorker} {
		wg.Go(func() {
			defer stop()
			if err := worker.Run(ctx); err != nil {
				log.Errorf("Worker %s failed: %v", name, err)
			}
		})
	}
	wg.Wait()
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// --- Record Processor ---

type logFactory struct {
	prefix string
}

func (f *logFactory) CreateProcessor() kc.IRecordProcessor {
	return &logProcessor{prefix: f.prefix}
}

type logProcessor struct {
	prefix string
}

func (p *logProcessor) Initialize(input *kc.InitializationInput) {
	fmt.Printf("[%s][init] ShardId: %s\n", p.prefix, input.ShardId)
}

func (p *logProcessor) ProcessRecords(input *kc.ProcessRecordsInput) error {
	for _, r := range input.Records {
		fmt.Printf("[%s][record] Key=%s Data=%s\n",
			p.prefix,
			aws.ToString(r.PartitionKey),
			string(r.Data))
	}

	if len(input.Records) > 0 {
		lastSeq := input.Records[len(input.Records)-1].SequenceNumber
		_ = input.Checkpointer.Checkpoint(lastSeq)
	}
	return nil
}

func (p *logProcessor) Shutdown(input *kc.ShutdownInput) {
	fmt.Printf("[%s][shutdown] Reason: %s\n",
		p.prefix,
		aws.ToString(kc.ShutdownReasonMessage(input.ShutdownReason)))

	if input.ShutdownReason == kc.TERMINATE {
		_ = input.Checkpointer.Checkpoint(nil)
	}
}

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/ODudek/go-kcl/clientlibrary/config"
	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
	"github.com/ODudek/go-kcl/internal/kpl"
)

// A worker reads several shards and shuts down. A new worker of the same
// application goes on where it stopped: it gets what was written meanwhile,
// and nothing its predecessor had checkpointed.
func TestResumeFromCheckpoint(t *testing.T) {
	t.Parallel()
	for _, position := range []struct {
		name string
		config.InitialPositionInStream
	}{
		{"TRIM_HORIZON", config.TRIM_HORIZON},
		{"LATEST", config.LATEST},
	} {
		t.Run(position.name, func(t *testing.T) {
			t.Parallel()
			forEach(t, all, func(t *testing.T, s setup) {
				e := newEnv(t, s, 3)

				first := e.startWorker(workerOptions{id: "first", position: position.InitialPositionInStream})
				e.awaitEvent(initialized, e.openShards())
				e.awaitDelivery("first", e.put(3))
				e.awaitCheckpoint()
				first.shutdown()
				e.checkShutdownReasons("first", kcl.REQUESTED)

				whileDown := e.put(2)
				second := e.startWorker(workerOptions{id: "second", position: position.InitialPositionInStream})
				e.awaitDelivery("second", whileDown)
				e.awaitDelivery("second", e.put(2))
				second.shutdown()

				e.checkDelivery()
				e.checkNoRedelivery()
				e.checkShutdownReasons("second", kcl.REQUESTED)
			})
		})
	}
}

// The context of Run is cancelled in the middle of a batch. The batch is
// finished and checkpointed, Run returns, and the lease is free: another
// worker goes on at once, well before it would have expired.
func TestRunUntilCancelled(t *testing.T) {
	t.Parallel()
	forEach(t, all, func(t *testing.T, s setup) {
		e := newEnv(t, s, 1)
		shard := e.openShards()
		g := newGates()
		first := e.newWorker(workerOptions{id: "first", processor: processorOptions{onRecords: g.wait}})
		t.Cleanup(func() { g.open(shard...) })
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- first.Run(ctx) }()
		e.awaitDelivery("first", e.put(1))
		e.awaitCheckpoint()

		g.close(shard...)
		e.put(1)
		e.await("the processor to be busy", func() bool { return g.allBlocked(shard) })
		cancel()
		select {
		case err := <-done:
			t.Fatalf("Run returned in the middle of a batch: %v", err)
		case <-time.After(300 * time.Millisecond):
		}
		g.open(shard...)
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
		case <-time.After(patience):
			t.Fatal("Run did not return after its context was cancelled")
		}
		e.checkShutdownReasons("first", kcl.REQUESTED)
		if owner := e.leaseOwners()[shard[0]]; owner != "" {
			t.Errorf("the lease still belongs to %q after Run returned", owner)
		}

		e.startWorker(workerOptions{id: "second"})
		e.awaitDelivery("second", e.put(1))
		e.checkDelivery()
		e.checkNoRedelivery()
	})
}

// The stream is identified by its ARN instead of its name, also when the
// worker registers its fan-out consumer.
func TestStreamARN(t *testing.T) {
	t.Parallel()
	forEach(t, []setup{dynamoPolling, dynamoFanOut}, func(t *testing.T, s setup) {
		e := newEnv(t, s, 2)
		stream, err := e.kc.DescribeStreamSummary(t.Context(), &kinesis.DescribeStreamSummaryInput{StreamName: aws.String(streamName)})
		if err != nil {
			t.Fatal(err)
		}
		w := e.startWorker(workerOptions{id: "worker", config: func(cfg *config.KinesisClientLibConfiguration) {
			cfg.WithStreamARN(*stream.StreamDescriptionSummary.StreamARN)
		}})
		e.awaitDelivery("", e.put(3))
		w.shutdown()

		e.checkDelivery()
		e.checkNoRedelivery()
		if n := w.wire.count("DescribeStream"); n != 0 {
			t.Errorf("the worker looked the stream up by its name %d times", n)
		}
	})
}

// The application registers the fan-out consumer and gives the worker its ARN.
// The worker reads through it, and neither looks it up nor registers another.
func TestFanOutConsumerARN(t *testing.T) {
	t.Parallel()
	forEach(t, []setup{dynamoFanOut}, func(t *testing.T, s setup) {
		e := newEnv(t, s, 2)
		stream, err := e.kc.DescribeStreamSummary(t.Context(), &kinesis.DescribeStreamSummaryInput{StreamName: aws.String(streamName)})
		if err != nil {
			t.Fatal(err)
		}
		arn := stream.StreamDescriptionSummary.StreamARN
		consumer, err := e.kc.RegisterStreamConsumer(t.Context(), &kinesis.RegisterStreamConsumerInput{
			StreamARN: arn, ConsumerName: aws.String("registered-by-the-application"),
		})
		if err != nil {
			t.Fatal(err)
		}
		w := e.startWorker(workerOptions{id: "worker", config: func(cfg *config.KinesisClientLibConfiguration) {
			cfg.WithEnhancedFanOutConsumerARN(*consumer.Consumer.ConsumerARN)
		}})
		e.awaitDelivery("", e.put(3))
		w.shutdown()

		e.checkDelivery()
		e.checkNoRedelivery()
		for _, call := range []string{"DescribeStreamConsumer", "RegisterStreamConsumer"} {
			if n := w.wire.count(call); n != 0 {
				t.Errorf("the worker called %s %d times", call, n)
			}
		}
		if w.wire.count("SubscribeToShard") == 0 {
			t.Error("the worker did not subscribe")
		}
	})
}

// Records aggregated by the Kinesis Producer Library reach the processor as
// the user records they hold, with their own partition keys and in order.
func TestDeaggregatesKPLRecords(t *testing.T) {
	t.Parallel()
	forEach(t, []setup{redisPolling, redisFanOut}, func(t *testing.T, s setup) {
		e := newEnv(t, s, 1)
		plain := func(data string) { e.putData("a", []byte(data), data) }

		plain("a/0")
		users := []types.Record{
			{PartitionKey: aws.String("a"), Data: []byte("a/1")},
			{PartitionKey: aws.String("b"), Data: []byte("b/0")},
			{PartitionKey: aws.String("a"), Data: []byte("a/2")},
		}
		e.putData("aggregate", kpl.Aggregate(users))
		for _, u := range users {
			e.sent = append(e.sent, record{key: *u.PartitionKey, data: string(u.Data)})
		}
		plain("a/3")

		e.startWorker(workerOptions{id: "worker"})
		e.awaitDelivery("", e.sent)
		e.checkDelivery()
		e.checkNoRedelivery()
	})
}

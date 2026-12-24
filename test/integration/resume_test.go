package integration

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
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

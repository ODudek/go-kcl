# Integration tests

These tests run the real `Worker` against [stratus](https://github.com/stratus-emulator/stratus),
an AWS emulator that runs inside the test process, with leases in the emulator's DynamoDB or in
[miniredis](https://github.com/alicebob/miniredis). They need no AWS account, Docker or network.

```sh
make integration-test                             # from the root of the repository
cd test/integration && go test -race ./...        # the same, with fewer tests at once
go test -race -run 'TestFailover/redis' ./...     # one test, one setup
KCL_LOG=debug go test -race -run TestFailover .   # failed tests show the workers' debug log
```

This is a module of its own, because stratus needs a newer Go than go-kcl supports and brings many
dependencies. A `replace` points it at the go-kcl in this checkout. When go-kcl's own dependencies
change, run `go mod tidy` here as well.

## On real AWS

```sh
KCL_TEST_AWS_REGION=eu-west-1 make aws-test       # from the root of the repository
```

runs the same tests on AWS, with the SDK's default credentials (`AWS_PROFILE`, for example). Redis has no
part in it, and `TestStartTogetherAfterALongDowntime` is skipped, since it depends on calls being instant.

- Every test creates a stream, and a lease table of the same name, and deletes both. All names start with
  `go-kcl-test-`. An interrupted run can leave some behind: delete them, they cost money.
- [aws-policy.json](aws-policy.json) is an IAM policy with just the permissions needed, for those names only.
- Expect 10 to 20 minutes, as creating and resharding a stream takes AWS up to a minute, and a cost of a few
  dollars, mostly for shard hours. The account needs room for about 20 shards.
- A stream in another AWS account is not covered. `TestStreamARN` uses an ARN within the account.

## What is covered

Most tests run on DynamoDB and Redis, each with polling and with enhanced fan-out.

| Test | Checks |
|---|---|
| `TestResumeFromCheckpoint` | a new worker goes on after the last checkpoint: nothing lost, nothing read twice |
| `TestRunUntilCancelled` | cancelling the context of `Run` lets the batch in progress finish and frees the lease |
| `TestStreamARN` | a stream identified by its ARN |
| `TestDeaggregatesKPLRecords` | records aggregated by the KPL arrive as user records |
| `TestReshardWhileConsuming` | a split and a merge in the middle of a batch, from `TRIM_HORIZON` and `LATEST`, with records on the children before the worker knows them |
| `TestChildWaitsForParentWithoutCheckpoint` | a child waits for a parent that has not checkpointed yet |
| `TestTrimHorizonOnReshardedStream` | all generations of shards are read in order, also by a worker limited to one lease |
| `TestLatestOnReshardedStream` | a new `LATEST` application gets new records only |
| `TestLaterTrimHorizonLeavesHistoryAlone` | changing `LATEST` to `TRIM_HORIZON` later does not replay what was written before |
| `TestFailover` | another worker takes over from one that is cut off from AWS and Redis |
| `TestLeaseStealing` | a worker that joins takes half of the shards |
| `TestStartTogetherAfterALongDowntime` | workers that start together after a long downtime do not take fresh leases from each other |
| `TestSlowProcessorKeepsItsShard` | a `ProcessRecords` longer than the lease does not lose the shard |
| `TestFanOutSubscriptionEnds` | the worker subscribes again when Kinesis ends a subscription |

## Adding a test

```go
func TestSomething(t *testing.T) {
	t.Parallel()
	forEach(t, all, func(t *testing.T, s setup) { // or polling, fanOut
		e := newEnv(t, s, 2) // an emulator of its own, with a stream of 2 shards
		w := e.startWorker(workerOptions{id: "worker"})
		e.awaitDelivery("", e.put(3)) // 3 records per partition key
		w.shutdown()

		e.checkDelivery() // only what was sent, in order per partition key
		e.checkNoRedelivery()
	})
}
```

- Wait for a condition with `e.await…`, never for a fixed time. To make something happen at a given
  moment, block a processor with `gates`, or hold back a worker's calls with `w.wire.hold`.
- `w.wire.cutOff()` makes every call of one worker fail; `w.wire.endStreams()` ends its fan-out
  subscriptions.
- A failed test prints the timeline of all record processors and the logs of the workers.

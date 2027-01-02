# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.2] - 2027-01-02

No test uses AWS any more. The library's own code is unchanged.

### Removed

- The tests in `test` that needed an AWS account, `make aws-test`, and running the integration tests on real AWS, which 1.0.1 added. All tests run against an emulator in the test process, without credentials or network access.

### Added

- Integration tests for what only the removed tests covered: lease stealing with `MaxLeasesForWorker`, a fan-out consumer given by its ARN, and the metrics a worker reports.

## [1.0.1] - 2027-01-02

Updates dependencies. The library's own code is unchanged.

### Changed

- Updated the AWS SDK for Go v2 to 1.51.2 (Kinesis client 1.60.3, DynamoDB 1.76.3, CloudWatch 1.79.3), `smithy-go` to 1.32.0 and `prometheus/common` to 0.75.0.
- `make aws-test` runs the integration tests on real AWS, in the region `KCL_TEST_AWS_REGION` names, with streams and lease tables they create and delete. See [test/integration](test/integration/README.md#on-real-aws). Before, it ran the tests in `test`, some of which couldn't pass.

## [1.0.0] - 2026-12-24

See [Migrating to 1.0](README.md#migrating-to-10).

### Changed (breaking)

- **`Worker.Start` and `Worker.Shutdown` take a `context.Context`, and `Shutdown` returns an error.** The context of `Start` bounds the initialization only. When the context of `Shutdown` ends first, everything in progress is cancelled and it returns the context's error; it used to block forever on a stuck record processor. The lease of a shard still being processed then isn't released but expires, so no other worker reads the shard at the same time.
- **Every method of `checkpoint.Checkpointer` takes a context as its first parameter**, and so does `worker.NewRecordProcessorCheckpoint`.
- Looking up the enhanced fan-out consumer fails at once on an error a retry can't fix, such as missing permissions or a stream that doesn't exist. It used to be tried 10 times.
- `config.InitalPositionInStreamToShardIteratorType` is now spelled `InitialPositionInStreamToShardIteratorType`.
- A second `Start` on a running worker returns `ErrAlreadyStarted`. A worker that was shut down, or failed to start, can be started again.
- `DefaultShutdownGraceMillis` is 20000; it was 5000, but nothing used it.

### Added

- **`Worker.Run(ctx)`** starts the worker, consumes until `ctx` is cancelled and shuts down gracefully within `ShutdownGraceMillis` (set with `WithShutdownGraceMillis`, 0 for no limit).
- **`Context` in `InitializationInput`, `ProcessRecordsInput` and `ShutdownInput`**, for the record processor's own I/O. The one of `ProcessRecords` is cancelled when the lease is lost or the shutdown has run out of time, not when a graceful shutdown or a lease-stealing handover begins. The methods of `IRecordProcessor` don't change.
- **`WithStreamARN`** identifies the stream by its ARN, which consuming a stream of another AWS account requires. The AWS SDK then also uses the endpoints `<account>.control-kinesis.<region>.amazonaws.com` and `<account>.data-kinesis.<region>.amazonaws.com`, which matters where outgoing traffic is restricted.

### Fixed

- A shutdown no longer waits for the pause between shard syncs or for a read of the lease table.
- A lease renewal that isn't answered ends when the lease does. The worker went on processing a shard another worker had taken over.
- A CloudWatch `PutMetricData` call takes at most 5 seconds, since it blocks the consumer of the shard whose metrics it sends. When CloudWatch can't be reached, the other shards aren't tried until the next flush.
- Prometheus: a second worker of the same application in a process, or one that is started again, reports to the metrics that are registered already. Its metrics were dropped.
- Redis clients that the library builds observe the deadline of a context.

### Removed

- Configuration that never did anything: `TaskBackoffTimeMillis` with `WithTaskBackoffTimeMillis`, `ValidateSequenceNumberBeforeCheckpointing`, `SkipShardSyncAtWorkerInitializationIfLeasesExist` and `CleanupTerminatedShardsBeforeExpiry`, and the constants with their defaults.
- `checkpoint.ErrShardNotAssigned`, which was never returned.
- `worker.PollingShardConsumer`, `worker.FanOutShardConsumer` and `worker.KinesisSubscriberGetter`, which couldn't be used outside the package.

## [0.10.0] - 2026-12-24

### Upgrade notes

- **`MaxRetryCount` now applies to enhanced fan-out subscriptions too.** The first failed subscription used to end the consumer.
- `make integration-test` runs the new suite, which needs neither AWS nor Docker. The tests against real AWS it used to run are now `make aws-test`.

### Added

- Integration tests (`test/integration`) that run the worker against [stratus](https://github.com/stratus-emulator/stratus), an AWS emulator that runs in the test process, with the DynamoDB and Redis checkpointers: resuming, splits and merges, streams resharded before the application started, failover, lease stealing, enhanced fan-out and KPL records. They run in CI, and a release isn't tagged without them. They are a module of their own, so the library's dependencies don't change.

### Fixed

- **Enhanced fan-out: a slow `ProcessRecords` no longer loses the shard.** The lease was renewed in the same loop that called the record processor, so a batch that took longer than the lease let another worker take the shard while it was still being processed. It is now renewed in its own goroutine, as with polling.
- **Enhanced fan-out: a failed subscription or a broken event stream is retried** with exponential, jittered backoff, up to `MaxRetryCount` times in a row: `ResourceInUseException` (Kinesis refuses a new subscription within 5 seconds of the last one, for example when a shard changes hands), `LimitExceededException`, throttling, and network and server errors. The error a stream ends with is logged; it was ignored.
- **Enhanced fan-out: a stream that ends before its first event no longer releases the shard.** The consumer subscribes again from where it started. With `LATEST`, that is the server's time of the first subscription less a second, so records written in between aren't skipped; up to about two seconds of earlier records may be delivered.
- Enhanced fan-out: a shutdown or a lease-stealing claim cancels `SubscribeToShard` and every wait. Subscriptions to a shard are at least 5 seconds apart, as Kinesis requires.
- Enhanced fan-out: a stream consumer that is still being created, or that another worker is registering at the same time, is waited for without logging errors.
- An event or a response without `MillisBehindLatest` no longer panics the consumer. The metric is left out then.
- **A lease renewal in progress when a consumer stops no longer takes the lease back after its release** (polling). The shard then stayed unread until the lease expired.
- DynamoDB `FetchCheckpoint` sets the shard's lease timeout under its lock.

## [0.9.1] - 2026-12-24

### Upgrade notes

- **With `LATEST`, a child shard without a checkpoint may be read again once after upgrading.** It now starts at `TRIM_HORIZON` when the lease table has a row for one of its ancestors, so a child that was being read but never checkpointed is replayed from its beginning: duplicates, not loss.
- **Record processors must checkpoint `nil` on `TERMINATE`**, as the `Shutdown` docs already say. A child is leased only once each of its parents is stored as `SHARD_END`, or has left the stream.
- **Mixed versions during a rolling upgrade.** Older workers still start child shards too early and delete a trimmed parent's row at once. The guarantees below hold once every worker runs 0.9.1.
- **If an application is still catching up after its very first start on 0.9.0 with `TRIM_HORIZON`, upgrade once all closed shards have been leased.** 0.9.0 could lease a child before its closed parent; such a parent without a row in the lease table is now taken for history if the child has one.

### Fixed

- **Records of a child shard are no longer lost after a split or a merge.** A child without a checkpoint started at `InitialPositionInStream`, `LATEST` by default, so everything written to it before the worker first read it was skipped. With `LATEST`, it now starts at `TRIM_HORIZON` if the application has read one of its ancestors (known as far back as the parent of the oldest listed one). `TRIM_HORIZON` and `AT_TIMESTAMP` are unchanged.
- **A new `LATEST` application on a stream that was resharded earlier doesn't lease the shards that were already closed**, and starts their open children at `LATEST`: their records are history from before it started. It stays history when `InitialPositionInStream` is changed later.
- **A child shard is read only after its parents have been read to the end.** A parent with no checkpoint yet was taken for one deleted by Kinesis, so the child was started at once and records with the same partition key could be processed out of order. After a merge only one of the two parents was waited for; `ShardStatus` gets `AdjacentParentShardId`.
- **No lease is held while waiting for a parent.** The child's consumer held its lease without renewing it, so it expired and another worker could take it, and both could read the shard. The worker now leases a child only when its parents are done, so a worker at `MaxLeasesForWorker` can't be stuck on one either. Children waiting for a parent don't count towards the lease share or hold up lease stealing.
- A parent that left the stream with an unfinished checkpoint (the application was down for longer than the retention period) no longer blocks its children forever.
- The lease row of a shard that has left the stream is kept until its children have a checkpoint, since it is what makes them start at `TRIM_HORIZON`. A removal that fails is retried at the next shard sync; it used to be tried once.
- **With lease stealing, a worker no longer takes a live lease from another one after a long downtime.** When every lease had expired more than `LeaseStealingClaimTimeoutMillis` ago (2 minutes by default), workers starting together took shards from each other that had just been leased, and both read them until the next lease renewal.
- `PrepareCheckpoint` works. It ignored its argument and returned a checkpointer whose `Checkpoint` panicked. The prepared checkpoint is held in memory only, not stored in the lease table as the Java KCL does.
- A checkpoint that couldn't be stored is taken back from memory. A failed `Checkpoint(nil)` on a shard that had never been checkpointed made the worker treat the shard as finished and never lease it again.

### Changed

- `ParentShardPollIntervalMillis` is how often a worker syncs shards and leases while a child shard waits for a parent (with [-50%, +50%] jitter): one `ListShards` call, and one lease read per shard it doesn't consume. When the worker itself finishes the parent, it leases the children at once.
- Overlapping `Checkpoint` calls on one shard wait for each other.

## [0.9.0] - 2026-12-01

### Added

- `checkpoint.ErrClaimedByAnotherWorker`: the error `GetLease` returns when another worker has a live claim on the shard, for `errors.Is`. Its message is still `ErrShardClaimed`, and the worker still recognises a plain error with that message, so custom checkpointers keep working.

### Fixed

- **The polling consumer no longer delays a shutdown or a handover while it retries or idles.** It checked for a shutdown and a failed lease renewal (including a claim) only after a successful read. Its waits between reads were plain sleeps, and its Kinesis calls (`GetRecords`, and `GetShardIterator` when renewing an expired iterator) couldn't be cancelled, including the AWS SDK's own retries of a throttled request. So under sustained throttling a claim went unnoticed: the consumer kept retrying until the retries ran out, then failed with the throttling error and released the lease without calling `Shutdown(ZOMBIE)`, possibly after the lease had expired. A shutdown waited as long. The KMS backoff alone grows to 3.2s with the default `MaxRetryCount` and has no cap. Now the check runs before every read, and a shutdown or a failed renewal ends every wait (throttling, local TPS limit, byte budget, KMS backoff, idle time between reads) and cancels any `GetRecords` or `GetShardIterator` call in progress, the first one included. Only the record processor's own work (`Initialize`, `ProcessRecords`) and calls to the checkpoint store can still delay it. A consumer whose worker is already shutting down when it starts now calls `Shutdown(REQUESTED)` without reading first.
- **A child shard's consumer stops waiting for its parent shard on a shutdown** (polling and fan-out). It polled the parent with a plain sleep (`ParentShardPollIntervalMillis`, 10s by default) until the parent was finished, so a shutdown waited for it.
- **`MaxRecords` is capped at the Kinesis maximum (10000) when it is converted to the `GetRecords` limit**, and a value below 1 falls back to the default (10000). `WithMaxRecords` already rejects such values, but a value set on the field directly could overflow the `int32` (gosec G115); the 0.2.1 fix only covered `WithMaxRecords`.

## [0.8.0] - 2026-11-30

### Upgrade notes

- **`RecordProcessor.Shutdown` is now called with `ZOMBIE`** when another worker claims the shard (lease stealing). Before, the processor got no `Shutdown` call at all on a handover. The lease is still held at that point, so the processor may checkpoint what it has processed; the `ZOMBIE` docs no longer say not to. A processor that only checkpoints on `TERMINATE` keeps its current behaviour. **Pass the last processed sequence number, not `nil`:** `Checkpoint(nil)` marks the shard fully processed (`SHARD_END`), so it would never be read again. A processor that checkpoints `nil` on every shutdown must now limit that to `TERMINATE`.
- **Checkpoint promptly in `Shutdown(ZOMBIE)`; once another worker has the lease, a checkpoint is refused.** The lease is no longer renewed once the shard is claimed, so it is held only until it expires: about `FailoverTimeMillis - LeaseRefreshWaitTime` (7.5s with defaults) after the failed renewal, minus the time the consumer takes to finish its current batch. A checkpoint made after another worker has taken the lease fails with `ErrLeaseNotAcquired`, with both checkpointers (see the Redis change below), so it can't overwrite the new owner's progress. One made after the lease has expired but before anyone has taken it is still written, which is safe: the new owner's acquisition is conditional on the stored checkpoint. `Shutdown(ZOMBIE)` is called even when the claim is noticed after the lease has expired, so the processor can always release its resources.
- **Redis `CheckpointSequence` only writes while this worker holds the lease**, like the DynamoDB one since 0.6.4. It used to `HSET` the checkpoint together with the in-memory lease owner and timeout unconditionally, so a worker that had lost the shard could write its checkpoint over the new owner's and put itself back as the owner. It now runs a script that checks `AssignedTo` and writes only `Checkpoint` (and `ParentShardId`); a worker that isn't the owner gets `ErrLeaseNotAcquired`. Callers that treated every `CheckpointSequence` error as fatal should handle `ErrLeaseNotAcquired` like with DynamoDB.
- **Mixed versions during a rolling upgrade.** The handover guarantees hold once every worker runs 0.8.0. Until then, a 0.7.x worker that leases a shard can still write back the older checkpoint it read before (both checkpointers), a 0.7.x Redis worker still checkpoints unconditionally, and a 0.7.x owner doesn't call `Shutdown(ZOMBIE)` on a handover. Nothing is worse than with 0.7.x alone.
- The `REQUESTED` and `ShutdownReason` docs no longer say not to checkpoint on shutdown or failover. `REQUESTED` already said it is the processor's "final chance to checkpoint"; the `Shutdown` docs now agree with it.

### Changed

- **A claimed shard is handed over gracefully** ([#26](https://github.com/ODudek/go-kcl/issues/26)). When a lease renewal fails because another worker has claimed the shard, both consumers now stop reading, call `Shutdown(ZOMBIE)` while the lease is still valid, then release the lease. The claimer takes the shard on its next `acquireLeases` pass and starts from the owner's latest checkpoint, instead of reprocessing from an older one. Before, the consumer just stopped and released the lease without telling the processor.
- **Acquiring a lease no longer writes back an older checkpoint** (DynamoDB and Redis). `acquireLeases` reads every free shard's checkpoint before it leases any, and `GetLease` wrote that in-memory checkpoint into the lease item. A checkpoint the previous owner made in between, such as its last one before handing the shard over, was overwritten and the shard read again from the older one. On acquisition `GetLease` now keeps the stored checkpoint: DynamoDB writes the one it has just read, conditional on it still being stored, and the Redis script keeps an existing one.
- **A lease renewal no longer writes the checkpoint** (DynamoDB and Redis). It wrote the in-memory checkpoint it had read before, so a checkpoint the record processor made while the renewal was in flight (polling renews in its own goroutine) could be rolled back in the table, and the next owner then read part of the shard again. A DynamoDB renewal is now an `UpdateItem` of the lease timeout, conditional on the lease being unchanged; the Redis script no longer sets the checkpoint on a renewal. Only the record processor writes it while the shard is leased.
- **A DynamoDB renewal no longer loses a claim placed while it is in flight.** It rewrote the whole lease item, so a claim placed between its read and its write was dropped and the claimer had to claim again. The `UpdateItem` leaves it in place, so the owner sees it on its next renewal.
- **A shard claimed before its first checkpoint can be taken over** (DynamoDB). `ClaimShard` stored an empty `Checkpoint` on such a shard, which the claimer's acquisition then refused, so the shard stayed unread until the claim expired. A claim no longer stores an empty checkpoint, and an acquisition treats an empty one like a missing one, so shards claimed by an older version are taken over too.
- **The fan-out consumer notices a claim within `LeaseRefreshWaitTime`.** With lease stealing enabled it now renews its lease every `LeaseRefreshWaitTime` (2.5s by default), like the polling consumer, instead of only `LeaseRefreshPeriodMillis` before the lease expires (5s with defaults, more with a longer `FailoverTimeMillis`). Without lease stealing the schedule is unchanged. Renewals happen about twice as often with defaults (every 2.5s instead of every ~5s); with DynamoDB each one is a `GetItem` and a conditional `UpdateItem`.
- **Losing a shard to a claim is no longer logged as an error.** The polling consumer logged the failed renewal with `Errorf` and returned it from `getRecords`, so the worker logged `Error in getRecords` too; the fan-out consumer did the same. It is now an info line and `getRecords` returns nil. `acquireLeases` no longer logs `Cannot get lease` at error level for a claimed shard either: a Redis release keeps the lease timeout, so the previous owner tried the shard again on its next pass.
- **Redis `GetLease` compares lease timeouts as times, not strings.** The script compared the RFC3339Nano timestamps as strings, but RFC3339Nano drops trailing zeros from the fraction, so a timeout on an exact second (`…:00Z`) sorted after a later one (`…:00.1Z`). An expired lease could then look held, or a held lease expired, for up to that second. The script now pads the fraction to 9 digits before comparing; stored timestamps keep their format, so workers on older versions are unaffected.
- The Redis `GetLease` and checkpoint scripts are now tested against a real Redis server, [miniredis](https://github.com/alicebob/miniredis), a test-only dependency; the other Redis tests mock the script runner. The DynamoDB test mock now rejects what DynamoDB rejects in expression values (an empty map, a missing or an unused value).

## [0.7.1] - 2026-11-30

### Fixed

- `TestRebalance_TriesAnotherShardWhenAClaimIsLost` no longer fails about half the time. `rebalance()` picks shards at random, so the test's lost claim on `s1` was tried in only about half the runs; when it wasn't, the test expected 3 claims instead of the correct 4. The test now repeats the scenario until `s1` is tried and checks each run. No library code changes.

## [0.7.0] - 2026-11-30

### Upgrade notes

- **`MaxLeasesToStealAtOneTime` now defaults to 0** (no cap beyond the worker's share) and is actually read. Set it to 1, with `WithMaxLeasesToStealAtOneTime(1)` or directly, to keep a single claim in flight at a time, which was the old setting's intent.
- **DynamoDB `ClaimShard` returns `ErrLeaseNotAcquired`** when its condition fails, instead of the raw `ConditionalCheckFailedException`. Callers that check for `ConditionalCheckFailedException` themselves should check for `ErrLeaseNotAcquired` instead.

### Added

- `WithMaxLeasesToStealAtOneTime(n)` builder. It accepts 0 and rejects negative values.

### Changed

- **Lease stealing claims a worker's whole share in one pass** ([#25](https://github.com/ODudek/go-kcl/issues/25)). `rebalance()` was meant to keep one steal in flight, but its guard reset itself, so a joining worker placed a claim every one or two `eventLoop` iterations without counting the claims already pending. It could claim more shards than it was short of; `acquireLeases` stopped at its target and left the extra ones, whose claim still blocked the owner's renewal, so those shards went unread until the claim expired (up to `LeaseStealingClaimTimeoutMillis`, 120s by default). Now `rebalance()`:
  - claims `floor(open shards / active workers)`, capped at `MaxLeasesForWorker`, minus the shards it consumes and its live pending claims (its own, not expired, on shards it doesn't consume yet). Rounding down keeps workers from taking shards from each other when the shards don't divide evenly; `acquireLeases` keeps rounding up, so it always takes the shards claimed here;
  - takes each claim from the worker furthest above that share, recomputed after every claim, and never takes a worker below it. Shards another worker has already claimed are left alone;
  - skips a shard whose claim fails because the lease changed meanwhile, and claims another one instead. The lost shard is still counted as leaving its owner, so a pass never takes the owner below its share.

  `shardStealInProgress` is gone; the state is the in-memory `ClaimRequest`. `rebalance()` no longer calls `ListShards` a second time per iteration.
- **`MaxLeasesToStealAtOneTime` is now read**: it caps the claims in flight, pending ones included. Its default changes from 1 to **0**, meaning no cap beyond the share. Set it to 1 to keep a single claim in flight at a time.
- While this worker has a claim pending, `eventLoop` waits `LeaseAcquisitionIntervalMillis` instead of `ShardSyncIntervalMillis` before its next iteration, so a shard is taken within about 2s of its owner releasing it rather than after a full shard sync interval (60s by default). This also holds when a shard sync fails. The cost: while a claim is pending, each iteration calls `ListShards` once and `GetItem` once per shard this worker doesn't own, about every 2s, for up to the lease timeout plus `LeaseStealingClaimTimeoutMillis`. Kinesis rate-limits `ListShards` per stream, so this matters with many workers on one stream.
- `leaseShare()` and `rebalance()` count active workers through the same helper: an owner counts while its lease hasn't expired. Before, the claiming side also counted owners with expired leases.
- `syncLeases` (DynamoDB and Redis), which `ListActiveWorkers` and so `rebalance()` read, now also refreshes the in-memory `ClaimRequest` from the table, like `FetchCheckpoint`, so pending claims are counted from the same view the claims are placed from.
- DynamoDB `ClaimShard` returns `ErrLeaseNotAcquired` when its condition fails (the lease changed since it was read), as the Redis checkpointer already did, instead of the raw `ConditionalCheckFailedException`. `rebalance()` relies on it to tell a lost claim from a real error; callers that check for `ConditionalCheckFailedException` themselves should check for `ErrLeaseNotAcquired` instead.

## [0.6.5] - 2026-11-27

### Fixed

- The in-memory `ShardStatus.ClaimRequest` now follows the lease row ([#25](https://github.com/ODudek/go-kcl/issues/25)). Nothing set it before: `FetchCheckpoint` didn't read it and `ClaimShard` didn't record it, so the worker never saw a pending claim, neither its own nor another worker's. Now:
  - `FetchCheckpoint` (DynamoDB and Redis) reads `ClaimRequest` into the shard, and clears it when the row has none, so a checkpoint, an expired claim or a completed steal doesn't leave a stale value behind;
  - `ClaimShard` (both) sets it on the shard after a successful claim;
  - `GetLease` (both) clears it after a successful lease, since the row loses `ClaimRequest` then and `acquireLeases` doesn't fetch shards this worker owns.

  `ShardStatus` gets `GetClaimRequest` / `SetClaimRequest`, and the worker reads the claim through them.
- With lease stealing enabled, `acquireLeases` no longer tries to lease a shard another worker has a live claim on, and no longer logs that attempt as an error. `GetLease` already refused it with `ErrShardClaimed`, so nothing changes in the lease table; but `acquireLeases` never saw the claim, made a read and a conditional write that were bound to fail, and logged `Cannot get lease` at error level on every iteration (`ErrShardClaimed` isn't an `ErrLeaseNotAcquired`). It now skips the shard, which is the steal path `acquireLeases` was written for. The `rebalance()` steal guard also starts to see this worker's own claims, so it places new claims somewhat less often until the claiming side is reworked (#25).
- `TestRandomNum` no longer fails about 2% of the time. It used the current second as the string length, so at second 0 both strings were empty and at second 1 one-letter strings often matched; it now uses a fixed length of 32.

## [0.6.4] - 2026-11-27

### Fixed

- A checkpoint no longer cancels another worker's pending lease steal ([#26](https://github.com/ODudek/go-kcl/issues/26)). The DynamoDB `CheckpointSequence` wrote the whole lease item with an unconditional `PutItem` that did not include `ClaimRequest`, so every checkpoint the owner made while a claim was pending deleted the claim, and the steal had to start over. `CheckpointSequence` is now a conditional `UpdateItem` that only sets `Checkpoint` (and `ParentShardId`); `ClaimRequest`, `AssignedTo` and `LeaseTimeout` are left as they are. This is what the claiming side ([#25](https://github.com/ODudek/go-kcl/issues/25)) and a graceful owner handover (the rest of [#26](https://github.com/ODudek/go-kcl/issues/26)) need to rely on the claim staying in place. The Redis checkpointer already kept it.
- A worker that has lost a shard can no longer overwrite the new owner's checkpoint. The update is conditional on `AssignedTo` still being this worker; otherwise `CheckpointSequence` returns `ErrLeaseNotAcquired` and writes nothing. Before, the unconditional `PutItem` replaced the new owner's checkpoint and put the old worker back as the owner.

## [0.6.3] - 2026-11-25

### Fixed

- Shards a worker released on shutdown no longer stay unread until its old lease timeout passes ([#19](https://github.com/ODudek/go-kcl/issues/19)). The DynamoDB `RemoveLeaseOwner` removed `AssignedTo` but left `LeaseTimeout` in the future. The other workers kept the departed worker as the cached owner (`FetchCheckpoint` and `syncLeases` do not clear an owner that is missing from the row) and, with the timeout still in the future, `leaseShare` counted it as an active worker. Their fair share stayed too small, so the released shards were left free for up to `FailoverTimeMillis`. `RemoveLeaseOwner` now removes the owner and sets `LeaseTimeout` to the release time in one update; the condition is unchanged, so only this worker's own lease is released. No change to the lease table schema, and workers on 0.6.2 and 0.6.3 can share a table.

## [0.6.2] - 2026-11-23

### Fixed

- `DynamoCheckpoint.Init` no longer fails a worker that starts together with others on a new lease table ([#20](https://github.com/ODudek/go-kcl/issues/20)). All of them saw the table missing and called `CreateTable`; the ones that lost got `ResourceInUseException`, and `Worker.Start` returned it. That error now means another worker created the table, and `Init` carries on.
- `Init` no longer takes every `DescribeTable` error for a missing table. Only `ResourceNotFoundException` means missing; any other error (a timeout, throttling, a missing permission) is returned, wrapped with the table name. Before, it was dropped and the worker called `CreateTable`, which failed with a misleading `ResourceInUseException: Table already exists`.

### Changed

- `Init` waits until the lease table is `ACTIVE` (at most 2 minutes) after creating it, or when it finds it `CREATING`, so the first lease reads and writes do not race the table's creation. An existing table in any other state, such as `ACTIVE` or `UPDATING`, is used as before, with one `DescribeTable` call.

## [0.6.1] - 2026-10-27

### Changed

- CI: `actions/checkout` v6 → v7, `actions/setup-go` v6 → v7, `securego/gosec` v2.22.11 → v2.30.0 (from Dependabot, [#15](https://github.com/ODudek/go-kcl/pull/15)). No change to the library.

## [0.6.0] - 2026-10-27

Trims the dependencies the library linked into every application ([#12](https://github.com/ODudek/go-kcl/issues/12)). A polling consumer with the Redis checkpointer and an injected logger and Kinesis client no longer links `logrus`, `lumberjack`, `kinesis-aggregation`, `github.com/golang/protobuf`, the DynamoDB client, `aws-sdk-go-v2/config` and its credential chain, or `google/uuid`. See "Migrating to 0.6" in the README.

### Fixed

- `renewLease` logged through the global logrus logger, so its lines (`Refreshing lease…`, `Error in refreshing lease…`) bypassed the configured logger's format, level and fields. It now uses `kclConfig.Logger`.
- One malformed KPL aggregated record no longer drops its whole batch. The old deaggregator returned nothing for the batch when any record failed to parse, `ProcessRecords` was not called, and the next checkpoint skipped up to `MaxRecords` records, valid ones included. Each Kinesis record is now deaggregated on its own; a malformed one is passed to the processor unchanged and logged at error level.
- A malformed KPL aggregated record whose partition key index is out of range no longer panics the shard consumer (and the process).
- The default worker ID is a random version 4 UUID; the version 1 UUID it replaces embedded the host's MAC address.
- `Panicf` of the zap adapter called `Fatalf` (exiting the process); it panics.
- Two "max retry count" errors in the polling consumer were logged with an unformatted `message` string.

### Changed

- **Breaking:** `Worker.Start` requires a Kinesis client (`WithKinesis`) and a checkpointer (`WithCheckpointer`), and returns `ErrNoKinesisClient` / `ErrNoCheckpointer` without them. It no longer builds a default Kinesis client and DynamoDB checkpointer (which called `log.Fatalf` when the AWS config failed to load).
- **Breaking:** `DynamoCheckpoint` moves from `clientlibrary/checkpoint` to `clientlibrary/checkpoint/dynamodb`. `Init` returns `ErrNoDynamoDBClient` when no client was set with `WithDynamoDB` instead of building one.
- **Breaking:** the `logger` package holds only the `Logger` interface, `Fields`, `NewSlogLogger` and `GetDefaultLogger`, whose default is now `log/slog` (`slog.Default()`, looked up at each call). Zap is the only third-party logger with an adapter, `logger/zap`, which wraps an already configured logger: `NewZapLoggerWithConfig`, `logger.Configuration` and the level constants are removed. The logrus (`NewLogrusLogger`, `NewLogrusLoggerWithConfig`) and zerolog (`logger/zerolog`) adapters are removed; implement `logger.Logger` to use another logger. Log files are left to the application, so `lumberjack` is gone.
- **Breaking:** Go 1.26 is required. Dependency floors are raised to current releases (aws-sdk-go-v2 1.47, client_golang 1.25, zap 1.28, go-redis 9.23, protobuf 1.36). With the DynamoDB client past 1.36, credentials that carry an account ID make DynamoDB requests go to `<account-id>.ddb.<region>.amazonaws.com`; allow that host in egress filters or set `AWS_ACCOUNT_ID_ENDPOINT_MODE=disabled`.
- A malformed KPL aggregated record reaches `ProcessRecords` with its raw `Data`, starting with the KPL magic `F3 89 9A C2`; a processor that returns an error for it keeps the shard retrying that batch, so skip such records.
- KPL deaggregation is implemented in-repo on `google.golang.org/protobuf/encoding/protowire`, replacing `github.com/awslabs/kinesis-aggregation`.

### Added

- `clientlibrary/awsclients`: `NewKinesisClient` and `NewDynamoDBClient` build clients from the KCL configuration (region, credentials, endpoint) on the AWS SDK's default chain, with the same retryer as before and `BaseEndpoint` instead of the deprecated `EndpointResolverWithOptions`. Optional: only applications that import it link `aws-sdk-go-v2/config`.
- `logger.NewSlogLogger` adapts a `*slog.Logger`; records carry the caller's source location, and fields added to the default logger follow a later `slog.SetDefault`.
- CI runs `govulncheck`; Dependabot proposes weekly grouped updates of Go modules and GitHub Actions.

## [0.5.1] - 2026-10-27

### Fixed

- A worker no longer stops consuming a shard for good after a short outage of the checkpoint store ([#11](https://github.com/ODudek/go-kcl/issues/11)). When a shard consumer exited and `RemoveLeaseOwner` failed, the store kept this worker as the lease owner; the next `FetchCheckpoint` or Redis lease sync copied that owner back into memory, and the worker skipped the shard as its own although no consumer read it, until a restart. The worker now tracks the shards its consumers read and leases every other shard again, including one whose stale lease names this worker. Redis `FetchCheckpoint` and `syncLeases` no longer make this worker an owner in memory; only `GetLease` does.
- A failed lease renewal no longer stops the shard consumer while the lease is still held: transient errors (e.g. a Redis timeout) are retried every `LeaseRefreshWaitTime` until the lease would expire before the next attempt. A lease taken or claimed by another worker still stops the consumer at once. Before, one timeout released the lease and the shard was read again from its last checkpoint.
- A failed `RemoveLeaseOwner` is logged at warn level instead of debug, unless another worker holds the lease by then.

## [0.5.0] - 2026-10-13

### Fixed

- A starting worker leases its first shard and starts reading immediately. 0.4.2 synced the shard list on startup but still slept a jittered `ShardSyncIntervalMillis` (30–90 s at the default 60 s) before the first lease, so consumption still began about a minute after start. The first `eventLoop` iteration now runs without waiting.
- A worker takes its whole fair share of free shards in one iteration, `ceil(open shards / active workers)` capped at `MaxLeasesForWorker`, instead of one shard per `ShardSyncIntervalMillis`. Before, shard k of a worker started only after about k × 60 s, so adding shards or workers did not speed consumption up. A worker counts as active while it holds an unexpired lease. Shards are visited in random order, so workers starting together spread over them, and `rebalance` evens out the rest.
- `rebalance` no longer fails with `Error in rebalance: AssignedToNotFoundForShard` whenever any shard is free (after a deploy, or while another worker's fresh lease has no checkpoint yet). Free shards are left to the normal lease path and stealing is skipped quietly at debug level. Before, this error aborted every rebalance while a shard looked free, so an uneven spread could persist for minutes.
- `FetchCheckpoint` (DynamoDB and Redis) reads the lease owner and timeout even when the shard has no checkpoint yet, so a shard another worker just leased no longer looks free. Redis `syncLeases` clears another worker's owner that Redis no longer holds (a lease released on shutdown), so a gone worker no longer counts as active. This worker's own leases are never cleared by a sync; their shard consumer renews them.

### Added

- `LeaseAcquisitionIntervalMillis` (`WithLeaseAcquisitionIntervalMillis`, default 2000): after an iteration that acquired a lease, the next shard sync runs after this jittered interval instead of the full `ShardSyncIntervalMillis`. This picks up within seconds the shards that were contended or released meanwhile (a lease another worker raced for, a stolen or child shard).

### Changed

- `ListActiveWorkers` (DynamoDB and Redis) skips unassigned shards instead of returning `ErrShardNotAssigned`, which is deprecated and no longer returned.

## [0.4.2] - 2026-05-20

### Fixed

- `Worker.eventLoop` now performs the first shard sync immediately on startup, before entering the jittered `ShardSyncIntervalMillis` loop. This removes the initial 30-90 second discovery delay with the default 60 second shard sync interval while preserving jitter for subsequent periodic syncs.

## [0.4.1] - 2026-03-26

### Fixed

- `PollingShardConsumer.getRecords` now recovers from `ExpiredIteratorException` by renewing the shard iterator from the last checkpoint instead of terminating the shard consumer. Previously, if `ProcessRecords` took longer than the 5-minute iterator TTL, the consumer would stop processing the shard permanently.

## [0.4.0] - 2026-03-24

### Fixed

- `IRecordProcessor.ProcessRecords` now returns `error` — previously the return value was void, causing go-kcl to silently advance the shard iterator even when the processor failed. Returning an error from `ProcessRecords` now causes the shard consumer to stop advancing the iterator and retry the same batch of records from the last checkpoint.

### Changed

- `commonShardConsumer.processRecords` returns `error` and propagates it to `getRecords`
- `PollingShardConsumer.getRecords` returns error from `processRecords`, triggering shard lease release and retry from checkpoint

## [0.3.0] - 2026-02-11

### Added

- Functional options pattern for Prometheus `MonitoringService` (`NewMonitoringServiceWithOptions`)
- `WithRegistry` option to use an external `*prometheus.Registry` instead of the global default
- `WithRegisterer` option for lower-level registerer injection
- `WithListenAddress`, `WithRegion`, `WithLogger` options
- Graceful HTTP server shutdown in `MonitoringService.Shutdown()`
- HTTP server timeouts (read, idle) for Slowloris protection
- Tolerance for duplicate metric registration (`AlreadyRegisteredError`)
- Prometheus metrics example (`examples/prometheus-metrics/`)

## [0.2.1] - 2026-02-11

### Fixed

- Integer overflow in MaxRecords int to int32 conversion (polling-shard-consumer.go)

## [0.2.0] - 2026-02-11

### Added

- Redis-backed checkpointer as an alternative to DynamoDB
- Changelog version bump check in GitHub Actions CI

## [0.1.0] - 2026-02-11

### Changed

- Fork from vmware/vmware-go-kcl-v2
- Update module path to github.com/ODudek/go-kcl
- Bump minimum Go version to 1.21
- Upgrade AWS SDK and dependencies
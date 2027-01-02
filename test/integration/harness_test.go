// Package integration runs the real Worker against stratus, an AWS emulator
// that lives in the test process, and miniredis. See README.md.
package integration

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/schemas"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/aws/smithy-go/transport/http/protocol/awsjson"
	"github.com/redis/go-redis/v9"
	"github.com/stratus-emulator/stratus/stratustest"

	"github.com/ODudek/go-kcl/clientlibrary/awsclients"
	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	dynamochk "github.com/ODudek/go-kcl/clientlibrary/checkpoint/dynamodb"
	redischk "github.com/ODudek/go-kcl/clientlibrary/checkpoint/redis"
	"github.com/ODudek/go-kcl/clientlibrary/config"
	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
	"github.com/ODudek/go-kcl/clientlibrary/worker"
	"github.com/ODudek/go-kcl/logger"
)

// patience is how long a condition may take to become true. It is far more
// than any takes when the library works, so a slow machine does not fail a
// test; a test that fails takes this long. AWS needs up to a minute to create
// or reshard a stream.
var patience = func() time.Duration {
	if onAWS() {
		return 3 * time.Minute
	}
	return 20 * time.Second
}()

var testCredentials = credentials.NewStaticCredentialsProvider("test", "test", "")

// setup is how the workers of a test keep their leases and read the stream.
type setup struct {
	redis  bool // checkpoint to Redis instead of DynamoDB
	fanOut bool // read with enhanced fan-out instead of polling
}

func (s setup) String() string {
	store, reads := "dynamodb", "polling"
	if s.redis {
		store = "redis"
	}
	if s.fanOut {
		reads = "fan-out"
	}
	return store + "/" + reads
}

var (
	dynamoPolling = setup{}
	redisPolling  = setup{redis: true}
	dynamoFanOut  = setup{fanOut: true}
	redisFanOut   = setup{redis: true, fanOut: true}

	polling = []setup{dynamoPolling, redisPolling}
	fanOut  = []setup{dynamoFanOut, redisFanOut}
	all     = []setup{dynamoPolling, redisPolling, dynamoFanOut, redisFanOut}
)

// forEach runs a test once per setup, in parallel.
func forEach(t *testing.T, setups []setup, test func(t *testing.T, s setup)) {
	t.Helper()
	if onAWS() {
		setups = awsSetups(setups)
	}
	for _, s := range setups {
		t.Run(s.String(), func(t *testing.T) {
			t.Parallel()
			test(t, s)
		})
	}
}

// env is what one test runs in: an emulator of its own (or AWS) with one
// stream, the producer that writes to it, and the timeline of its workers'
// processors.
type env struct {
	t     *testing.T
	setup setup
	srv   *stratustest.Server // nil on AWS
	redis *miniredis.Miniredis

	region, stream, app string

	kc  *kinesis.Client // the test's own client, never held back or cut off
	rec *recorder

	observer chk.Checkpointer // reads the leases, for the test itself

	sent []record
	next map[string]int // per key, the number of its next record
}

func newEnv(t *testing.T, s setup, shards int) *env {
	t.Helper()
	e := &env{t: t, setup: s, rec: &recorder{}, next: map[string]int{}}
	if s.redis {
		e.redis = miniredis.RunT(t)
	}
	if onAWS() {
		e.useAWS()
	} else {
		e.region, e.stream, e.app = stratustest.Region, "orders", "orders-app"
		e.srv = stratustest.Start(t)
		e.kc = kinesis.New(kinesis.Options{
			Region:       e.region,
			BaseEndpoint: aws.String(e.srv.URL),
			Credentials:  testCredentials,
		})
	}
	if _, err := e.kc.CreateStream(t.Context(), &kinesis.CreateStreamInput{
		StreamName: aws.String(e.stream),
		ShardCount: aws.Int32(int32(shards)),
	}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	e.awaitActive()
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("timeline of the record processors:\n%s", e.rec)
		}
	})
	return e
}

// ---- workers ----

// kclWorker is a running Worker and the wire its calls go over.
type kclWorker struct {
	*worker.Worker
	t    *testing.T
	id   string
	wire *wire
	once sync.Once
}

type workerOptions struct {
	id        string
	position  config.InitialPositionInStream // TRIM_HORIZON when unset
	config    func(*config.KinesisClientLibConfiguration)
	processor processorOptions
}

// newConfig is a KCL configuration with intervals short enough for a test.
// The lease lasts long enough (10s, the default) that a slow machine does not
// lose one by accident: a test about losing leases shortens it.
func (e *env) newConfig(id string) *config.KinesisClientLibConfiguration {
	cfg := config.NewKinesisClientLibConfig(e.app, e.stream, e.region, id)
	if e.srv != nil {
		cfg = config.NewKinesisClientLibConfigWithCredential(e.app, e.stream, e.region, id, testCredentials).
			WithKinesisEndpoint(e.srv.URL).
			WithDynamoDBEndpoint(e.srv.URL)
	}
	cfg.WithInitialPositionInStream(config.TRIM_HORIZON).
		WithShardSyncIntervalMillis(400).
		WithLeaseAcquisitionIntervalMillis(200).
		WithIdleTimeBetweenReadsInMillis(250). // more would exceed the 5 reads per second the consumer allows itself
		WithEnhancedFanOutConsumer(e.setup.fanOut)
	cfg.ParentShardPollIntervalMillis = 100
	return cfg
}

// shortLease makes a lease expire a few seconds after its owner stops
// renewing it.
func shortLease(cfg *config.KinesisClientLibConfiguration) {
	cfg.WithFailoverTimeMillis(2500).
		WithLeaseRefreshPeriodMillis(1500).
		WithLeaseRefreshWaitTime(500)
}

// checkpointer builds the library's checkpointer for cfg; w, if not nil,
// carries its calls.
func (e *env) checkpointer(cfg *config.KinesisClientLibConfiguration, w *wire) chk.Checkpointer {
	e.t.Helper()
	if e.setup.redis {
		client := redis.NewClient(&redis.Options{Addr: e.redis.Addr()})
		if w != nil {
			client.AddHook(w)
		}
		e.t.Cleanup(func() { _ = client.Close() })
		return redischk.NewRedisCheckpoint(cfg, redischk.RedisConfig{}).WithRedisClient(client, client)
	}
	client, err := awsclients.NewDynamoDBClient(e.t.Context(), cfg)
	if err != nil {
		e.t.Fatal(err)
	}
	if w != nil {
		client = dynamodb.New(client.Options(), func(o *dynamodb.Options) { o.HTTPClient = &http.Client{Transport: w} })
	}
	return dynamochk.NewDynamoCheckpoint(cfg).WithDynamoDB(client)
}

// startWorker starts a worker the way an application does. It is shut down
// when the test ends, if the test does not do that itself.
func (e *env) startWorker(o workerOptions) *kclWorker {
	e.t.Helper()
	w := e.newWorker(o)
	if err := w.Start(e.t.Context()); err != nil {
		e.t.Fatalf("start worker %s: %v", o.id, err)
	}
	return w
}

// newWorker is startWorker without the start.
func (e *env) newWorker(o workerOptions) *kclWorker {
	t := e.t
	t.Helper()
	logs := &logBuffer{}
	cfg := e.newConfig(o.id).WithLogger(logs.logger())
	if o.position != 0 {
		cfg.WithInitialPositionInStream(o.position)
	}
	if o.config != nil {
		o.config(cfg)
	}

	w := newWire()
	client, err := awsclients.NewKinesisClient(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	client = kinesis.New(client.Options(), func(o *kinesis.Options) {
		o.HTTPClient = &http.Client{Transport: w}
		o.Protocol = unsharedDecoder{o.Protocol}
	})

	kw := &kclWorker{t: t, id: o.id, wire: w, Worker: worker.NewWorker(
		&processorFactory{worker: o.id, rec: e.rec, opts: o.processor}, cfg).
		WithKinesis(client).
		WithCheckpointer(e.checkpointer(cfg, w)),
	}
	t.Cleanup(func() {
		w.releaseAll()
		kw.shutdown()
		w.base.CloseIdleConnections()
		if t.Failed() {
			t.Logf("log of worker %s:\n%s", o.id, logs)
		}
	})
	return kw
}

// unsharedDecoder decodes every event stream message with a decoder of its
// own. The AWS SDK for Go v2 (up to at least service/kinesis v1.60.0) shares
// one, without a lock, between all the streams a client has open. That is a
// data race whenever a fan-out worker reads two shards, though a harmless one:
// the shared fields never change what is decoded. The race detector fails
// whichever test runs at that moment, so it would hide what the tests are
// about. Remove this once the SDK is fixed.
type unsharedDecoder struct{ smithyhttp.ClientProtocol }

func (unsharedDecoder) DeserializeEventMessage(schema *smithy.Schema, types *smithy.TypeRegistry, r io.Reader) (smithy.Deserializable, error) {
	return awsjson.New11(schemas.Kinesis_20131202).DeserializeEventMessage(schema, types, r)
}

func (unsharedDecoder) DeserializeInitialResponse(schema *smithy.Schema, r io.Reader, out smithy.Deserializable) error {
	return awsjson.New11(schemas.Kinesis_20131202).DeserializeInitialResponse(schema, r, out)
}

// shutdown shuts the worker down gracefully and waits until it has.
func (w *kclWorker) shutdown() {
	w.t.Helper()
	w.once.Do(func() {
		// Not the context of the test, which is done when its cleanups run.
		ctx, cancel := context.WithTimeout(context.Background(), patience)
		defer cancel()
		if err := w.Shutdown(ctx); err != nil {
			w.t.Errorf("worker %s did not shut down within %s: %v", w.id, patience, err)
		}
	})
}

// awaitShardSyncs waits until the worker has listed the shards of the stream
// n more times: long enough to have discovered, and leased, a new shard.
func (e *env) awaitShardSyncs(w *kclWorker, n int) {
	e.t.Helper()
	want := w.wire.count("ListShards") + n
	e.await(fmt.Sprintf("worker %s to sync its shards %d times", w.id, n), func() bool { return w.wire.count("ListShards") >= want })
}

// leaseOwners reads who holds the lease of every open shard, "" for nobody.
func (e *env) leaseOwners() map[string]string {
	e.t.Helper()
	if e.observer == nil {
		e.observer = e.checkpointer(e.newConfig("observer"), nil)
	}
	owners := map[string]string{}
	for _, id := range e.openShards() {
		owner, err := e.observer.GetLeaseOwner(e.t.Context(), id)
		if err != nil && err != chk.ErrNoLeaseOwner {
			e.t.Fatalf("GetLeaseOwner(%s): %v", id, err)
		}
		owners[id] = owner
	}
	return owners
}

// logBuffer keeps a worker's log, shown only when its test fails. Set
// KCL_LOG=debug for the debug messages too.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) logger() logger.Logger {
	level := slog.LevelInfo
	if os.Getenv("KCL_LOG") == "debug" {
		level = slog.LevelDebug
	}
	return logger.NewSlogLogger(slog.New(slog.NewTextHandler(b, &slog.HandlerOptions{Level: level})))
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// ---- the stream ----

// partitionKeys are enough keys for every shard the tests make to get some.
var partitionKeys = func() []string {
	keys := make([]string, 16)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%02d", i)
	}
	return keys
}()

// put writes n records per partition key, one at a time, and returns them.
// The data of a record is its key and its number under that key ("k03/7").
// Every open shard gets at least one: a test that asks for records on all of
// them does not pass by accident.
func (e *env) put(n int) []record {
	e.t.Helper()
	first := len(e.sent)
	for range n {
		for _, key := range partitionKeys {
			data := fmt.Sprintf("%s/%d", key, e.next[key])
			e.next[key]++
			e.putData(key, []byte(data), data)
		}
	}
	batch := e.sent[first:]
	for _, id := range e.openShards() {
		if !slices.ContainsFunc(batch, func(r record) bool { return r.shard == id }) {
			e.t.Fatalf("open shard %s got none of the %d records", id, len(batch))
		}
	}
	return batch
}

// putData writes one Kinesis record and expects the processors to be given
// the user records wanted, in that order.
func (e *env) putData(key string, data []byte, wanted ...string) {
	e.t.Helper()
	out, err := e.kc.PutRecord(e.t.Context(), &kinesis.PutRecordInput{
		StreamName: aws.String(e.stream), PartitionKey: aws.String(key), Data: data,
	})
	if err != nil {
		e.t.Fatalf("PutRecord: %v", err)
	}
	for _, w := range wanted {
		e.sent = append(e.sent, record{
			shard: aws.ToString(out.ShardId), sequenceNumber: aws.ToString(out.SequenceNumber), key: key, data: w,
		})
	}
}

// shards lists every shard of the stream, closed ones included, oldest first.
func (e *env) shards() []types.Shard {
	e.t.Helper()
	out, err := e.kc.ListShards(context.WithoutCancel(e.t.Context()), &kinesis.ListShardsInput{StreamName: aws.String(e.stream)})
	if err != nil {
		e.t.Fatalf("ListShards: %v", err)
	}
	slices.SortFunc(out.Shards, func(a, b types.Shard) int { return cmp.Compare(*a.ShardId, *b.ShardId) })
	return out.Shards
}

func (e *env) openShards() []string {
	e.t.Helper()
	var ids []string
	for _, s := range e.shards() {
		if s.SequenceNumberRange.EndingSequenceNumber == nil {
			ids = append(ids, *s.ShardId)
		}
	}
	return ids
}

// split splits an open shard in the middle and returns its two children.
func (e *env) split(shard string) []string {
	e.t.Helper()
	all := e.shards()
	i := slices.IndexFunc(all, func(s types.Shard) bool { return *s.ShardId == shard })
	lo, _ := new(big.Int).SetString(*all[i].HashKeyRange.StartingHashKey, 10)
	hi, _ := new(big.Int).SetString(*all[i].HashKeyRange.EndingHashKey, 10)
	mid := new(big.Int).Add(lo, hi)
	mid.Rsh(mid, 1)
	if _, err := e.kc.SplitShard(e.t.Context(), &kinesis.SplitShardInput{
		StreamName: aws.String(e.stream), ShardToSplit: aws.String(shard), NewStartingHashKey: aws.String(mid.String()),
	}); err != nil {
		e.t.Fatalf("SplitShard: %v", err)
	}
	e.awaitActive()
	return e.childrenOf(shard)
}

// merge merges two adjacent open shards and returns their child, whose parent
// is a and whose adjacent parent is b.
func (e *env) merge(a, b string) []string {
	e.t.Helper()
	if _, err := e.kc.MergeShards(e.t.Context(), &kinesis.MergeShardsInput{
		StreamName: aws.String(e.stream), ShardToMerge: aws.String(a), AdjacentShardToMerge: aws.String(b),
	}); err != nil {
		e.t.Fatalf("MergeShards: %v", err)
	}
	e.awaitActive()
	return e.childrenOf(a)
}

func parentsOf(s types.Shard) []string {
	var ids []string
	for _, p := range []*string{s.ParentShardId, s.AdjacentParentShardId} {
		if p != nil {
			ids = append(ids, *p)
		}
	}
	return ids
}

func (e *env) childrenOf(shard string) []string {
	e.t.Helper()
	var ids []string
	for _, s := range e.shards() {
		if slices.Contains(parentsOf(s), shard) {
			ids = append(ids, *s.ShardId)
		}
	}
	return ids
}

// ---- waiting ----

// await waits until cond holds. It fails the test when it doesn't in time.
func (e *env) await(what string, cond func() bool) {
	e.t.Helper()
	e.awaitNothingMissing(what, func() []string {
		if cond() {
			return nil
		}
		return []string{"(not yet)"}
	})
}

// awaitNothingMissing waits until missing returns nothing. It fails the test,
// naming what is still missing, when something is after a while.
func (e *env) awaitNothingMissing(what string, missing func() []string) {
	e.t.Helper()
	deadline := time.Now().Add(patience)
	for {
		left := missing()
		if len(left) == 0 {
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("waited %s for %s; missing: %s", patience, what, strings.Join(left, " "))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// awaitEvent waits until every shard had an event of the kind.
func (e *env) awaitEvent(kind eventKind, shards []string) {
	e.t.Helper()
	e.awaitNothingMissing(fmt.Sprintf("the processors of %v to be %s", shards, kind), func() []string {
		return slices.DeleteFunc(slices.Clone(shards), func(id string) bool { return e.rec.has(id, kind) })
	})
}

// awaitTerminated waits until every shard was processed to its end.
func (e *env) awaitTerminated(shards ...string) {
	e.t.Helper()
	e.awaitNothingMissing(fmt.Sprintf("shards %v to be processed to their end", shards), func() []string {
		return slices.DeleteFunc(slices.Clone(shards), func(id string) bool { return e.rec.terminated(id) >= 0 })
	})
}

// awaitDelivery waits until the records were delivered to the worker, or to
// any worker when it is "".
func (e *env) awaitDelivery(worker string, records []record) {
	e.t.Helper()
	to := cmp.Or(worker, "a worker")
	e.awaitNothingMissing(fmt.Sprintf("%d records to be delivered to %s", len(records), to), func() []string {
		got := map[string]bool{}
		for _, r := range e.rec.delivered(worker) {
			got[r.data] = true
		}
		var missing []string
		for _, r := range records {
			if !got[r.data] {
				missing = append(missing, r.data+"@"+r.shard)
			}
		}
		return missing
	})
}

// awaitCheckpoint waits until the last batch of every open shard has been
// checkpointed.
func (e *env) awaitCheckpoint() {
	e.t.Helper()
	e.awaitNothingMissing("the open shards to be checkpointed", func() []string {
		last := map[string]eventKind{}
		for _, ev := range e.rec.timeline() {
			last[ev.shard] = ev.kind
		}
		return slices.DeleteFunc(e.openShards(), func(id string) bool { return last[id] == checkpointed })
	})
}

// ---- checking ----

// checkDelivery checks the whole timeline against what was sent: nothing else
// was delivered, and per partition key the records came in order. A record
// may come again, but never before one sent ahead of it has come once.
// Whether everything was delivered is up to awaitDelivery.
func (e *env) checkDelivery() {
	e.t.Helper()
	sent := map[string][]string{}
	for _, r := range e.sent {
		sent[r.key] = append(sent[r.key], r.data)
	}
	seen := map[string]bool{}
	outOfOrder := map[string]bool{} // keys, each reported once
	for _, r := range e.rec.delivered("") {
		position := slices.Index(sent[r.key], r.data)
		if position < 0 {
			e.t.Errorf("record %s of key %s was delivered but never sent", r.data, r.key)
			continue
		}
		seen[r.data] = true
		early := slices.IndexFunc(sent[r.key][:position], func(data string) bool { return !seen[data] })
		if early >= 0 && !outOfOrder[r.key] {
			outOfOrder[r.key] = true
			e.t.Errorf("key %s is out of order: %s was delivered on %s before %s", r.key, r.data, r.shard, sent[r.key][early])
		}
	}
}

// checkNoRedelivery checks that no record was delivered twice.
func (e *env) checkNoRedelivery() {
	e.t.Helper()
	times := map[string]int{}
	for _, r := range e.rec.delivered("") {
		if times[r.data]++; times[r.data] == 2 {
			e.t.Errorf("record %s of %s was delivered more than once", r.data, r.shard)
		}
	}
}

// checkLineage checks that no shard was started before all its parents were
// processed to their end.
func (e *env) checkLineage() {
	e.t.Helper()
	for _, s := range e.shards() {
		started := e.rec.find(func(ev event) bool { return ev.shard == *s.ShardId && ev.kind == initialized })
		if started < 0 {
			continue
		}
		for _, parent := range parentsOf(s) {
			if end := e.rec.terminated(parent); end < 0 || end > started {
				e.t.Errorf("shard %s was started before its parent %s was processed to its end", *s.ShardId, parent)
			}
		}
	}
}

// checkShutdownReasons checks that every processor the worker started was
// shut down, the last time with the reason, or with TERMINATE at the end of
// its shard.
func (e *env) checkShutdownReasons(worker string, reason kcl.ShutdownReason) {
	e.t.Helper()
	last := map[string]event{}
	for _, ev := range e.rec.timeline() {
		if ev.worker == worker && (ev.kind == initialized || ev.kind == shutDown) {
			if ev.kind == initialized && last[ev.shard].kind == initialized {
				e.t.Errorf("worker %s started %s again without shutting its processor down", worker, ev.shard)
			}
			last[ev.shard] = ev
		}
	}
	for shard, ev := range last {
		if ev.kind != shutDown || (ev.reason != reason && ev.reason != kcl.TERMINATE) {
			e.t.Errorf("worker %s: the processor of %s ended with %q, want a shutdown with %s",
				worker, shard, ev.kind, aws.ToString(kcl.ShutdownReasonMessage(reason)))
		}
	}
}

package worker

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ODudek/go-kcl/clientlibrary/config"
)

const (
	testStreamARN   = "arn:aws:kinesis:us-east-1:123456789012:stream/stream"
	testConsumerARN = testStreamARN + "/consumer/app:1"
)

// identifiers is what a request to Kinesis tells about the stream. The fields
// that aren't in the request are nil.
type identifiers struct {
	StreamName, StreamARN, StreamId, NextToken, ConsumerName, ConsumerARN *string
}

// identifierKinesis is a stream of one shard, shard-2, that ListShards returns
// on the second page only, and of one registered consumer. It records the
// identifiers of the requests by operation, in the order they came.
type identifierKinesis struct {
	noConsumer bool // DescribeStreamConsumer doesn't find the consumer

	mu   sync.Mutex
	sent map[string][]identifiers
}

func (k *identifierKinesis) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var in identifiers
	body, err := io.ReadAll(r.Body)
	if err == nil {
		err = json.Unmarshal(body, &in)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	_, operation, _ := strings.Cut(r.Header.Get("X-Amz-Target"), ".")
	k.mu.Lock()
	if k.sent == nil {
		k.sent = map[string][]identifiers{}
	}
	k.sent[operation] = append(k.sent[operation], in)
	k.mu.Unlock()

	type object = map[string]any
	shard := func(id string) object {
		return object{"ShardId": id, "HashKeyRange": object{"StartingHashKey": "0", "EndingHashKey": "1"},
			"SequenceNumberRange": object{"StartingSequenceNumber": "0"}}
	}
	consumer := object{"ConsumerARN": testConsumerARN, "ConsumerName": "app", "ConsumerStatus": "ACTIVE",
		"ConsumerCreationTimestamp": 1, "StreamARN": testStreamARN}
	answer := object{}
	switch operation {
	case "ListShards":
		if in.NextToken == nil {
			answer = object{"Shards": []object{}, "NextToken": "page-2"}
		} else {
			answer = object{"Shards": []object{shard("shard-2")}}
		}
	case "GetShardIterator":
		answer = object{"ShardIterator": "iterator"}
	case "GetRecords":
		answer = object{"Records": []object{}, "MillisBehindLatest": 0, "NextShardIterator": "iterator"}
	case "DescribeStream":
		answer = object{"StreamDescription": object{"StreamARN": testStreamARN}}
	case "DescribeStreamConsumer":
		if k.noConsumer {
			refuse(http.StatusBadRequest, "ResourceNotFoundException")(&streamWriter{w: w, r: r})
			return
		}
		answer = object{"ConsumerDescription": consumer}
	case "RegisterStreamConsumer":
		answer = object{"Consumer": consumer}
	case "SubscribeToShard":
		acceptAndHold(&streamWriter{w: w, r: r})
		return
	}
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	_ = json.NewEncoder(w).Encode(answer)
}

// requests returns the identifiers of the requests received so far. Repeated
// requests of an operation are listed once: how often shards are listed and
// records are read depends on the timing.
func (k *identifierKinesis) requests() map[string][]identifiers {
	k.mu.Lock()
	defer k.mu.Unlock()
	distinct := map[string][]identifiers{}
	for operation, all := range k.sent {
		for _, in := range all {
			seen := false
			for _, other := range distinct[operation] {
				seen = seen || assert.ObjectsAreEqual(other, in)
			}
			if !seen {
				distinct[operation] = append(distinct[operation], in)
			}
		}
	}
	return distinct
}

// Every request a worker sends to Kinesis, from its start until it reads the
// shard, names the stream by its ARN when one is configured and by its name
// otherwise, never by both.
func TestWorker_IdentifiesTheStream(t *testing.T) {
	name, arn, token := new("stream"), new(testStreamARN), new("page-2")
	app, consumerARN := new("app"), new(testConsumerARN)
	pages := func(first identifiers) []identifiers { return []identifiers{first, {NextToken: token}} }
	withARN := func(c *config.KinesisClientLibConfiguration) { c.WithStreamARN(testStreamARN) }
	fanOut := func(c *config.KinesisClientLibConfiguration) { c.WithEnhancedFanOutConsumer(true) }
	fanOutARN := func(c *config.KinesisClientLibConfiguration) { c.WithEnhancedFanOutConsumerARN(testConsumerARN) }

	for title, tc := range map[string]struct {
		configure  []func(*config.KinesisClientLibConfiguration)
		noConsumer bool
		last       string // the operation that reads the shard
		want       map[string][]identifiers
	}{
		"polling by name": {
			last: "GetRecords",
			want: map[string][]identifiers{
				"ListShards":       pages(identifiers{StreamName: name}),
				"GetShardIterator": {{StreamName: name}},
				"GetRecords":       {{}},
			},
		},
		"polling by ARN": {
			configure: []func(*config.KinesisClientLibConfiguration){withARN},
			last:      "GetRecords",
			want: map[string][]identifiers{
				"ListShards":       pages(identifiers{StreamARN: arn}),
				"GetShardIterator": {{StreamARN: arn}},
				"GetRecords":       {{StreamARN: arn}},
			},
		},
		"fan-out by name": {
			configure: []func(*config.KinesisClientLibConfiguration){fanOut},
			last:      "SubscribeToShard",
			want: map[string][]identifiers{
				"DescribeStream":         {{StreamName: name}},
				"DescribeStreamConsumer": {{StreamARN: arn, ConsumerName: app}},
				"ListShards":             pages(identifiers{StreamName: name}),
				"SubscribeToShard":       {{ConsumerARN: consumerARN}},
			},
		},
		"fan-out by ARN": {
			configure: []func(*config.KinesisClientLibConfiguration){fanOut, withARN},
			last:      "SubscribeToShard",
			want: map[string][]identifiers{
				"DescribeStreamConsumer": {{StreamARN: arn, ConsumerName: app}},
				"ListShards":             pages(identifiers{StreamARN: arn}),
				"SubscribeToShard":       {{ConsumerARN: consumerARN}},
			},
		},
		"fan-out by name, registering the consumer": {
			configure:  []func(*config.KinesisClientLibConfiguration){fanOut},
			noConsumer: true,
			last:       "SubscribeToShard",
			want: map[string][]identifiers{
				"DescribeStream":         {{StreamName: name}},
				"DescribeStreamConsumer": {{StreamARN: arn, ConsumerName: app}},
				"RegisterStreamConsumer": {{StreamARN: arn, ConsumerName: app}},
				"ListShards":             pages(identifiers{StreamName: name}),
				"SubscribeToShard":       {{ConsumerARN: consumerARN}},
			},
		},
		"fan-out by ARN, registering the consumer": {
			configure:  []func(*config.KinesisClientLibConfiguration){fanOut, withARN},
			noConsumer: true,
			last:       "SubscribeToShard",
			want: map[string][]identifiers{
				"DescribeStreamConsumer": {{StreamARN: arn, ConsumerName: app}},
				"RegisterStreamConsumer": {{StreamARN: arn, ConsumerName: app}},
				"ListShards":             pages(identifiers{StreamARN: arn}),
				"SubscribeToShard":       {{ConsumerARN: consumerARN}},
			},
		},
		// What consuming a stream of another account takes.
		"fan-out by stream and consumer ARN": {
			configure: []func(*config.KinesisClientLibConfiguration){fanOutARN, withARN},
			last:      "SubscribeToShard",
			want: map[string][]identifiers{
				"ListShards":       pages(identifiers{StreamARN: arn}),
				"SubscribeToShard": {{ConsumerARN: consumerARN}},
			},
		},
	} {
		t.Run(title, func(t *testing.T) {
			k := &identifierKinesis{noConsumer: tc.noConsumer}
			server, client := newKinesisClient(t, k)
			defer server.Close()
			cfg := newTestConfig()
			for _, configure := range tc.configure {
				configure(cfg)
			}
			w := NewWorker(&recordLog{}, cfg).WithKinesis(client).
				WithCheckpointer(redisCheckpointer(t, miniredis.RunT(t), cfg))
			require.NoError(t, w.Start(t.Context()))
			read := assert.Eventually(t, func() bool { return len(k.requests()[tc.last]) > 0 },
				10*time.Second, 5*time.Millisecond, "the shard was never read")
			require.NoError(t, w.Shutdown(t.Context()))

			if read {
				assert.Equal(t, tc.want, k.requests())
			}
		})
	}
}

// labelsMonitor records the stream name the metrics are labelled with.
type labelsMonitor struct {
	behindLatest
	stream string
}

func (m *labelsMonitor) Init(_, streamName, _ string) error {
	m.stream = streamName
	return nil
}

func TestWorker_LabelsMetricsWithTheStreamName(t *testing.T) {
	m := &labelsMonitor{}
	cfg := newTestConfig().WithStreamARN(testStreamARN).WithMonitoringService(m)
	w := NewWorker(nil, cfg).WithKinesis((&fakeStream{}).client()).WithCheckpointer(&fakeCheckpointer{})

	require.NoError(t, w.initialize(t.Context()))

	assert.Equal(t, "stream", m.stream)
}

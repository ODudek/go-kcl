package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream"
	"github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream/eventstreamapi"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	"github.com/ODudek/go-kcl/clientlibrary/config"
	kcl "github.com/ODudek/go-kcl/clientlibrary/interfaces"
	"github.com/ODudek/go-kcl/clientlibrary/metrics"
	par "github.com/ODudek/go-kcl/clientlibrary/partition"
	"github.com/ODudek/go-kcl/logger"
)

const testTimeout = 5 * time.Second

// ---- a Kinesis that speaks SubscribeToShard's event stream protocol ----

// subscribeRequest is a SubscribeToShard request as the server received it.
type subscribeRequest struct {
	ConsumerARN      string
	ShardId          string
	StartingPosition struct {
		Type           string
		SequenceNumber string
		Timestamp      float64
	}
	at time.Time
}

// fanOutKinesis is an HTTP server that answers SubscribeToShard call i
// (counting from 0) with answers[i], and any further one with the last answer.
type fanOutKinesis struct {
	server  *httptest.Server
	client  *kinesis.Client
	answers []func(*streamWriter)

	mu       sync.Mutex
	requests []subscribeRequest
	open     int
}

// streamWriter answers one SubscribeToShard call.
type streamWriter struct {
	w http.ResponseWriter
	r *http.Request
}

// newKinesisClient starts a server with the handler and returns a client of it.
// They speak HTTP/2, like Kinesis.
func newKinesisClient(t *testing.T, handler http.Handler) (*httptest.Server, *kinesis.Client) {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.EnableHTTP2 = true
	server.StartTLS()
	client := kinesis.New(kinesis.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(server.URL),
		Credentials:  credentials.NewStaticCredentialsProvider("id", "secret", ""),
		HTTPClient:   server.Client(),
		// The SDK's retries would only slow the tests down.
		Retryer: aws.NopRetryer{},
	})
	return server, client
}

func newFanOutKinesis(t *testing.T, answers ...func(*streamWriter)) *fanOutKinesis {
	t.Helper()
	k := &fanOutKinesis{answers: answers}
	k.server, k.client = newKinesisClient(t, k)
	t.Cleanup(func() {
		// Every stream has been closed, and no goroutine of the consumer or of
		// the SDK's stream is left.
		assert.Eventually(t, func() bool {
			k.mu.Lock()
			defer k.mu.Unlock()
			return k.open == 0 && !strings.Contains(goroutines(), "FanOutShardConsumer") &&
				!strings.Contains(goroutines(), "EventStream")
		}, testTimeout, time.Millisecond, "a stream or a goroutine was left behind")
		k.server.Close()
	})
	return k
}

func goroutines() string {
	buf := make([]byte, 1<<20)
	return string(buf[:runtime.Stack(buf, true)])
}

func (k *fanOutKinesis) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor != 2 {
		http.Error(w, "not HTTP/2", http.StatusHTTPVersionNotSupported)
		return
	}
	in := subscribeRequest{at: time.Now()}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	k.mu.Lock()
	answer := k.answers[min(len(k.requests), len(k.answers)-1)]
	k.requests = append(k.requests, in)
	k.open++
	k.mu.Unlock()
	defer func() {
		k.mu.Lock()
		k.open--
		k.mu.Unlock()
	}()
	answer(&streamWriter{w: w, r: r})
}

func (k *fanOutKinesis) subscriptions() []subscribeRequest {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]subscribeRequest(nil), k.requests...)
}

func (k *fanOutKinesis) calls() int { return len(k.subscriptions()) }

func (s *streamWriter) send(messageType, name string, payload any) {
	headers := eventstream.Headers{}
	headers.Set(eventstreamapi.MessageTypeHeader, eventstream.StringValue(messageType))
	if messageType == eventstreamapi.ExceptionMessageType {
		headers.Set(eventstreamapi.ExceptionTypeHeader, eventstream.StringValue(name))
	} else {
		headers.Set(eventstreamapi.EventTypeHeader, eventstream.StringValue(name))
	}
	body, err := json.Marshal(payload)
	if err != nil {
		panic(err)
	}
	// The client may be gone; then there is nobody to tell.
	_ = eventstream.NewEncoder().Encode(s.w, eventstream.Message{Headers: headers, Payload: body})
	s.w.(http.Flusher).Flush()
}

// accept opens the event stream.
func (s *streamWriter) accept() {
	s.w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
	s.send(eventstreamapi.EventMessageType, "initial-response", map[string]any{})
}

// event sends one record per sequence number. An empty continuation closes the shard.
func (s *streamWriter) event(continuation string, sequenceNumbers ...string) {
	records := []map[string]any{}
	for _, n := range sequenceNumbers {
		records = append(records, map[string]any{"SequenceNumber": n, "PartitionKey": "k", "Data": []byte("x")})
	}
	payload := map[string]any{"Records": records, "MillisBehindLatest": 0}
	if continuation != "" {
		payload["ContinuationSequenceNumber"] = continuation
	}
	s.send(eventstreamapi.EventMessageType, "SubscribeToShardEvent", payload)
}

// exception ends the stream with a modeled error.
func (s *streamWriter) exception(code string) {
	s.send(eventstreamapi.ExceptionMessageType, code, map[string]any{"message": "scripted"})
}

// hold keeps the call open until the client ends it.
func (s *streamWriter) hold() { <-s.r.Context().Done() }

// refuse fails the call itself.
func refuse(status int, code string) func(*streamWriter) {
	return func(s *streamWriter) {
		s.w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		s.w.WriteHeader(status)
		_ = json.NewEncoder(s.w).Encode(map[string]string{"__type": code, "message": "scripted"})
	}
}

// Answers used by several tests.
var (
	resourceInUse = refuse(http.StatusBadRequest, "ResourceInUseException")
	acceptAndEnd  = func(s *streamWriter) { s.accept() }
	acceptAndHold = func(s *streamWriter) { s.accept(); s.hold() }
	neverAnswer   = func(s *streamWriter) { s.hold() }
	closeShard    = func(s *streamWriter) { s.accept(); s.event("", "last") }
)

// ---- the consumer under test ----

// fanOutProcessor records what it is called with, and checkpoints on
// TERMINATE and ZOMBIE as a processor should.
type fanOutProcessor struct {
	mu            sync.Mutex
	initialized   int
	sequences     []string
	reasons       []kcl.ShutdownReason
	checkpointErr error
	// onRecords, if set, is called for each batch, without the lock.
	onRecords func(*kcl.ProcessRecordsInput) error
}

func (p *fanOutProcessor) Initialize(*kcl.InitializationInput) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.initialized++
}

func (p *fanOutProcessor) ProcessRecords(in *kcl.ProcessRecordsInput) error {
	if p.onRecords != nil {
		if err := p.onRecords(in); err != nil {
			return err
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, r := range in.Records {
		p.sequences = append(p.sequences, aws.ToString(r.SequenceNumber))
	}
	return nil
}

func (p *fanOutProcessor) Shutdown(in *kcl.ShutdownInput) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reasons = append(p.reasons, in.ShutdownReason)
	switch {
	case in.ShutdownReason == kcl.TERMINATE:
		p.checkpointErr = in.Checkpointer.Checkpoint(nil)
	case in.ShutdownReason == kcl.ZOMBIE && len(p.sequences) > 0:
		p.checkpointErr = in.Checkpointer.Checkpoint(aws.String(p.sequences[len(p.sequences)-1]))
	}
}

func (p *fanOutProcessor) processed() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.sequences...)
}

// waitFor blocks a server answer until sequence number n has been processed.
// The SDK may drop an event that wasn't received yet when an error follows it.
func (p *fanOutProcessor) waitFor(n string) {
	for deadline := time.Now().Add(testTimeout); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if got := p.processed(); len(got) > 0 && got[len(got)-1] == n {
			return
		}
	}
}

type fanOutRun struct {
	t        *testing.T
	sc       *FanOutShardConsumer
	kc       *fanOutKinesis
	cp       *handOverCheckpointer
	rp       *fanOutProcessor
	stopping context.Context
	stop     func()
	done     chan error
	logs     *syncBuffer
}

// syncBuffer is a bytes.Buffer the consumer's goroutines can log to.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// newFanOutRun sets a consumer up to subscribe to kc, renewing its lease and
// retrying within milliseconds. start runs it.
func newFanOutRun(t *testing.T, rp *fanOutProcessor, kc *fanOutKinesis) *fanOutRun {
	t.Helper()
	r := &fanOutRun{t: t, kc: kc, cp: &handOverCheckpointer{}, rp: rp, done: make(chan error, 1), logs: &syncBuffer{}}
	cfg := handOverConfig().
		WithInitialPositionInStream(config.TRIM_HORIZON).
		WithLogger(logger.NewSlogLogger(slog.New(slog.NewJSONHandler(r.logs, nil))))
	r.sc = newFanOutConsumer(r.cp, rp, cfg)
	r.sc.kc = kc.client
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("consumer log:\n%s", r.logs)
		}
	})
	r.sc.consumerARN = "arn:aws:kinesis:us-east-1:123456789012:stream/stream/consumer/app:1"
	r.stopping, r.stop = context.WithCancel(context.Background())
	t.Cleanup(r.stop)
	r.sc.subscribeInterval = time.Millisecond
	r.sc.subscribeBackoff = time.Millisecond
	return r
}

func (r *fanOutRun) start() *fanOutRun {
	go func() { r.done <- r.sc.getRecords(context.Background(), r.stopping) }()
	return r
}

// result waits for getRecords to return.
func (r *fanOutRun) result() error {
	r.t.Helper()
	select {
	case err := <-r.done:
		r.cp.mu.Lock()
		defer r.cp.mu.Unlock()
		assert.True(r.t, r.cp.released, "the lease is released")
		return err
	case <-time.After(testTimeout):
		r.t.Fatalf("getRecords did not return\n%s", goroutines())
		return nil
	}
}

func (r *fanOutRun) waitForCalls(n int) {
	r.t.Helper()
	waitForReads(r.t, r.kc.calls, n)
}

func (r *fanOutRun) waitForInitialize() {
	r.t.Helper()
	require.Eventually(r.t, func() bool {
		r.rp.mu.Lock()
		defer r.rp.mu.Unlock()
		return r.rp.initialized == 1
	}, testTimeout, time.Millisecond)
}

func afterSequence(t *testing.T, want string, got subscribeRequest) {
	t.Helper()
	assert.Equal(t, "AFTER_SEQUENCE_NUMBER", got.StartingPosition.Type)
	assert.Equal(t, want, got.StartingPosition.SequenceNumber)
}

// ---- event stream ----

// The shard's last event has no continuation sequence number.
func TestFanOutGetRecords_ShardEndTerminates(t *testing.T) {
	rp := &fanOutProcessor{}
	r := newFanOutRun(t, rp, newFanOutKinesis(t, func(s *streamWriter) {
		s.accept()
		s.event("c1", "1", "2")
		s.event("", "3")
		s.hold()
	})).start()

	require.NoError(t, r.result())
	assert.Equal(t, []string{"1", "2", "3"}, rp.sequences)
	assert.Equal(t, 1, rp.initialized)
	assert.Equal(t, []kcl.ShutdownReason{kcl.TERMINATE}, rp.reasons)
	require.NoError(t, rp.checkpointErr)
	assert.Equal(t, []string{chk.ShardEnd}, r.cp.checkpoints)
	first := r.kc.subscriptions()[0]
	assert.Equal(t, "TRIM_HORIZON", first.StartingPosition.Type)
	assert.Equal(t, "s1", first.ShardId)
	assert.Equal(t, r.sc.consumerARN, first.ConsumerARN)
}

// However a stream ends, the next one starts after the last processed event.
func TestFanOutGetRecords_ResumesAfterTheLastEvent(t *testing.T) {
	for name, tc := range map[string]struct {
		end    func(*streamWriter)
		logged string
	}{
		"normal end":         {end: func(*streamWriter) {}},
		"exception":          {end: func(s *streamWriter) { s.exception("InternalFailureException") }, logged: "InternalFailureException"},
		"subscription taken": {end: func(s *streamWriter) { s.exception("ResourceInUseException") }, logged: "ResourceInUseException"},
		"garbage": {end: func(s *streamWriter) {
			_, _ = s.w.Write(bytes.Repeat([]byte{7}, 64))
		}, logged: "reading the event stream"},
	} {
		t.Run(name, func(t *testing.T) {
			rp := &fanOutProcessor{}
			r := newFanOutRun(t, rp, newFanOutKinesis(t, func(s *streamWriter) {
				s.accept()
				s.event("c1", "1")
				s.event("c2") // no records, but the position moves on
				s.event("c3", "3")
				rp.waitFor("3")
				tc.end(s)
			}, closeShard)).start()

			require.NoError(t, r.result())
			assert.Equal(t, []string{"1", "3", "last"}, rp.sequences)
			require.Equal(t, 2, r.kc.calls())
			afterSequence(t, "c3", r.kc.subscriptions()[1])
			assert.Equal(t, 1, rp.initialized, "initialised once, not per stream")
			assert.Equal(t, []kcl.ShutdownReason{kcl.TERMINATE}, rp.reasons)
			if tc.logged == "" {
				assert.NotContains(t, r.logs.String(), `"level":"WARN"`, "a stream normally ends every 5 minutes")
			} else {
				assert.Contains(t, r.logs.String(), `"level":"WARN"`)
				assert.Contains(t, r.logs.String(), tc.logged)
			}
			assert.NotContains(t, r.logs.String(), `"level":"ERROR"`)
		})
	}
}

// A connection that is cut without ending the response.
func TestFanOutGetRecords_ResumesAfterALostConnection(t *testing.T) {
	rp := &fanOutProcessor{}
	r := newFanOutRun(t, rp, newFanOutKinesis(t, func(s *streamWriter) {
		s.accept()
		s.event("c1", "1")
		rp.waitFor("1")
		panic(http.ErrAbortHandler)
	}, closeShard)).start()

	require.NoError(t, r.result())
	assert.Equal(t, []string{"1", "last"}, rp.sequences)
	afterSequence(t, "c1", r.kc.subscriptions()[1])
}

func TestFanOutGetRecords_StopsOnAnErrorFromTheProcessor(t *testing.T) {
	failure := errors.New("processor failed")
	rp := &fanOutProcessor{onRecords: func(*kcl.ProcessRecordsInput) error { return failure }}
	r := newFanOutRun(t, rp, newFanOutKinesis(t, func(s *streamWriter) {
		s.accept()
		s.event("c1", "1")
		s.hold()
	})).start()

	assert.ErrorIs(t, r.result(), failure)
	assert.Empty(t, rp.reasons)
}

// ---- a stream that ends before its first event ----

// c1Checkpointer has a stored checkpoint, c1.
type c1Checkpointer struct{ handOverCheckpointer }

func (c *c1Checkpointer) FetchCheckpoint(ctx context.Context, s *par.ShardStatus) error {
	s.SetCheckpoint("c1")
	return nil
}

func TestFanOutGetRecords_EndBeforeTheFirstEventResumesAtTheStart(t *testing.T) {
	timestamp := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	// The server's clock, which is what records are stamped with, is far from
	// the client's.
	serverTime := time.Now().Add(-3 * time.Minute).Truncate(time.Second).UTC()

	for name, tc := range map[string]struct {
		setup     func(*fanOutRun)
		first     string
		next      string
		sequence  string
		timestamp time.Time
	}{
		"TRIM_HORIZON": {
			setup: func(*fanOutRun) {},
			first: "TRIM_HORIZON", next: "TRIM_HORIZON",
		},
		"checkpoint": {
			setup: func(r *fanOutRun) { r.sc.checkpointer = &c1Checkpointer{} },
			first: "AFTER_SEQUENCE_NUMBER", next: "AFTER_SEQUENCE_NUMBER", sequence: "c1",
		},
		"AT_TIMESTAMP": {
			setup: func(r *fanOutRun) { r.sc.kclConfig.WithTimestampAtInitialPositionInStream(&timestamp) },
			first: "AT_TIMESTAMP", next: "AT_TIMESTAMP", timestamp: timestamp,
		},
		// LATEST would be a later position by now, skipping records.
		"LATEST": {
			setup: func(r *fanOutRun) { r.sc.kclConfig.WithInitialPositionInStream(config.LATEST) },
			first: "LATEST", next: "AT_TIMESTAMP", timestamp: serverTime.Add(-latestMargin),
		},
	} {
		t.Run(name, func(t *testing.T) {
			rp := &fanOutProcessor{}
			end := func(s *streamWriter) {
				s.w.Header().Set("Date", serverTime.Format(http.TimeFormat))
				s.accept()
			}
			kc := newFanOutKinesis(t, end, func(s *streamWriter) {
				// Resuming a second time doesn't move the position either.
				s.accept()
				s.exception("InternalFailureException")
			}, closeShard)
			r := newFanOutRun(t, rp, kc)
			tc.setup(r)
			go func() { r.done <- r.sc.getRecords(context.Background(), r.stopping) }()

			select {
			case err := <-r.done:
				require.NoError(t, err)
			case <-time.After(testTimeout):
				t.Fatal("getRecords did not return")
			}
			assert.Equal(t, []string{"last"}, rp.sequences)
			assert.Equal(t, []kcl.ShutdownReason{kcl.TERMINATE}, rp.reasons)
			require.Equal(t, 3, kc.calls())
			calls := kc.subscriptions()
			assert.Equal(t, tc.first, calls[0].StartingPosition.Type)
			for _, call := range calls[1:] {
				assert.Equal(t, tc.next, call.StartingPosition.Type)
				assert.Equal(t, tc.sequence, call.StartingPosition.SequenceNumber)
				if !tc.timestamp.IsZero() {
					assert.InDelta(t, float64(tc.timestamp.Unix()), call.StartingPosition.Timestamp, 0.001)
				}
			}
		})
	}
}

// Streams that keep ending at once are given up like any other failure.
func TestFanOutGetRecords_GivesUpOnStreamsThatEndAtOnce(t *testing.T) {
	rp := &fanOutProcessor{}
	r := newFanOutRun(t, rp, newFanOutKinesis(t, acceptAndEnd))
	r.sc.kclConfig.WithMaxRetryCount(2)
	r.start()

	assert.ErrorIs(t, r.result(), errStreamEnded)
	assert.Equal(t, 3, r.kc.calls())
}

// Even streams that do deliver an event aren't reopened in a tight loop.
func TestFanOutGetRecords_PacesSubscriptions(t *testing.T) {
	const interval = 50 * time.Millisecond
	rp := &fanOutProcessor{}
	oneEvent := func(s *streamWriter) { s.accept(); s.event("c1", "1") }
	r := newFanOutRun(t, rp, newFanOutKinesis(t, oneEvent, oneEvent, closeShard))
	r.sc.subscribeInterval = interval
	r.start()

	require.NoError(t, r.result())
	calls := r.kc.subscriptions()
	require.Len(t, calls, 3)
	for i := 1; i < len(calls); i++ {
		assert.GreaterOrEqual(t, calls[i].at.Sub(calls[i-1].at), interval)
	}
}

// ---- subscription failures ----

func TestFanOutGetRecords_RetriesTheSubscription(t *testing.T) {
	for name, failure := range map[string]func(*streamWriter){
		"ResourceInUse":      resourceInUse,
		"LimitExceeded":      refuse(http.StatusBadRequest, "LimitExceededException"),
		"throttled":          refuse(http.StatusBadRequest, "ThrottlingException"),
		"KMS throttled":      refuse(http.StatusBadRequest, "KMSThrottlingException"),
		"server error":       refuse(http.StatusInternalServerError, "InternalFailureException"),
		"unavailable":        refuse(http.StatusServiceUnavailable, "SomethingElse"),
		"connection lost":    func(*streamWriter) { panic(http.ErrAbortHandler) },
		"truncated response": func(s *streamWriter) { s.w.WriteHeader(http.StatusOK) },
	} {
		t.Run(name, func(t *testing.T) {
			rp := &fanOutProcessor{}
			oneEvent := func(s *streamWriter) { s.accept(); s.event("c1", "1") }
			// The first subscription, and a later one.
			r := newFanOutRun(t, rp, newFanOutKinesis(t, failure, failure, oneEvent, failure, failure, closeShard))
			r.sc.kclConfig.WithMaxRetryCount(2)
			r.start()

			require.NoError(t, r.result())
			assert.Equal(t, []string{"1", "last"}, rp.sequences)
			assert.Equal(t, []kcl.ShutdownReason{kcl.TERMINATE}, rp.reasons)
			calls := r.kc.subscriptions()
			require.Len(t, calls, 6)
			assert.Equal(t, "TRIM_HORIZON", calls[2].StartingPosition.Type)
			for _, call := range calls[3:] {
				afterSequence(t, "c1", call)
			}
			assert.NotContains(t, r.logs.String(), `"level":"ERROR"`)
		})
	}
}

func TestFanOutGetRecords_GivesUpWhenRetriesAreExhausted(t *testing.T) {
	t.Run("first subscription", func(t *testing.T) {
		rp := &fanOutProcessor{}
		r := newFanOutRun(t, rp, newFanOutKinesis(t, resourceInUse))
		r.sc.kclConfig.WithMaxRetryCount(3)
		r.start()

		var inUse *types.ResourceInUseException
		require.ErrorAs(t, r.result(), &inUse)
		assert.Equal(t, 4, r.kc.calls(), "the first attempt and 3 retries")
		assert.Zero(t, rp.initialized)
		assert.Contains(t, r.logs.String(), "reached max retry count")
	})
	t.Run("later subscription", func(t *testing.T) {
		rp := &fanOutProcessor{}
		r := newFanOutRun(t, rp, newFanOutKinesis(t, func(s *streamWriter) { s.accept(); s.event("c1", "1") }, resourceInUse))
		r.sc.kclConfig.WithMaxRetryCount(3)
		r.start()

		var inUse *types.ResourceInUseException
		require.ErrorAs(t, r.result(), &inUse)
		assert.Equal(t, 5, r.kc.calls())
		assert.Empty(t, rp.reasons)
	})
}

func TestFanOutGetRecords_DoesNotRetryPermanentErrors(t *testing.T) {
	for name, answer := range map[string]func(*streamWriter){
		"subscribing": refuse(http.StatusBadRequest, "ResourceNotFoundException"),
		"in stream":   func(s *streamWriter) { s.accept(); s.exception("ResourceNotFoundException") },
	} {
		t.Run(name, func(t *testing.T) {
			r := newFanOutRun(t, &fanOutProcessor{}, newFanOutKinesis(t, answer)).start()

			var notFound *types.ResourceNotFoundException
			require.ErrorAs(t, r.result(), &notFound)
			assert.Equal(t, 1, r.kc.calls())
			assert.Contains(t, r.logs.String(), `"level":"ERROR"`)
		})
	}
}

func TestShardSubscription_Backoff(t *testing.T) {
	s := &shardSubscription{sc: newFanOutConsumer(nil, nil, handOverConfig())}
	for retries, want := range map[int]time.Duration{
		1: time.Second, 2: 2 * time.Second, 4: 8 * time.Second, 5: maxSubscribeBackoff, math.MaxInt: maxSubscribeBackoff,
	} {
		s.retries = retries
		for range 100 {
			got := s.backoff()
			assert.GreaterOrEqual(t, got, want/2)
			assert.LessOrEqual(t, got, want)
		}
	}
}

// ---- lease renewal ----

// The renewal used to share a loop with ProcessRecords, so a batch that took
// longer than the lease lost the shard.
func TestFanOutGetRecords_SlowProcessRecordsKeepsTheLease(t *testing.T) {
	var r *fanOutRun
	var kept bool
	rp := &fanOutProcessor{onRecords: func(*kcl.ProcessRecordsInput) error {
		renewals := func() int {
			r.cp.mu.Lock()
			defer r.cp.mu.Unlock()
			return r.cp.renewals
		}
		before := renewals()
		for deadline := time.Now().Add(testTimeout); time.Now().Before(deadline) && !kept; time.Sleep(time.Millisecond) {
			kept = renewals() >= before+3
		}
		return nil
	}}
	r = newFanOutRun(t, rp, newFanOutKinesis(t, closeShard))
	r.start()

	require.NoError(t, r.result())
	assert.True(t, kept, "the lease is renewed while ProcessRecords runs")
	assert.Equal(t, []kcl.ShutdownReason{kcl.TERMINATE}, rp.reasons)
}

// A shard claimed during a batch is handed over after it: events that are
// already waiting are left to the new owner.
func TestFanOutGetRecords_ClaimDuringABatchHandsOverAfterIt(t *testing.T) {
	var r *fanOutRun
	rp := &fanOutProcessor{onRecords: func(*kcl.ProcessRecordsInput) error {
		r.cp.claim()
		assert.Eventually(t, func() bool { return !strings.Contains(goroutines(), "renewLease") }, testTimeout, time.Millisecond)
		return nil
	}}
	r = newFanOutRun(t, rp, newFanOutKinesis(t, func(s *streamWriter) {
		s.accept()
		s.event("c1", "1")
		s.event("c2", "2")
		s.hold()
	}))
	r.start()

	require.NoError(t, r.result())
	assert.Equal(t, []string{"1"}, rp.sequences)
	assert.Equal(t, []kcl.ShutdownReason{kcl.ZOMBIE}, rp.reasons)
	require.NoError(t, rp.checkpointErr, "the checkpoint is made while the lease is still held")
	assert.Equal(t, []string{"1"}, r.cp.checkpoints)
	assert.NotContains(t, r.logs.String(), `"level":"ERROR"`)
}

func TestFanOutGetRecords_LeaseLoss(t *testing.T) {
	storeDown := errors.New("store down")
	for name, tc := range map[string]struct {
		renewal error
		want    error
	}{
		"taken by another worker":                {renewal: chk.ErrLeaseNotAcquired{Cause: "taken"}},
		"not renewable before the lease expires": {renewal: storeDown, want: storeDown},
	} {
		t.Run(name, func(t *testing.T) {
			rp := &fanOutProcessor{}
			r := newFanOutRun(t, rp, newFanOutKinesis(t, acceptAndHold))
			r.sc.checkpointer = &renewalCheckpointer{errs: []error{tc.renewal}}
			r.sc.kclConfig.EnableLeaseStealing = false
			r.sc.kclConfig.LeaseRefreshPeriodMillis = 1
			// Renewed after 50ms; a retry 10s later is after the lease has expired.
			r.sc.kclConfig.LeaseRefreshWaitTime = 10000
			r.sc.shard.SetLeaseTimeout(time.Now().Add(50 * time.Millisecond))
			r.start()

			select {
			case err := <-r.done:
				assert.Equal(t, tc.want, err)
			case <-time.After(testTimeout):
				t.Fatal("the consumer did not stop")
			}
			assert.Empty(t, rp.reasons, "the lease isn't held any more, so there is nothing to hand over")
		})
	}
}

// slowRenewal is a checkpointer whose renewal takes until finish is closed.
type slowRenewal struct {
	handOverCheckpointer
	started, finish     chan struct{}
	once                sync.Once
	renewedAfterRelease bool
}

func (c *slowRenewal) GetLease(ctx context.Context, s *par.ShardStatus, worker string) error {
	c.once.Do(func() { close(c.started) })
	<-c.finish
	c.mu.Lock()
	c.renewedAfterRelease = c.renewedAfterRelease || c.released
	c.mu.Unlock()
	return c.handOverCheckpointer.GetLease(ctx, s, worker)
}

// A renewal that finished after the release would lease the shard again.
func TestFanOutGetRecords_ReleasesTheLeaseAfterARenewalInProgress(t *testing.T) {
	cp := &slowRenewal{started: make(chan struct{}), finish: make(chan struct{})}
	r := newFanOutRun(t, &fanOutProcessor{}, newFanOutKinesis(t, acceptAndHold))
	r.sc.checkpointer = cp
	r.start()
	<-cp.started
	r.stop()

	select {
	case <-r.done:
		t.Fatal("the lease was released during a renewal")
	case <-time.After(20 * time.Millisecond):
	}
	close(cp.finish)
	select {
	case err := <-r.done:
		require.NoError(t, err)
	case <-time.After(testTimeout):
		t.Fatal("the consumer did not stop")
	}
	assert.True(t, cp.released)
	assert.False(t, cp.renewedAfterRelease)
}

// ---- shutdown and claim ----

// Wherever the consumer waits, a shutdown or a claim ends the wait. The record
// processor is only shut down once it has been initialised.
func TestFanOutGetRecords_WaitsEndOnShutdownOrClaim(t *testing.T) {
	oneEvent := func(s *streamWriter) { s.accept(); s.event("c1", "1") }
	never := time.Hour
	for name, tc := range map[string]struct {
		answers           []func(*streamWriter)
		interval, backoff time.Duration
		calls             int
		initialized       bool
	}{
		"first subscribe":   {answers: []func(*streamWriter){neverAnswer}, calls: 1},
		"first backoff":     {answers: []func(*streamWriter){resourceInUse}, backoff: never, calls: 1},
		"idle stream":       {answers: []func(*streamWriter){acceptAndHold}, calls: 1, initialized: true},
		"pause":             {answers: []func(*streamWriter){oneEvent}, interval: never, calls: 1, initialized: true},
		"later subscribe":   {answers: []func(*streamWriter){oneEvent, neverAnswer}, calls: 2, initialized: true},
		"later backoff":     {answers: []func(*streamWriter){oneEvent, resourceInUse}, backoff: never, calls: 2, initialized: true},
		"stream backoff":    {answers: []func(*streamWriter){acceptAndEnd}, backoff: never, calls: 1, initialized: true},
		"initial response":  {answers: []func(*streamWriter){func(s *streamWriter) { s.w.WriteHeader(200); s.w.(http.Flusher).Flush(); s.hold() }}, calls: 1},
		"subscribed before": {answers: []func(*streamWriter){oneEvent, acceptAndHold}, calls: 2, initialized: true},
	} {
		for _, end := range []kcl.ShutdownReason{kcl.REQUESTED, kcl.ZOMBIE} {
			t.Run(name+"/"+aws.ToString(kcl.ShutdownReasonMessage(end)), func(t *testing.T) {
				rp := &fanOutProcessor{}
				r := newFanOutRun(t, rp, newFanOutKinesis(t, tc.answers...))
				if tc.interval != 0 {
					r.sc.subscribeInterval = tc.interval
				}
				if tc.backoff != 0 {
					r.sc.subscribeBackoff = tc.backoff
				}
				r.start()
				r.waitForCalls(tc.calls)
				if tc.initialized {
					r.waitForInitialize()
				}
				time.Sleep(5 * time.Millisecond) // get to the wait; it must end from anywhere

				if end == kcl.REQUESTED {
					r.stop()
				} else {
					r.cp.claim()
				}
				ended := time.Now()
				require.NoError(t, r.result())
				assert.Less(t, time.Since(ended), 2*time.Second)
				assert.Equal(t, tc.calls, r.kc.calls())
				if tc.initialized {
					assert.Equal(t, []kcl.ShutdownReason{end}, rp.reasons)
				} else {
					assert.Zero(t, rp.initialized)
					assert.Empty(t, rp.reasons)
				}
				assert.NotContains(t, r.logs.String(), `"level":"ERROR"`)
			})
		}
	}
}

// ---- processRecords ----

type behindLatest struct {
	metrics.NoopMonitoringService
	reported []float64
}

func (m *behindLatest) MillisBehindLatest(_ string, millis float64) {
	m.reported = append(m.reported, millis)
}

func TestProcessRecords_WithoutMillisBehindLatest(t *testing.T) {
	m := &behindLatest{}
	var got *kcl.ProcessRecordsInput
	rp := &fanOutProcessor{onRecords: func(in *kcl.ProcessRecordsInput) error { got = in; return nil }}
	sc := newFanOutConsumer(&handOverCheckpointer{}, rp, handOverConfig())
	sc.mService = m
	records := []types.Record{{SequenceNumber: aws.String("1"), PartitionKey: aws.String("k"), Data: []byte("x")}}

	require.NoError(t, sc.processRecords(t.Context(), time.Now(), records, nil, nil))
	assert.Zero(t, got.MillisBehindLatest)
	assert.Empty(t, m.reported, "unknown isn't reported as caught up")

	require.NoError(t, sc.processRecords(t.Context(), time.Now(), records, aws.Int64(7), nil))
	assert.Equal(t, int64(7), got.MillisBehindLatest)
	assert.Equal(t, []float64{7}, m.reported)
}

// ---- consumer registration ----

// Two workers start at once: the consumer isn't found, but by the time this
// worker registers it the other one has. It is then CREATING, and finally ACTIVE.
func TestFetchConsumerARN_WaitsForAConsumerRegisteredByAnotherWorker(t *testing.T) {
	const arn = "arn:aws:kinesis:us-east-1:123456789012:stream/stream/consumer/app:1"
	consumer := func(status string) map[string]any {
		return map[string]any{"ConsumerDescription": map[string]any{
			"ConsumerARN": arn, "ConsumerName": "app", "ConsumerStatus": status, "ConsumerCreationTimestamp": 1, "StreamARN": "arn",
		}}
	}
	notFound := refuse(http.StatusBadRequest, "ResourceNotFoundException")
	var mu sync.Mutex
	registered, described := 0, 0
	server, client := newKinesisClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		reply := func(v any) {
			w.Header().Set("Content-Type", "application/x-amz-json-1.1")
			_ = json.NewEncoder(w).Encode(v)
		}
		_, operation, _ := strings.Cut(r.Header.Get("X-Amz-Target"), ".")
		switch operation {
		case "DescribeStream":
			reply(map[string]any{"StreamDescription": map[string]any{"StreamARN": "arn:aws:kinesis:us-east-1:123456789012:stream/stream"}})
		case "RegisterStreamConsumer":
			registered++
			resourceInUse(&streamWriter{w: w, r: r})
		case "DescribeStreamConsumer":
			described++
			switch described {
			case 1:
				notFound(&streamWriter{w: w, r: r})
			case 2:
				reply(consumer("CREATING"))
			default:
				reply(consumer("ACTIVE"))
			}
		}
	}))
	defer server.Close()

	logs := &syncBuffer{}
	cfg := newTestConfig().WithLogger(logger.NewSlogLogger(slog.New(slog.NewJSONHandler(logs, nil))))
	w := NewWorker(nil, cfg).WithKinesis(client)

	got, err := w.fetchConsumerARNWithRetry(t.Context())
	require.NoError(t, err)
	assert.Equal(t, arn, got)
	assert.Equal(t, 1, registered)
	assert.Equal(t, 3, described)
	assert.Contains(t, logs.String(), "current status: CREATING")
	assert.NotContains(t, logs.String(), `"level":"ERROR"`, "a consumer on its way to ACTIVE is expected")
}

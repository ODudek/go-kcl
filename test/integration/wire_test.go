package integration

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/redis/go-redis/v9"
)

// errDown is what a worker's Redis calls return once the worker is cut off.
var errDown = errors.New("connection refused: the worker is cut off")

// wire carries every AWS and Redis call of one worker, so that a test can
// count them, hold them back or make them fail without touching the calls of
// any other worker. It is the http.RoundTripper of the worker's SDK clients
// and a hook of its Redis client.
type wire struct {
	base *http.Transport

	mu      sync.Mutex
	down    bool
	calls   map[string]int
	held    map[string]chan struct{}
	waits   map[string]int // the calls that hold is keeping back
	streams map[*streamBody]struct{}
}

func newWire() *wire {
	return &wire{
		base:    http.DefaultTransport.(*http.Transport).Clone(),
		calls:   map[string]int{},
		held:    map[string]chan struct{}{},
		waits:   map[string]int{},
		streams: map[*streamBody]struct{}{},
	}
}

// RoundTrip implements http.RoundTripper.
func (w *wire) RoundTrip(req *http.Request) (*http.Response, error) {
	// "Kinesis_20131202.ListShards" -> "ListShards"
	_, action, _ := strings.Cut(req.Header.Get("X-Amz-Target"), ".")
	if err := w.waitWhileHeld(req.Context(), action); err != nil {
		return nil, err
	}
	if w.isDown() {
		return refuse(req), nil
	}
	resp, err := w.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls[action]++
	if action == "SubscribeToShard" && resp.StatusCode == http.StatusOK {
		body := &streamBody{ReadCloser: resp.Body}
		w.streams[body] = struct{}{}
		resp.Body = body
	}
	return resp, nil
}

// refuse answers like AWS does once the caller's credentials are revoked. The
// SDK does not retry that error, so a worker that is cut off fails at once.
func refuse(req *http.Request) *http.Response {
	if req.Body != nil {
		_, _ = io.Copy(io.Discard, req.Body)
		_ = req.Body.Close()
	}
	const body = `{"__type":"UnrecognizedClientException","message":"The security token included in the request is invalid."}`
	return &http.Response{
		Status:        "400 Bad Request",
		StatusCode:    http.StatusBadRequest,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{"Content-Type": {"application/x-amz-json-1.1"}},
		Body:          io.NopCloser(bytes.NewReader([]byte(body))),
		ContentLength: int64(len(body)),
		Request:       req,
	}
}

func (w *wire) isDown() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.down
}

// count is how many calls of the action have been answered.
func (w *wire) count(action string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.calls[action]
}

// hold makes the calls of an action wait until release.
func (w *wire) hold(action string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.held[action] == nil {
		w.held[action] = make(chan struct{})
	}
}

// waiting is how many calls of the action hold is keeping back.
func (w *wire) waiting(action string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.waits[action]
}

func (w *wire) release(action string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if ch := w.held[action]; ch != nil {
		close(ch)
		delete(w.held, action)
	}
}

func (w *wire) releaseAll() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for action, ch := range w.held {
		close(ch)
		delete(w.held, action)
	}
}

func (w *wire) waitWhileHeld(ctx context.Context, action string) error {
	w.mu.Lock()
	ch := w.held[action]
	if ch != nil {
		w.waits[action]++
	}
	w.mu.Unlock()
	if ch == nil {
		return nil
	}
	defer func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.waits[action]--
	}()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// cutOff makes every further AWS and Redis call of the worker fail and ends
// its open subscriptions: nothing the worker does reaches the outside any
// more, not even the release of its leases.
func (w *wire) cutOff() {
	w.mu.Lock()
	w.down = true
	w.mu.Unlock()
	w.endStreams()
}

// endStreams ends the open SubscribeToShard streams the way Kinesis does when
// their 5 minutes are over: the response simply ends.
func (w *wire) endStreams() {
	w.mu.Lock()
	streams := w.streams
	w.streams = map[*streamBody]struct{}{}
	w.mu.Unlock()
	for s := range streams {
		s.end()
	}
}

// streamBody is a response body that can be ended from outside.
type streamBody struct {
	io.ReadCloser
	ended atomic.Bool
}

func (b *streamBody) end() {
	b.ended.Store(true)
	_ = b.Close()
}

func (b *streamBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && b.ended.Load() {
		err = io.EOF
	}
	return n, err
}

// DialHook implements redis.Hook.
func (w *wire) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}

// ProcessHook implements redis.Hook.
func (w *wire) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if w.isDown() {
			cmd.SetErr(errDown)
			return errDown
		}
		return next(ctx, cmd)
	}
}

// ProcessPipelineHook implements redis.Hook.
func (w *wire) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if w.isDown() {
			return errDown
		}
		return next(ctx, cmds)
	}
}

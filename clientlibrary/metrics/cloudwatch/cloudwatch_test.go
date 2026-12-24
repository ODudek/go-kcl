package cloudwatch

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	cwatch "github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type hangingHTTPClient struct{}

func (hangingHTTPClient) Do(r *http.Request) (*http.Response, error) {
	<-r.Context().Done()
	return nil, r.Context().Err()
}

// The metrics of a shard are locked while they are sent, so a CloudWatch that
// doesn't answer must not hold its consumer, or the shutdown, up for good.
func TestFlush_GivesUpOnAHangingCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		creds := credentials.NewStaticCredentialsProvider("key", "secret", "")
		cw := NewMonitoringService("us-east-1", creds)
		require.NoError(t, cw.Init("app", "stream", "worker-1"))
		cw.svc = cwatch.New(cwatch.Options{Region: "us-east-1", Credentials: creds, HTTPClient: hangingHTTPClient{}})
		for _, shard := range []string{"s", "t", "u"} { // the time doesn't add up
			cw.IncrRecordsProcessed(shard, 3)
		}
		start := time.Now()
		require.NoError(t, cw.Start()) // flushes at once

		cw.Shutdown() // flushes again
		assert.Equal(t, 2*putMetricDataTimeout, time.Since(start))
		assert.EqualValues(t, 3, cw.getOrCreatePerShardMetrics("s").processedRecords, "kept for the next flush")
	})
}

// An error CloudWatch answers with doesn't keep the other shards' metrics back.
func TestFlush_GoesOnAfterAnErrorResponse(t *testing.T) {
	calls := 0
	creds := credentials.NewStaticCredentialsProvider("key", "secret", "")
	cw := NewMonitoringService("us-east-1", creds)
	require.NoError(t, cw.Init("app", "stream", "worker-1"))
	cw.svc = cwatch.New(cwatch.Options{Region: "us-east-1", Credentials: creds, HTTPClient: httpClientFunc(func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{
			StatusCode: http.StatusForbidden,
			Header:     http.Header{"X-Amzn-Errortype": {"AccessDenied"}},
			Body:       io.NopCloser(strings.NewReader("{}")),
		}, nil
	})})
	cw.IncrRecordsProcessed("s", 3)
	cw.IncrRecordsProcessed("t", 3)

	require.NoError(t, cw.flush())

	assert.Equal(t, 2, calls)
}

type httpClientFunc func(*http.Request) (*http.Response, error)

func (f httpClientFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

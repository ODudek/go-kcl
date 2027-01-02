package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamotypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/ODudek/go-kcl/clientlibrary/awsclients"
	"github.com/ODudek/go-kcl/clientlibrary/config"
)

// awsRegion is the region of real AWS to run the tests in, with the SDK's
// default credentials, instead of the emulator. See README.md.
var awsRegion = os.Getenv("KCL_TEST_AWS_REGION")

func onAWS() bool { return awsRegion != "" }

// awsPrefix starts the name of everything the tests create on AWS.
const awsPrefix = "go-kcl-test-"

// emulatorOnly skips, on AWS, a test that depends on calls being instant.
func emulatorOnly(t *testing.T) {
	t.Helper()
	if onAWS() {
		t.Skip("depends on calls that take no time; runs on the emulator only")
	}
}

// awsSetups is the setups without Redis, which AWS has no part in.
func awsSetups(setups []setup) []setup {
	var out []setup
	for _, s := range setups {
		s.redis = false
		if !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

// useAWS points the test at AWS, under names nothing else has, and has the
// stream and the lease table deleted after the test has stopped its workers.
func (e *env) useAWS() {
	e.t.Helper()
	e.region = awsRegion
	e.stream = awsPrefix + strings.ToLower(rand.Text())
	e.app = e.stream

	cfg := config.NewKinesisClientLibConfig(e.app, e.stream, e.region, "test")
	var err error
	if e.kc, err = awsclients.NewKinesisClient(e.t.Context(), cfg); err != nil {
		e.t.Fatal(err)
	}
	dynamo, err := awsclients.NewDynamoDBClient(e.t.Context(), cfg)
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), patience)
		defer cancel()
		_, err := e.kc.DeleteStream(ctx, &kinesis.DeleteStreamInput{
			StreamName: aws.String(e.stream), EnforceConsumerDeletion: aws.Bool(true),
		})
		if missing := (*types.ResourceNotFoundException)(nil); err != nil && !errors.As(err, &missing) {
			e.t.Errorf("stream %s is left behind, delete it: %v", e.stream, err)
		}
		_, err = dynamo.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(e.app)})
		if missing := (*dynamotypes.ResourceNotFoundException)(nil); err != nil && !errors.As(err, &missing) {
			e.t.Errorf("table %s is left behind, delete it: %v", e.app, err)
		}
	})
}

// awaitActive waits until the stream was created or resharded.
func (e *env) awaitActive() {
	e.t.Helper()
	deadline := time.Now().Add(patience)
	for {
		out, err := e.kc.DescribeStreamSummary(e.t.Context(), &kinesis.DescribeStreamSummaryInput{StreamName: aws.String(e.stream)})
		if err != nil {
			e.t.Fatalf("DescribeStreamSummary: %v", err)
		}
		status := out.StreamDescriptionSummary.StreamStatus
		if status == types.StreamStatusActive {
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("stream %s is still %s after %s", e.stream, status, patience)
		}
		time.Sleep(time.Second)
	}
}

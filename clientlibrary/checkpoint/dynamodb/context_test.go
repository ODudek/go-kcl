package dynamodb

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
	cfg "github.com/ODudek/go-kcl/clientlibrary/config"
	par "github.com/ODudek/go-kcl/clientlibrary/partition"
)

// contextDynamoDB fails calls whose context is cancelled, like the SDK, and
// counts the calls by whether their context has the test's value.
type contextDynamoDB struct {
	*mockDynamoDB
	calls, passed int
}

type contextKey struct{}

func (d *contextDynamoDB) check(ctx context.Context) error {
	d.calls++
	if ctx.Value(contextKey{}) != nil {
		d.passed++
	}
	return ctx.Err()
}

func (d *contextDynamoDB) Scan(ctx context.Context, in *dynamodb.ScanInput, opts ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	if err := d.check(ctx); err != nil {
		return nil, err
	}
	return d.mockDynamoDB.Scan(ctx, in, opts...)
}

func (d *contextDynamoDB) DescribeTable(ctx context.Context, in *dynamodb.DescribeTableInput, opts ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	if err := d.check(ctx); err != nil {
		return nil, err
	}
	return d.mockDynamoDB.DescribeTable(ctx, in, opts...)
}

func (d *contextDynamoDB) CreateTable(ctx context.Context, in *dynamodb.CreateTableInput, opts ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	if err := d.check(ctx); err != nil {
		return nil, err
	}
	return d.mockDynamoDB.CreateTable(ctx, in, opts...)
}

func (d *contextDynamoDB) PutItem(ctx context.Context, in *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	if err := d.check(ctx); err != nil {
		return nil, err
	}
	return d.mockDynamoDB.PutItem(ctx, in, opts...)
}

func (d *contextDynamoDB) GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if err := d.check(ctx); err != nil {
		return nil, err
	}
	return d.mockDynamoDB.GetItem(ctx, in, opts...)
}

func (d *contextDynamoDB) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	if err := d.check(ctx); err != nil {
		return nil, err
	}
	return d.mockDynamoDB.UpdateItem(ctx, in, opts...)
}

func (d *contextDynamoDB) DeleteItem(ctx context.Context, in *dynamodb.DeleteItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	if err := d.check(ctx); err != nil {
		return nil, err
	}
	return d.mockDynamoDB.DeleteItem(ctx, in, opts...)
}

// Every call gets the caller's context, and its cancellation is returned as such.
func TestCheckpointer_PassesTheContextOn(t *testing.T) {
	shard := func() *par.ShardStatus { return &par.ShardStatus{ID: "0001", Mux: &sync.RWMutex{}} }
	leased := func() map[string]types.AttributeValue {
		return map[string]types.AttributeValue{
			chk.LeaseOwnerKey:   &types.AttributeValueMemberS{Value: "abc"},
			chk.LeaseTimeoutKey: &types.AttributeValueMemberS{Value: time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano)},
		}
	}
	for name, tc := range map[string]struct {
		item  map[string]types.AttributeValue
		call  func(context.Context, *DynamoCheckpoint) error
		calls int
	}{
		"Init, table missing": {call: func(ctx context.Context, c *DynamoCheckpoint) error { return c.Init(ctx) }, calls: 3},
		"GetLease, free":      {call: func(ctx context.Context, c *DynamoCheckpoint) error { return c.GetLease(ctx, shard(), "abc") }, calls: 2},
		"GetLease, renewal":   {item: leased(), call: func(ctx context.Context, c *DynamoCheckpoint) error { return c.GetLease(ctx, shard(), "abc") }, calls: 2},
		"CheckpointSequence":  {call: func(ctx context.Context, c *DynamoCheckpoint) error { return c.CheckpointSequence(ctx, shard()) }, calls: 1},
		"FetchCheckpoint": {call: func(ctx context.Context, c *DynamoCheckpoint) error {
			if err := c.FetchCheckpoint(ctx, shard()); err != chk.ErrSequenceIDNotFound {
				return err
			}
			return nil
		}, calls: 1},
		"RemoveLeaseInfo":  {call: func(ctx context.Context, c *DynamoCheckpoint) error { return c.RemoveLeaseInfo(ctx, "0001") }, calls: 1},
		"RemoveLeaseOwner": {call: func(ctx context.Context, c *DynamoCheckpoint) error { return c.RemoveLeaseOwner(ctx, "0001") }, calls: 1},
		"GetLeaseOwner": {item: leased(), call: func(ctx context.Context, c *DynamoCheckpoint) error {
			_, err := c.GetLeaseOwner(ctx, "0001")
			return err
		}, calls: 1},
		"ListActiveWorkers": {call: func(ctx context.Context, c *DynamoCheckpoint) error {
			_, err := c.ListActiveWorkers(ctx, map[string]*par.ShardStatus{})
			return err
		}, calls: 1},
		"ClaimShard": {item: leased(), call: func(ctx context.Context, c *DynamoCheckpoint) error { return c.ClaimShard(ctx, shard(), "def") }, calls: 2},
	} {
		t.Run(name, func(t *testing.T) {
			newCheckpoint := func() (*DynamoCheckpoint, *contextDynamoDB) {
				item := map[string]types.AttributeValue{}
				for k, v := range tc.item {
					item[k] = v
				}
				svc := &contextDynamoDB{mockDynamoDB: &mockDynamoDB{item: item}}
				return NewDynamoCheckpoint(cfg.NewKinesisClientLibConfig("appName", "test", "us-west-2", "abc")).WithDynamoDB(svc), svc
			}
			ctx, cancel := context.WithCancel(context.WithValue(t.Context(), contextKey{}, true))

			checkpoint, svc := newCheckpoint()
			require.NoError(t, tc.call(ctx, checkpoint))
			assert.Equal(t, tc.calls, svc.calls)
			assert.Equal(t, tc.calls, svc.passed)

			cancel()
			checkpoint, _ = newCheckpoint()
			assert.ErrorIs(t, tc.call(ctx, checkpoint), context.Canceled)
		})
	}
}

// Cancelling the context ends the wait for the table to become active.
func TestInit_StopsWaitingForTheTableWhenCancelled(t *testing.T) {
	svc := &tableDDB{describe: []describeResponse{tableCreating}}
	checkpoint := newTableCheckpoint(t, svc)
	tableActiveTimeout, tableActiveMinDelay, tableActiveMaxDelay = 3*time.Hour, time.Hour, time.Hour
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()

	assert.ErrorIs(t, checkpoint.Init(ctx), context.DeadlineExceeded)
}

package gateway

import (
	"context"
	"errors"
	"time"

	shardv1 "github.com/anirvan/kosh/proto/shard/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var ErrInvalidShard = errors.New("invalid shard")

// ShardClient sends requests to the nodes of a shard. A retry uses the
// original request, including its idempotency key.
type ShardClient struct {
	nodes [][]shardv1.ShardServiceClient
}

func NewShardClient(nodes [][]shardv1.ShardServiceClient) (*ShardClient, error) {
	if len(nodes) == 0 {
		return nil, ErrInvalidShard
	}
	copied := make([][]shardv1.ShardServiceClient, len(nodes))
	for i, group := range nodes {
		if len(group) == 0 {
			return nil, ErrInvalidShard
		}
		for _, node := range group {
			if node == nil {
				return nil, ErrInvalidShard
			}
		}
		copied[i] = append([]shardv1.ShardServiceClient(nil), group...)
	}
	return &ShardClient{nodes: copied}, nil
}

func (c *ShardClient) CreateAccount(ctx context.Context, shard int, req *shardv1.CreateAccountRequest) (*shardv1.CreateAccountResponse, error) {
	return callShard(ctx, c, shard, func(attempt context.Context, node shardv1.ShardServiceClient) (*shardv1.CreateAccountResponse, error) {
		return node.CreateAccount(attempt, req)
	})
}

func (c *ShardClient) Transfer(ctx context.Context, shard int, req *shardv1.TransferRequest) (*shardv1.TransferResponse, error) {
	return callShard(ctx, c, shard, func(attempt context.Context, node shardv1.ShardServiceClient) (*shardv1.TransferResponse, error) {
		return node.Transfer(attempt, req)
	})
}

func (c *ShardClient) GetBalance(ctx context.Context, shard int, req *shardv1.GetBalanceRequest) (*shardv1.GetBalanceResponse, error) {
	return callShard(ctx, c, shard, func(attempt context.Context, node shardv1.ShardServiceClient) (*shardv1.GetBalanceResponse, error) {
		return node.GetBalance(attempt, req)
	})
}

func callShard[T any](ctx context.Context, client *ShardClient, shard int, call func(context.Context, shardv1.ShardServiceClient) (T, error)) (T, error) {
	var zero T
	if client == nil || shard < 0 || shard >= len(client.nodes) {
		return zero, ErrInvalidShard
	}
	var lastErr error
	for round := 0; round < 8; round++ {
		for _, node := range client.nodes[shard] {
			if err := ctx.Err(); err != nil {
				return zero, err
			}
			attempt, cancel := context.WithTimeout(ctx, time.Second)
			result, err := call(attempt, node)
			cancel()
			if err == nil {
				return result, nil
			}
			code := status.Code(err)
			if code != codes.Unavailable && code != codes.DeadlineExceeded && !(code == codes.FailedPrecondition && status.Convert(err).Message() == "NOT_LEADER") {
				return zero, err
			}
			lastErr = err
		}
		if round < 7 {
			timer := time.NewTimer(min(time.Duration(1<<round)*50*time.Millisecond, 500*time.Millisecond))
			select {
			case <-ctx.Done():
				timer.Stop()
				return zero, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return zero, lastErr
}

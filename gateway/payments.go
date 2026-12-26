package gateway

import (
	"context"
	"errors"

	shardv1 "github.com/anirvan/kosh/proto/shard/v1"
)

var ErrInvalidRequest = errors.New("request and idempotency key are required")

// Payments routes requests to the shard that owns the account. It holds no
// payment records; the shard stores the result for each idempotency key.
type Payments struct {
	router     *Router
	client     *ShardClient
	crossShard bool
}

func NewPayments(client *ShardClient) (*Payments, error) {
	if client == nil {
		return nil, ErrInvalidShard
	}
	router, err := NewRouter(len(client.nodes))
	if err != nil {
		return nil, err
	}
	return &Payments{router: router, client: client}, nil
}

func (p *Payments) CreateAccount(ctx context.Context, req *shardv1.CreateAccountRequest) (*shardv1.CreateAccountResponse, error) {
	if req == nil || req.GetIdempotencyKey() == "" {
		return nil, ErrInvalidRequest
	}
	shard, err := p.router.ShardFor(req.GetAccountId())
	if err != nil {
		return nil, err
	}
	return p.client.CreateAccount(ctx, shard, req)
}

func (p *Payments) GetBalance(ctx context.Context, req *shardv1.GetBalanceRequest) (*shardv1.GetBalanceResponse, error) {
	if req == nil {
		return nil, ErrInvalidRequest
	}
	shard, err := p.router.ShardFor(req.GetAccountId())
	if err != nil {
		return nil, err
	}
	return p.client.GetBalance(ctx, shard, req)
}

func (p *Payments) Transfer(ctx context.Context, req *shardv1.TransferRequest) (*shardv1.TransferResponse, error) {
	if req == nil || req.GetIdempotencyKey() == "" {
		return nil, ErrInvalidRequest
	}
	shard, err := p.router.TransferShard(req.GetFromAccountId(), req.GetToAccountId())
	if p.crossShard && errors.Is(err, ErrDifferentShards) {
		return p.crossTransfer(ctx, req)
	}
	if err != nil {
		return nil, err
	}
	return p.client.Transfer(ctx, shard, req)
}

// NewCrossShardPayments enables cross-shard transfers. Each shard must also
// run recovery with a decision lookup configured.
func NewCrossShardPayments(client *ShardClient) (*Payments, error) {
	p, err := NewPayments(client)
	if err != nil {
		return nil, err
	}
	p.crossShard = true
	return p, nil
}

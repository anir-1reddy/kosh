package gateway

import (
	"errors"
	"hash/fnv"
)

var (
	ErrInvalidShardCount = errors.New("shard count must be positive")
	ErrEmptyAccountID    = errors.New("account ID is required")
	ErrDifferentShards   = errors.New("accounts are on different shards")
)

// Router assigns account IDs to a fixed set of shards.
type Router struct {
	shards int
}

func NewRouter(shards int) (*Router, error) {
	if shards <= 0 {
		return nil, ErrInvalidShardCount
	}
	return &Router{shards: shards}, nil
}

// ShardFor returns the same shard for a given account ID across processes.
func (r *Router) ShardFor(accountID string) (int, error) {
	if r == nil || r.shards <= 0 {
		return 0, ErrInvalidShardCount
	}
	if accountID == "" {
		return 0, ErrEmptyAccountID
	}
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(accountID))
	return int(hash.Sum64() % uint64(r.shards)), nil
}

// TransferShard finds the shard for a transfer within one shard.
func (r *Router) TransferShard(from, to string) (int, error) {
	fromShard, err := r.ShardFor(from)
	if err != nil {
		return 0, err
	}
	toShard, err := r.ShardFor(to)
	if err != nil {
		return 0, err
	}
	if fromShard != toShard {
		return 0, ErrDifferentShards
	}
	return fromShard, nil
}

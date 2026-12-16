package shard

import (
	"context"
	"errors"
	"time"

	"github.com/anirvan/kosh/ledger"
	"github.com/hashicorp/raft"
)

var ErrNotLeader = errors.New("read requires the current leader")

// ReadBalance uses a Raft barrier before reading local FSM state so a leader
// without a current quorum cannot return a stale balance.
func ReadBalance(ctx context.Context, node *raft.Raft, fsm *FSM, accountID string) (ledger.Balance, error) {
	if node == nil || fsm == nil || node.State() != raft.Leader {
		return ledger.Balance{}, ErrNotLeader
	}
	timeout := 5 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
		if timeout <= 0 {
			return ledger.Balance{}, ctx.Err()
		}
	}
	if err := node.Barrier(timeout).Error(); err != nil {
		return ledger.Balance{}, ErrNotLeader
	}
	if node.State() != raft.Leader {
		return ledger.Balance{}, ErrNotLeader
	}
	return fsm.GetBalance(ctx, accountID)
}

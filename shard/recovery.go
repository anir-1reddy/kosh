package shard

import (
	"context"
	"errors"
	"time"

	"github.com/anirvan/kosh/ledger"
	shardv1 "github.com/anirvan/kosh/proto/shard/v1"
	"github.com/hashicorp/raft"
)

// RecoveryPeer sends a committed credit to its destination shard.
type RecoveryPeer interface {
	CommitTransfer(context.Context, string, string) error
	ResolveTransferDecision(context.Context, string, string) (ledger.TransferState, error)
}

// RunRecovery resumes transfers on this node while it is the leader. Run one
// instance per node and configure its DecisionLookup before starting it.
func (s *Service) RunRecovery(ctx context.Context, peer RecoveryPeer, interval, maxAge time.Duration) error {
	if s == nil || s.node == nil || s.fsm == nil || s.lookup == nil || peer == nil || interval <= 0 || maxAge <= 0 {
		return errors.New("recovery requires a shard, peer, decision lookup and positive durations")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if s.node.State() == raft.Leader {
			s.recoverTransfers(ctx, peer, maxAge)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *Service) recoverTransfers(ctx context.Context, peer RecoveryPeer, maxAge time.Duration) {
	snapshot, err := s.fsm.LedgerSnapshot(ctx)
	if err != nil {
		return
	}
	now := time.Now()
	for _, r := range snapshot.Transfers {
		if ctx.Err() != nil || s.node.State() != raft.Leader {
			return
		}
		if r.State != ledger.TransferStateCommitted &&
			(r.State != ledger.TransferStatePreparing || now.UnixNano()-r.CreatedAtNanos < int64(maxAge)) {
			continue
		}
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		switch {
		case r.Direction == ledger.DirectionDebit && r.State == ledger.TransferStatePreparing:
			_, _ = s.GetDecision(attempt, &shardv1.GetDecisionRequest{TransferId: r.ID, QueriedAtUnixNanos: now.UnixNano()})
		case r.Direction == ledger.DirectionDebit && r.State == ledger.TransferStateCommitted:
			if peer.CommitTransfer(attempt, r.ToShard, r.ID) == nil {
				_, _ = s.Commit(attempt, &shardv1.CommitRequest{TransferId: r.ID, CommittedAtUnixNanos: now.UnixNano()})
			}
		case r.Direction == ledger.DirectionCredit && r.State == ledger.TransferStatePreparing:
			state, err := peer.ResolveTransferDecision(attempt, r.FromShard, r.ID)
			if err == nil && (state == ledger.TransferStateCommitted || state == ledger.TransferStateDone) {
				_, _ = s.Commit(attempt, &shardv1.CommitRequest{TransferId: r.ID, CommittedAtUnixNanos: now.UnixNano()})
			} else if err == nil && state == ledger.TransferStateAborted {
				_, _ = s.Abort(attempt, &shardv1.AbortRequest{TransferId: r.ID, AbortedAtUnixNanos: now.UnixNano()})
			}
		}
		cancel()
	}
}

package shard

import (
	"context"
	"time"

	"github.com/anirvan/kosh/ledger"
	shardv1 "github.com/anirvan/kosh/proto/shard/v1"
	"github.com/hashicorp/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// DecisionLookup reads the durable decision on another shard.
type DecisionLookup func(context.Context, string, string) (ledger.TransferState, error)

func (s *Service) Prepare(ctx context.Context, req *shardv1.PrepareRequest) (*shardv1.PrepareResponse, error) {
	var direction ledger.TransferDirection
	switch req.GetDirection() {
	case shardv1.TransferDirection_TRANSFER_DIRECTION_DEBIT:
		direction = ledger.DirectionDebit
		if req.GetAccountId() != req.GetFromAccountId() {
			return nil, status.Error(codes.InvalidArgument, "debit account mismatch")
		}
	case shardv1.TransferDirection_TRANSFER_DIRECTION_CREDIT:
		direction = ledger.DirectionCredit
		if req.GetAccountId() != req.GetToAccountId() {
			return nil, status.Error(codes.InvalidArgument, "credit account mismatch")
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "invalid direction")
	}
	response, err := s.apply(ctx, Command{
		Version: CommandVersion, Type: CommandPrepare, IdempotencyKey: req.GetIdempotencyKey(),
		TransferID: req.GetTransferId(), FromAccountID: req.GetFromAccountId(), ToAccountID: req.GetToAccountId(),
		FromShard: req.GetFromShard(), ToShard: req.GetToShard(), Direction: direction,
		AmountPaise: req.GetAmountPaise(), CreatedAtUnixNanos: req.GetCreatedAtUnixNanos(),
	})
	if err != nil {
		return nil, err
	}
	return &shardv1.PrepareResponse{VoteYes: response.VoteYes, State: protoState(response.State)}, nil
}

func (s *Service) Decide(ctx context.Context, req *shardv1.DecideRequest) (*shardv1.DecideResponse, error) {
	var decision ledger.TransferState
	switch req.GetDecision() {
	case shardv1.TransferDecision_TRANSFER_DECISION_COMMIT:
		decision = ledger.TransferStateCommitted
	case shardv1.TransferDecision_TRANSFER_DECISION_ABORT:
		decision = ledger.TransferStateAborted
	default:
		return nil, status.Error(codes.InvalidArgument, "invalid decision")
	}
	if decision == ledger.TransferStateCommitted {
		record, err := s.readCross(ctx, req.GetTransferId())
		if err != nil {
			return nil, err
		}
		if record.Direction != ledger.DirectionDebit {
			return nil, status.Error(codes.FailedPrecondition, "not the coordinator")
		}
		if record.State == ledger.TransferStatePreparing {
			if s.lookup == nil {
				return nil, status.Error(codes.Unavailable, "decision lookup unavailable")
			}
			state, err := s.lookup(ctx, record.ToShard, record.ID)
			if err != nil {
				return nil, status.Error(codes.Unavailable, "credit lookup failed")
			}
			if state != ledger.TransferStatePreparing {
				return nil, status.Error(codes.FailedPrecondition, "credit is not prepared")
			}
		}
	}
	r, err := s.crossCommand(ctx, CommandDecide, req.GetTransferId(), req.GetDecidedAtUnixNanos(), decision)
	if err != nil {
		return nil, err
	}
	return &shardv1.DecideResponse{State: protoState(r.State)}, nil
}

func (s *Service) Commit(ctx context.Context, req *shardv1.CommitRequest) (*shardv1.CommitResponse, error) {
	record, err := s.readCross(ctx, req.GetTransferId())
	if err != nil {
		return nil, err
	}
	if record.State != ledger.TransferStateDone {
		other := record.FromShard
		if record.Direction == ledger.DirectionDebit {
			other = record.ToShard
		}
		if s.lookup == nil {
			return nil, status.Error(codes.Unavailable, "decision lookup unavailable")
		}
		state, err := s.lookup(ctx, other, record.ID)
		if err != nil {
			return nil, status.Error(codes.Unavailable, "decision lookup failed")
		}
		if (record.Direction == ledger.DirectionCredit && state != ledger.TransferStateCommitted && state != ledger.TransferStateDone) ||
			(record.Direction == ledger.DirectionDebit && state != ledger.TransferStateDone) {
			return nil, status.Error(codes.FailedPrecondition, "other shard has not committed")
		}
	}
	r, err := s.crossCommand(ctx, CommandCommit, req.GetTransferId(), req.GetCommittedAtUnixNanos(), "")
	if err != nil {
		return nil, err
	}
	return &shardv1.CommitResponse{State: protoState(r.State)}, nil
}

func (s *Service) Abort(ctx context.Context, req *shardv1.AbortRequest) (*shardv1.AbortResponse, error) {
	record, err := s.readCross(ctx, req.GetTransferId())
	if err != nil {
		return nil, err
	}
	if record.Direction == ledger.DirectionDebit {
		r, err := s.crossCommand(ctx, CommandDecide, record.ID, req.GetAbortedAtUnixNanos(), ledger.TransferStateAborted)
		if err != nil {
			return nil, err
		}
		return &shardv1.AbortResponse{State: protoState(r.State)}, nil
	}
	if record.State != ledger.TransferStateAborted {
		if s.lookup == nil {
			return nil, status.Error(codes.Unavailable, "decision lookup unavailable")
		}
		state, err := s.lookup(ctx, record.FromShard, record.ID)
		if err != nil {
			return nil, status.Error(codes.Unavailable, "decision lookup failed")
		}
		if state != ledger.TransferStateAborted {
			return nil, status.Error(codes.FailedPrecondition, "coordinator has not aborted")
		}
	}
	r, err := s.crossCommand(ctx, CommandAbort, record.ID, req.GetAbortedAtUnixNanos(), "")
	if err != nil {
		return nil, err
	}
	return &shardv1.AbortResponse{State: protoState(r.State)}, nil
}

// GetDecision durably aborts an undecided debit. A credit only reports its state.
func (s *Service) GetDecision(ctx context.Context, req *shardv1.GetDecisionRequest) (*shardv1.GetDecisionResponse, error) {
	r, err := s.crossCommand(ctx, CommandGetDecision, req.GetTransferId(), req.GetQueriedAtUnixNanos(), "")
	if err != nil {
		return nil, err
	}
	return &shardv1.GetDecisionResponse{State: protoState(r.State)}, nil
}

// GetTransferStatus reads the current state without changing a decision.
func (s *Service) GetTransferStatus(ctx context.Context, req *shardv1.GetDecisionRequest) (*shardv1.GetDecisionResponse, error) {
	r, err := s.readCross(ctx, req.GetTransferId())
	if err != nil {
		return nil, err
	}
	return &shardv1.GetDecisionResponse{State: protoState(r.State)}, nil
}

func (s *Service) crossCommand(ctx context.Context, kind CommandType, id string, at int64, decision ledger.TransferState) (CommandResponse, error) {
	return s.apply(ctx, Command{Version: CommandVersion, Type: kind, IdempotencyKey: id,
		TransferID: id, CreatedAtUnixNanos: at, Decision: decision})
}

func (s *Service) readCross(ctx context.Context, id string) (ledger.TransferRecord, error) {
	if id == "" {
		return ledger.TransferRecord{}, status.Error(codes.InvalidArgument, "transfer ID is required")
	}
	if s == nil || s.node == nil || s.fsm == nil || s.node.State() != raft.Leader {
		return ledger.TransferRecord{}, status.Error(codes.FailedPrecondition, "NOT_LEADER")
	}
	timeout := 5 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
	}
	if timeout <= 0 {
		return ledger.TransferRecord{}, status.Error(codes.DeadlineExceeded, "request deadline exceeded")
	}
	if err := s.node.Barrier(timeout).Error(); err != nil {
		return ledger.TransferRecord{}, status.Error(codes.Unavailable, "raft read unavailable")
	}
	r, ok := s.fsm.store.CrossRecord(id)
	if !ok {
		return ledger.TransferRecord{}, status.Error(codes.NotFound, "transfer not found")
	}
	return r, nil
}

func protoState(state ledger.TransferState) shardv1.TransferState {
	switch state {
	case ledger.TransferStatePreparing:
		return shardv1.TransferState_TRANSFER_STATE_PREPARING
	case ledger.TransferStateCommitted:
		return shardv1.TransferState_TRANSFER_STATE_COMMITTED
	case ledger.TransferStateAborted:
		return shardv1.TransferState_TRANSFER_STATE_ABORTED
	case ledger.TransferStateDone:
		return shardv1.TransferState_TRANSFER_STATE_DONE
	default:
		return shardv1.TransferState_TRANSFER_STATE_UNSPECIFIED
	}
}

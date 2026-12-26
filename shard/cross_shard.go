package shard

import (
	"errors"

	"github.com/anirvan/kosh/ledger"
)

const (
	CommandPrepare     CommandType = "prepare"
	CommandDecide      CommandType = "decide"
	CommandCommit      CommandType = "commit"
	CommandAbort       CommandType = "abort"
	CommandGetDecision CommandType = "get_decision"
)

func validateCrossCommand(c Command) error {
	if c.TransferID == "" {
		return errors.New("transfer ID is required")
	}
	switch c.Type {
	case CommandPrepare:
		if c.FromAccountID == "" || c.ToAccountID == "" || c.FromShard == "" || c.ToShard == "" ||
			c.FromShard == c.ToShard || c.AmountPaise <= 0 ||
			(c.Direction != ledger.DirectionDebit && c.Direction != ledger.DirectionCredit) {
			return errors.New("invalid prepare command")
		}
	case CommandDecide:
		if c.Decision != ledger.TransferStateCommitted && c.Decision != ledger.TransferStateAborted {
			return errors.New("invalid decision")
		}
	}
	return nil
}

func (f *FSM) applyCross(c Command) CommandResponse {
	var state ledger.TransferState
	var err error
	switch c.Type {
	case CommandPrepare:
		state, err = f.store.PrepareCross(ledger.TransferRecord{
			ID: c.TransferID, IdempotencyKey: c.IdempotencyKey, Direction: c.Direction,
			FromAccountID: c.FromAccountID, ToAccountID: c.ToAccountID,
			FromShard: c.FromShard, ToShard: c.ToShard, AmountPaise: c.AmountPaise,
			CreatedAtNanos: c.CreatedAtUnixNanos,
		})
	case CommandDecide:
		state, err = f.store.DecideCross(c.TransferID, c.Decision, c.CreatedAtUnixNanos)
	case CommandCommit:
		state, err = f.store.CommitCross(c.TransferID, c.CreatedAtUnixNanos)
	case CommandAbort:
		state, err = f.store.AbortCredit(c.TransferID)
	case CommandGetDecision:
		state, err = f.store.ResolveCross(c.TransferID, c.CreatedAtUnixNanos)
	}
	if err != nil {
		if errors.Is(err, ledger.ErrCrossState) {
			return CommandResponse{ErrorCode: "invalid_state"}
		}
		return CommandResponse{ErrorCode: commandErrorCode(err)}
	}
	return CommandResponse{State: state, VoteYes: state != ledger.TransferStateAborted}
}

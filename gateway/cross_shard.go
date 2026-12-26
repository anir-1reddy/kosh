package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/anirvan/kosh/ledger"
	shardv1 "github.com/anirvan/kosh/proto/shard/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (c *ShardClient) prepare(ctx context.Context, shard int, req *shardv1.PrepareRequest) (*shardv1.PrepareResponse, error) {
	return callShard(ctx, c, shard, func(ctx context.Context, node shardv1.ShardServiceClient) (*shardv1.PrepareResponse, error) {
		return node.Prepare(ctx, req)
	})
}

func (c *ShardClient) decide(ctx context.Context, shard int, req *shardv1.DecideRequest) (*shardv1.DecideResponse, error) {
	return callShard(ctx, c, shard, func(ctx context.Context, node shardv1.ShardServiceClient) (*shardv1.DecideResponse, error) {
		return node.Decide(ctx, req)
	})
}

func (c *ShardClient) CommitTransfer(ctx context.Context, shardID, id string) error {
	index, err := strconv.Atoi(shardID)
	if err != nil {
		return ErrInvalidShard
	}
	req := &shardv1.CommitRequest{TransferId: id, CommittedAtUnixNanos: time.Now().UnixNano()}
	_, err = callShard(ctx, c, index, func(ctx context.Context, node shardv1.ShardServiceClient) (*shardv1.CommitResponse, error) {
		return node.Commit(ctx, req)
	})
	return err
}

// GetTransferDecision is used by shard recovery. An undecided debit is aborted
// atomically by the coordinator when it receives this request.
func (c *ShardClient) GetTransferDecision(ctx context.Context, shardID, id string) (ledger.TransferState, error) {
	index, err := strconv.Atoi(shardID)
	if err != nil {
		return "", ErrInvalidShard
	}
	req := &shardv1.GetDecisionRequest{TransferId: id, QueriedAtUnixNanos: time.Now().UnixNano()}
	resp, err := callShard(ctx, c, index, func(ctx context.Context, node shardv1.ShardServiceClient) (*shardv1.GetDecisionResponse, error) {
		return node.GetTransferStatus(ctx, req)
	})
	if err != nil {
		return "", err
	}
	return ledgerState(resp.GetState()), nil
}

func (c *ShardClient) transferStatus(ctx context.Context, index int, id string) (*shardv1.GetDecisionResponse, error) {
	req := &shardv1.GetDecisionRequest{TransferId: id}
	return callShard(ctx, c, index, func(ctx context.Context, node shardv1.ShardServiceClient) (*shardv1.GetDecisionResponse, error) {
		return node.GetTransferStatus(ctx, req)
	})
}

func ledgerState(state shardv1.TransferState) ledger.TransferState {
	switch state {
	case shardv1.TransferState_TRANSFER_STATE_PREPARING:
		return ledger.TransferStatePreparing
	case shardv1.TransferState_TRANSFER_STATE_COMMITTED:
		return ledger.TransferStateCommitted
	case shardv1.TransferState_TRANSFER_STATE_ABORTED:
		return ledger.TransferStateAborted
	case shardv1.TransferState_TRANSFER_STATE_DONE:
		return ledger.TransferStateDone
	default:
		return ""
	}
}

func (p *Payments) crossTransfer(ctx context.Context, req *shardv1.TransferRequest) (*shardv1.TransferResponse, error) {
	if req.GetTransferId() != "" && req.GetTransferId() != req.GetIdempotencyKey() {
		return nil, ErrInvalidRequest
	}
	from, err := p.router.ShardFor(req.GetFromAccountId())
	if err != nil {
		return nil, err
	}
	to, err := p.router.ShardFor(req.GetToAccountId())
	if err != nil {
		return nil, err
	}
	if from == to || req.GetAmountPaise() <= 0 {
		return nil, ErrInvalidRequest
	}
	// The source shard and key determine the same transfer ID on every retry.
	sum := sha256.Sum256([]byte(req.GetIdempotencyKey()))
	id := fmt.Sprintf("%d:%s", from, hex.EncodeToString(sum[:]))
	base := func() *shardv1.PrepareRequest {
		return &shardv1.PrepareRequest{
			TransferId: id, IdempotencyKey: req.GetIdempotencyKey(),
			FromAccountId: req.GetFromAccountId(), ToAccountId: req.GetToAccountId(),
			FromShard: strconv.Itoa(from), ToShard: strconv.Itoa(to), AmountPaise: req.GetAmountPaise(),
			CreatedAtUnixNanos: req.GetCreatedAtUnixNanos(),
		}
	}
	debit := base()
	debit.AccountId, debit.Direction = req.GetFromAccountId(), shardv1.TransferDirection_TRANSFER_DIRECTION_DEBIT
	prepared, err := p.client.prepare(ctx, from, debit)
	if err != nil {
		return nil, fmt.Errorf("prepare debit %s: %w", id, err)
	}
	state := prepared.GetState()
	if state == shardv1.TransferState_TRANSFER_STATE_PREPARING {
		credit := base()
		credit.AccountId, credit.Direction = req.GetToAccountId(), shardv1.TransferDirection_TRANSFER_DIRECTION_CREDIT
		vote, creditErr := p.client.prepare(ctx, to, credit)
		decision := shardv1.TransferDecision_TRANSFER_DECISION_COMMIT
		if creditErr != nil || !vote.GetVoteYes() {
			decision = shardv1.TransferDecision_TRANSFER_DECISION_ABORT
		}
		decided, err := p.client.decide(ctx, from, &shardv1.DecideRequest{
			TransferId: id, Decision: decision, DecidedAtUnixNanos: time.Now().UnixNano(),
		})
		if err != nil {
			// Recovery may have durably aborted while this decision was in flight.
			message := status.Convert(err).Message()
			if status.Code(err) != codes.FailedPrecondition || (message != "invalid_state" && message != "credit is not prepared") {
				return nil, fmt.Errorf("decide %s: %w", id, err)
			}
			current, readErr := p.client.transferStatus(ctx, from, id)
			if readErr != nil {
				return nil, fmt.Errorf("read decision %s: %w", id, readErr)
			}
			state = current.GetState()
			if state != shardv1.TransferState_TRANSFER_STATE_ABORTED && state != shardv1.TransferState_TRANSFER_STATE_COMMITTED && state != shardv1.TransferState_TRANSFER_STATE_DONE {
				return nil, fmt.Errorf("decide %s: %w", id, err)
			}
		} else {
			state = decided.GetState()
		}
	}
	if state == shardv1.TransferState_TRANSFER_STATE_COMMITTED {
		if err := p.client.CommitTransfer(ctx, strconv.Itoa(to), id); err != nil {
			return nil, fmt.Errorf("commit credit %s: %w", id, err)
		}
		if err := p.client.CommitTransfer(ctx, strconv.Itoa(from), id); err != nil {
			return nil, fmt.Errorf("finish debit %s: %w", id, err)
		}
		state = shardv1.TransferState_TRANSFER_STATE_DONE
	}
	return &shardv1.TransferResponse{TransferId: id, State: state}, nil
}

// TransferStatus reads a cross-shard transfer without changing its decision.
func (p *Payments) TransferStatus(ctx context.Context, id string) (*shardv1.GetDecisionResponse, error) {
	prefix, _, ok := strings.Cut(id, ":")
	if !ok {
		return nil, ErrInvalidRequest
	}
	index, err := strconv.Atoi(prefix)
	if err != nil {
		return nil, ErrInvalidRequest
	}
	return p.client.transferStatus(ctx, index, id)
}

func (c *ShardClient) ResolveTransferDecision(ctx context.Context, shardID, id string) (ledger.TransferState, error) {
	index, err := strconv.Atoi(shardID)
	if err != nil {
		return "", ErrInvalidShard
	}
	req := &shardv1.GetDecisionRequest{TransferId: id, QueriedAtUnixNanos: time.Now().UnixNano()}
	resp, err := callShard(ctx, c, index, func(ctx context.Context, node shardv1.ShardServiceClient) (*shardv1.GetDecisionResponse, error) {
		return node.GetDecision(ctx, req)
	})
	if err != nil {
		return "", err
	}
	return ledgerState(resp.GetState()), nil
}

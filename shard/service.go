package shard

import (
	"context"
	"errors"
	"time"

	"github.com/anirvan/kosh/ledger"
	shardv1 "github.com/anirvan/kosh/proto/shard/v1"
	"github.com/hashicorp/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Service exposes the single shard operations through the shard RPC API.
type Service struct {
	shardv1.UnimplementedShardServiceServer
	node   *raft.Raft
	fsm    *FSM
	lookup DecisionLookup
}

var _ shardv1.ShardServiceServer = (*Service)(nil)

func NewService(node *raft.Raft, fsm *FSM, lookups ...DecisionLookup) *Service {
	s := &Service{node: node, fsm: fsm}
	if len(lookups) > 0 {
		s.lookup = lookups[0]
	}
	return s
}

func (s *Service) CreateAccount(ctx context.Context, req *shardv1.CreateAccountRequest) (*shardv1.CreateAccountResponse, error) {
	var accountType ledger.AccountType
	switch req.GetType() {
	case shardv1.AccountType_ACCOUNT_TYPE_USER:
		accountType = ledger.AccountTypeUser
	case shardv1.AccountType_ACCOUNT_TYPE_MERCHANT:
		accountType = ledger.AccountTypeMerchant
	default:
		return nil, status.Error(codes.InvalidArgument, "invalid account type")
	}
	response, err := s.apply(ctx, Command{
		Version: CommandVersion, Type: CommandCreateAccount,
		IdempotencyKey: req.GetIdempotencyKey(), AccountID: req.GetAccountId(),
		OwnerName: req.GetOwnerName(), AccountType: accountType,
		OpeningBalancePaise: req.GetOpeningBalancePaise(), CreatedAtUnixNanos: req.GetCreatedAtUnixNanos(),
	})
	if err != nil {
		return nil, err
	}
	return &shardv1.CreateAccountResponse{AccountId: response.AccountID}, nil
}

func (s *Service) Transfer(ctx context.Context, req *shardv1.TransferRequest) (*shardv1.TransferResponse, error) {
	// The ledger uses the idempotency key as the transfer ID.
	if req.GetTransferId() != "" && req.GetTransferId() != req.GetIdempotencyKey() {
		return nil, status.Error(codes.InvalidArgument, "transfer ID must match the idempotency key")
	}
	response, err := s.apply(ctx, Command{
		Version: CommandVersion, Type: CommandTransfer, IdempotencyKey: req.GetIdempotencyKey(),
		FromAccountID: req.GetFromAccountId(), ToAccountID: req.GetToAccountId(),
		AmountPaise: req.GetAmountPaise(), CreatedAtUnixNanos: req.GetCreatedAtUnixNanos(),
	})
	if err != nil {
		return nil, err
	}
	return &shardv1.TransferResponse{TransferId: response.Transfer.TransferID, State: shardv1.TransferState_TRANSFER_STATE_DONE}, nil
}

func (s *Service) GetBalance(ctx context.Context, req *shardv1.GetBalanceRequest) (*shardv1.GetBalanceResponse, error) {
	if s == nil {
		return nil, status.Error(codes.Unavailable, "shard unavailable")
	}
	balance, err := ReadBalance(ctx, s.node, s.fsm, req.GetAccountId())
	if errors.Is(err, ErrNotLeader) {
		return nil, status.Error(codes.FailedPrecondition, "NOT_LEADER")
	}
	if errors.Is(err, ledger.ErrUnknownAccount) {
		return nil, status.Error(codes.NotFound, "unknown account")
	}
	if err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return &shardv1.GetBalanceResponse{AccountId: req.GetAccountId(), BalancePaise: balance.BalancePaise, HeldPaise: balance.HeldPaise}, nil
}

func (s *Service) apply(ctx context.Context, command Command) (CommandResponse, error) {
	if err := ctx.Err(); err != nil {
		return CommandResponse{}, status.FromContextError(err).Err()
	}
	data, err := EncodeCommand(command)
	if err != nil {
		return CommandResponse{}, status.Error(codes.InvalidArgument, err.Error())
	}
	if s == nil || s.node == nil || s.node.State() != raft.Leader {
		return CommandResponse{}, status.Error(codes.FailedPrecondition, "NOT_LEADER")
	}
	timeout := 5 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
		if timeout <= 0 {
			return CommandResponse{}, status.Error(codes.DeadlineExceeded, "request deadline exceeded")
		}
	}
	future := s.node.Apply(data, timeout)
	done := make(chan error, 1)
	go func() { done <- future.Error() }()
	select {
	case <-ctx.Done():
		return CommandResponse{}, status.FromContextError(ctx.Err()).Err()
	case err := <-done:
		if err != nil {
			if errors.Is(err, raft.ErrNotLeader) {
				return CommandResponse{}, status.Error(codes.FailedPrecondition, "NOT_LEADER")
			}
			return CommandResponse{}, status.Error(codes.Unavailable, "raft write unavailable")
		}
	}
	response, ok := future.Response().(CommandResponse)
	if !ok {
		return CommandResponse{}, status.Error(codes.Internal, "unexpected raft response")
	}
	switch response.ErrorCode {
	case "":
		return response, nil
	case "unknown_account":
		return CommandResponse{}, status.Error(codes.NotFound, response.ErrorCode)
	case "idempotency_conflict", "account_exists":
		return CommandResponse{}, status.Error(codes.AlreadyExists, response.ErrorCode)
	case "insufficient_funds", "balance_overflow", "invalid_state":
		return CommandResponse{}, status.Error(codes.FailedPrecondition, response.ErrorCode)
	default:
		return CommandResponse{}, status.Error(codes.InvalidArgument, response.ErrorCode)
	}
}

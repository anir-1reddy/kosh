package shard

import (
	"context"
	"sort"
	"time"

	"github.com/anirvan/kosh/ledger"
	pb "github.com/anirvan/kosh/proto/shard/v1"
	"github.com/hashicorp/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func requestProto(r ledger.PaymentRequest) *pb.PaymentRequest {
	return &pb.PaymentRequest{Id: r.ID, RequesterAccountId: r.RequesterAccountID, PayerAccountId: r.PayerAccountID,
		AmountPaise: r.AmountPaise, CreatedAtUnixNanos: r.CreatedAtNanos, State: r.State, TransferId: r.TransferID}
}

func (s *Service) CreatePaymentRequest(ctx context.Context, req *pb.CreatePaymentRequestRequest) (*pb.PaymentRequest, error) {
	r := req.GetRequest()
	if r == nil || req.GetIdempotencyKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "request and key required")
	}
	response, err := s.apply(ctx, Command{Version: CommandVersion, Type: CommandPaymentRequest,
		IdempotencyKey: "request:create:" + req.GetIdempotencyKey(), RequestAction: "create",
		PaymentRequest: &ledger.PaymentRequest{ID: r.GetId(), RequesterAccountID: r.GetRequesterAccountId(),
			PayerAccountID: r.GetPayerAccountId(), AmountPaise: r.GetAmountPaise(), CreatedAtNanos: r.GetCreatedAtUnixNanos()}})
	if err != nil {
		return nil, err
	}
	return requestProto(response.PaymentRequest), nil
}

func (s *Service) UpdatePaymentRequest(ctx context.Context, req *pb.UpdatePaymentRequestRequest) (*pb.PaymentRequest, error) {
	if req.GetId() == "" || req.GetIdempotencyKey() != req.GetId()+":"+req.GetAction() || req.GetAction() == "create" {
		return nil, status.Error(codes.InvalidArgument, "invalid request action key")
	}
	response, err := s.apply(ctx, Command{Version: CommandVersion, Type: CommandPaymentRequest, IdempotencyKey: "request:update:" + req.GetIdempotencyKey(),
		PaymentRequest: &ledger.PaymentRequest{ID: req.GetId()}, RequestAction: req.GetAction(), RequestTransferID: req.GetTransferId()})
	if err != nil {
		return nil, err
	}
	return requestProto(response.PaymentRequest), nil
}

// featureSnapshot reads through the leader barrier before inspecting the FSM.
func (s *Service) featureSnapshot(ctx context.Context) (ledger.Snapshot, error) {
	if s == nil || s.node == nil || s.fsm == nil || s.node.State() != raft.Leader {
		return ledger.Snapshot{}, status.Error(codes.FailedPrecondition, "NOT_LEADER")
	}
	timeout := 5 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
	}
	if timeout <= 0 {
		return ledger.Snapshot{}, status.Error(codes.DeadlineExceeded, "deadline exceeded")
	}
	if err := s.node.Barrier(timeout).Error(); err != nil || s.node.State() != raft.Leader {
		return ledger.Snapshot{}, status.Error(codes.FailedPrecondition, "NOT_LEADER")
	}
	return s.fsm.LedgerSnapshot(ctx)
}

func (s *Service) ListPaymentRequests(ctx context.Context, req *pb.ListPaymentRequestsRequest) (*pb.ListPaymentRequestsResponse, error) {
	if req.GetAccountId() == "" || (req.GetDirection() != "incoming" && req.GetDirection() != "outgoing") {
		return nil, status.Error(codes.InvalidArgument, "invalid request direction or account")
	}
	snap, err := s.featureSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	out := &pb.ListPaymentRequestsResponse{}
	for _, r := range snap.PaymentRequests {
		if (req.GetDirection() == "incoming" && r.PayerAccountID == req.GetAccountId()) ||
			(req.GetDirection() == "outgoing" && r.RequesterAccountID == req.GetAccountId()) {
			out.Requests = append(out.Requests, requestProto(r))
		}
	}
	return out, nil
}

func (s *Service) GetAccountInfo(ctx context.Context, req *pb.GetAccountInfoRequest) (*pb.AccountInfo, error) {
	snap, err := s.featureSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	for _, a := range snap.Accounts {
		if a.ID == req.GetAccountId() {
			return &pb.AccountInfo{AccountId: a.ID, Type: string(a.Type)}, nil
		}
	}
	return nil, status.Error(codes.NotFound, "account not found")
}

func (s *Service) ListTransactions(ctx context.Context, req *pb.ListTransactionsRequest) (*pb.ListTransactionsResponse, error) {
	if req.GetAccountId() == "" || req.GetLimit() < 1 || req.GetLimit() > 100 {
		return nil, status.Error(codes.InvalidArgument, "invalid account or limit")
	}
	snap, err := s.featureSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	found := false
	for _, a := range snap.Accounts {
		if a.ID == req.GetAccountId() {
			found = true
			break
		}
	}
	if !found {
		return nil, status.Error(codes.NotFound, "account not found")
	}
	var entries []ledger.LedgerEntry
	for _, e := range snap.Entries {
		if e.AccountID != req.GetAccountId() {
			continue
		}
		if req.GetBeforeId() != "" && (e.CreatedAtNanos > req.GetBeforeNanos() || (e.CreatedAtNanos == req.GetBeforeNanos() && e.ID >= req.GetBeforeId())) {
			continue
		}
		entries = append(entries, e)
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].CreatedAtNanos != entries[j].CreatedAtNanos {
			return entries[i].CreatedAtNanos > entries[j].CreatedAtNanos
		}
		return entries[i].ID > entries[j].ID
	})
	out := &pb.ListTransactionsResponse{}
	if len(entries) > int(req.GetLimit()) {
		out.HasMore = true
		entries = entries[:req.GetLimit()]
	}
	for _, e := range entries {
		out.Transactions = append(out.Transactions, &pb.Transaction{Id: e.ID, TransferId: e.TransferID, DeltaPaise: e.DeltaPaise, CreatedAtUnixNanos: e.CreatedAtNanos})
	}
	return out, nil
}

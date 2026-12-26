package shard

import (
	"context"

	"github.com/anirvan/kosh/ledger"
	pb "github.com/anirvan/kosh/proto/shard/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func merchantProto(m ledger.Merchant) *pb.Merchant {
	return &pb.Merchant{Id: m.ID, AccountId: m.AccountID, Name: m.Name}
}

func (s *Service) CreateMerchant(ctx context.Context, req *pb.CreateMerchantRequest) (*pb.Merchant, error) {
	m := req.GetMerchant()
	if req.GetIdempotencyKey() == "" || m == nil || m.GetId() == "" || m.GetAccountId() == "" {
		return nil, status.Error(codes.InvalidArgument, "merchant and key required")
	}
	response, err := s.apply(ctx, Command{Version: CommandVersion, Type: CommandMerchant,
		IdempotencyKey: "merchant:create:" + req.GetIdempotencyKey(), Merchant: &ledger.Merchant{ID: m.GetId(), AccountID: m.GetAccountId(), Name: m.GetName()}})
	if err != nil {
		return nil, err
	}
	return merchantProto(response.Merchant), nil
}

func (s *Service) GetMerchant(ctx context.Context, req *pb.GetMerchantRequest) (*pb.Merchant, error) {
	snap, err := s.featureSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	for _, m := range snap.Merchants {
		if m.ID == req.GetId() {
			return merchantProto(m), nil
		}
	}
	return nil, status.Error(codes.NotFound, "merchant not found")
}

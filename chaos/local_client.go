package main

import (
	"context"

	pb "github.com/anirvan/kosh/proto/shard/v1"
	"github.com/anirvan/kosh/shard"
	"github.com/anirvan/kosh/shard/testcluster"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// localClient resolves the current service on every call so restarts are visible.
type localClient struct {
	cluster *testcluster.Cluster
	index   int
	lookup  shard.DecisionLookup
}

func (c *localClient) service() (*shard.Service, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s, nil
}

func (c *localClient) CreateAccount(ctx context.Context, req *pb.CreateAccountRequest, _ ...grpc.CallOption) (*pb.CreateAccountResponse, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.CreateAccount(ctx, req)
}

func (c *localClient) GetBalance(ctx context.Context, req *pb.GetBalanceRequest, _ ...grpc.CallOption) (*pb.GetBalanceResponse, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.GetBalance(ctx, req)
}

func (c *localClient) Transfer(ctx context.Context, req *pb.TransferRequest, _ ...grpc.CallOption) (*pb.TransferResponse, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.Transfer(ctx, req)
}

func (c *localClient) Prepare(ctx context.Context, req *pb.PrepareRequest, _ ...grpc.CallOption) (*pb.PrepareResponse, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.Prepare(ctx, req)
}

func (c *localClient) Decide(ctx context.Context, req *pb.DecideRequest, _ ...grpc.CallOption) (*pb.DecideResponse, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.Decide(ctx, req)
}

func (c *localClient) Commit(ctx context.Context, req *pb.CommitRequest, _ ...grpc.CallOption) (*pb.CommitResponse, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.Commit(ctx, req)
}

func (c *localClient) Abort(ctx context.Context, req *pb.AbortRequest, _ ...grpc.CallOption) (*pb.AbortResponse, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.Abort(ctx, req)
}

func (c *localClient) GetDecision(ctx context.Context, req *pb.GetDecisionRequest, _ ...grpc.CallOption) (*pb.GetDecisionResponse, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.GetDecision(ctx, req)
}

func (c *localClient) GetTransferStatus(ctx context.Context, req *pb.GetDecisionRequest, _ ...grpc.CallOption) (*pb.GetDecisionResponse, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.GetTransferStatus(ctx, req)
}

func (c *localClient) CreatePaymentRequest(ctx context.Context, req *pb.CreatePaymentRequestRequest, _ ...grpc.CallOption) (*pb.PaymentRequest, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.CreatePaymentRequest(ctx, req)
}

func (c *localClient) UpdatePaymentRequest(ctx context.Context, req *pb.UpdatePaymentRequestRequest, _ ...grpc.CallOption) (*pb.PaymentRequest, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.UpdatePaymentRequest(ctx, req)
}

func (c *localClient) ListPaymentRequests(ctx context.Context, req *pb.ListPaymentRequestsRequest, _ ...grpc.CallOption) (*pb.ListPaymentRequestsResponse, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.ListPaymentRequests(ctx, req)
}

func (c *localClient) GetAccountInfo(ctx context.Context, req *pb.GetAccountInfoRequest, _ ...grpc.CallOption) (*pb.AccountInfo, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.GetAccountInfo(ctx, req)
}

func (c *localClient) ListTransactions(ctx context.Context, req *pb.ListTransactionsRequest, _ ...grpc.CallOption) (*pb.ListTransactionsResponse, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.ListTransactions(ctx, req)
}

func (c *localClient) CreateMerchant(ctx context.Context, req *pb.CreateMerchantRequest, _ ...grpc.CallOption) (*pb.Merchant, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.CreateMerchant(ctx, req)
}

func (c *localClient) GetMerchant(ctx context.Context, req *pb.GetMerchantRequest, _ ...grpc.CallOption) (*pb.Merchant, error) {
	s, err := c.service()
	if err != nil {
		return nil, err
	}
	return s.GetMerchant(ctx, req)
}

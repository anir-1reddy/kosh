package gateway_test

import (
	"context"
	"testing"
	"time"

	"github.com/anirvan/kosh/gateway"
	"github.com/anirvan/kosh/ledger"
	pb "github.com/anirvan/kosh/proto/shard/v1"
	"github.com/anirvan/kosh/shard/testcluster"
	"google.golang.org/grpc"
)

// Force recovery's abort to land just before the coordinator's decision.
type abortDecisionClient struct{ *featureClient }

func (c *abortDecisionClient) Decide(ctx context.Context, req *pb.DecideRequest, _ ...grpc.CallOption) (*pb.DecideResponse, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, err
	}
	if _, err := s.GetDecision(ctx, &pb.GetDecisionRequest{TransferId: req.GetTransferId()}); err != nil {
		return nil, err
	}
	return s.Decide(ctx, req)
}

func TestTransferReturnsDurableAbortWhenRecoveryWins(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var client *gateway.ShardClient
	lookup := func(ctx context.Context, group, id string) (ledger.TransferState, error) {
		return client.GetTransferDecision(ctx, group, id)
	}
	var nodes [2][]pb.ShardServiceClient
	for group := range nodes {
		c, err := testcluster.New(3)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if _, err := c.WaitForLeader(ctx); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 3; i++ {
			nodes[group] = append(nodes[group], &abortDecisionClient{&featureClient{cluster: c, index: i, lookup: lookup}})
		}
	}
	var err error
	client, err = gateway.NewShardClient(nodes[:])
	if err != nil {
		t.Fatal(err)
	}
	p, err := gateway.NewCrossShardPayments(client)
	if err != nil {
		t.Fatal(err)
	}
	router, _ := gateway.NewRouter(2)
	var accounts [2]string
	for _, id := range []string{"alice", "bob", "carol", "dave", "eve", "frank"} {
		group, _ := router.ShardFor(id)
		accounts[group] = id
	}
	if accounts[0] == "" || accounts[1] == "" {
		t.Fatal("missing shard account")
	}
	for _, id := range accounts {
		if _, err := p.CreateAccount(ctx, &pb.CreateAccountRequest{IdempotencyKey: "create-" + id, AccountId: id, Type: pb.AccountType_ACCOUNT_TYPE_USER, OpeningBalancePaise: 1000}); err != nil {
			t.Fatal(err)
		}
	}
	req := &pb.TransferRequest{IdempotencyKey: "abort-race", FromAccountId: accounts[0], ToAccountId: accounts[1], AmountPaise: 10, CreatedAtUnixNanos: time.Now().UnixNano()}
	for i := 0; i < 2; i++ {
		result, err := p.Transfer(ctx, req)
		if err != nil || result.GetState() != pb.TransferState_TRANSFER_STATE_ABORTED {
			t.Fatalf("transfer = %v, %v", result, err)
		}
	}
	balance, err := p.GetBalance(ctx, &pb.GetBalanceRequest{AccountId: accounts[0]})
	if err != nil || balance.GetBalancePaise() != 1000 || balance.GetHeldPaise() != 0 {
		t.Fatalf("balance = %v, %v", balance, err)
	}
}

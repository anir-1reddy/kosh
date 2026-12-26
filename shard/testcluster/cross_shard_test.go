package testcluster_test

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/anirvan/kosh/gateway"
	"github.com/anirvan/kosh/internal/invariant"
	"github.com/anirvan/kosh/ledger"
	pb "github.com/anirvan/kosh/proto/shard/v1"
	"github.com/anirvan/kosh/shard"
	"github.com/anirvan/kosh/shard/testcluster"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type localClient struct {
	pb.ShardServiceClient
	service *shard.Service
}

func (c *localClient) CreateAccount(ctx context.Context, r *pb.CreateAccountRequest, _ ...grpc.CallOption) (*pb.CreateAccountResponse, error) {
	return c.service.CreateAccount(ctx, r)
}
func (c *localClient) GetBalance(ctx context.Context, r *pb.GetBalanceRequest, _ ...grpc.CallOption) (*pb.GetBalanceResponse, error) {
	return c.service.GetBalance(ctx, r)
}
func (c *localClient) Transfer(ctx context.Context, r *pb.TransferRequest, _ ...grpc.CallOption) (*pb.TransferResponse, error) {
	return c.service.Transfer(ctx, r)
}
func (c *localClient) Prepare(ctx context.Context, r *pb.PrepareRequest, _ ...grpc.CallOption) (*pb.PrepareResponse, error) {
	return c.service.Prepare(ctx, r)
}
func (c *localClient) Decide(ctx context.Context, r *pb.DecideRequest, _ ...grpc.CallOption) (*pb.DecideResponse, error) {
	return c.service.Decide(ctx, r)
}
func (c *localClient) Commit(ctx context.Context, r *pb.CommitRequest, _ ...grpc.CallOption) (*pb.CommitResponse, error) {
	return c.service.Commit(ctx, r)
}
func (c *localClient) Abort(ctx context.Context, r *pb.AbortRequest, _ ...grpc.CallOption) (*pb.AbortResponse, error) {
	return c.service.Abort(ctx, r)
}
func (c *localClient) GetDecision(ctx context.Context, r *pb.GetDecisionRequest, _ ...grpc.CallOption) (*pb.GetDecisionResponse, error) {
	return c.service.GetDecision(ctx, r)
}
func (c *localClient) GetTransferStatus(ctx context.Context, r *pb.GetDecisionRequest, _ ...grpc.CallOption) (*pb.GetDecisionResponse, error) {
	return c.service.GetTransferStatus(ctx, r)
}

type crossFixture struct {
	clusters [2]*testcluster.Cluster
	nodes    [2][3]*localClient
	client   *gateway.ShardClient
	payments *gateway.Payments
	accounts [2]string
}

func newCrossFixture(t *testing.T, ctx context.Context) *crossFixture {
	t.Helper()
	f := &crossFixture{}
	var clients [2][]pb.ShardServiceClient
	lookup := func(ctx context.Context, s, id string) (ledger.TransferState, error) {
		return f.client.GetTransferDecision(ctx, s, id)
	}
	for s := range f.clusters {
		c, err := testcluster.New(3)
		if err != nil {
			t.Fatal(err)
		}
		f.clusters[s] = c
		t.Cleanup(c.Close)
		if _, err := c.WaitForLeader(ctx); err != nil {
			t.Fatal(err)
		}
		for n := 0; n < 3; n++ {
			service, err := c.Service(n, lookup)
			if err != nil {
				t.Fatal(err)
			}
			f.nodes[s][n] = &localClient{service: service}
			clients[s] = append(clients[s], f.nodes[s][n])
		}
	}
	var err error
	f.client, err = gateway.NewShardClient(clients[:])
	if err != nil {
		t.Fatal(err)
	}
	f.payments, err = gateway.NewCrossShardPayments(f.client)
	if err != nil {
		t.Fatal(err)
	}
	router, _ := gateway.NewRouter(2)
	for i := 0; f.accounts[0] == "" || f.accounts[1] == ""; i++ {
		id := fmt.Sprintf("cross-account-%d", i)
		s, _ := router.ShardFor(id)
		f.accounts[s] = id
	}
	for _, id := range f.accounts {
		_, err := f.payments.CreateAccount(ctx, &pb.CreateAccountRequest{
			IdempotencyKey: "create-" + id, AccountId: id, Type: pb.AccountType_ACCOUNT_TYPE_USER,
			OpeningBalancePaise: 10_000_000, CreatedAtUnixNanos: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func (f *crossFixture) leader(t *testing.T, ctx context.Context, s int) (int, *shard.Service) {
	t.Helper()
	n, err := f.clusters[s].WaitForLeader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return n, f.nodes[s][n].service
}

func (f *crossFixture) snapshot(t *testing.T, ctx context.Context) ledger.Snapshot {
	t.Helper()
	var all ledger.Snapshot
	for _, c := range f.clusters {
		n, err := c.WaitForLeader(ctx)
		if err != nil {
			t.Fatal(err)
		}
		part, err := c.StateSnapshot(n)
		if err != nil {
			t.Fatal(err)
		}
		all.Accounts = append(all.Accounts, part.Accounts...)
		all.Holds = append(all.Holds, part.Holds...)
		all.Entries = append(all.Entries, part.Entries...)
		all.Transfers = append(all.Transfers, part.Transfers...)
	}
	return all
}

func (f *crossFixture) check(t *testing.T, ctx context.Context) ledger.Snapshot {
	t.Helper()
	all := f.snapshot(t, ctx)
	if err := invariant.Check(all, 20_000_000, time.Now().UnixNano(), -1); err != nil {
		t.Fatalf("conservation: %v", err)
	}
	return all
}
func (f *crossFixture) recover(ctx context.Context) func() {
	run, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for s := range f.nodes {
		for _, node := range f.nodes[s] {
			wg.Add(1)
			go func(service *shard.Service) {
				defer wg.Done()
				_ = service.RunRecovery(run, f.client, 10*time.Millisecond, 100*time.Millisecond)
			}(node.service)
		}
	}
	return func() { cancel(); wg.Wait() }
}

func TestCrossShardCrashMatrix(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	f := newCrossFixture(t, ctx)
	rng := rand.New(rand.NewSource(29))
	for row := 0; row < 7; row++ {
		t.Run(fmt.Sprintf("row_%d", row), func(t *testing.T) {
			for iteration := 0; iteration < 20; iteration++ {
				id := fmt.Sprintf("0:crash-%d-%d", row, iteration)
				key := fmt.Sprintf("crash-%d-%d", row, iteration)
				at := time.Now().Add(-time.Second).UnixNano()
				debit := &pb.PrepareRequest{
					TransferId: id, IdempotencyKey: key, AccountId: f.accounts[0],
					FromAccountId: f.accounts[0], ToAccountId: f.accounts[1],
					FromShard: "0", ToShard: "1", AmountPaise: 10,
					Direction: pb.TransferDirection_TRANSFER_DIRECTION_DEBIT, CreatedAtUnixNanos: at,
				}
				credit := &pb.PrepareRequest{
					TransferId: id, IdempotencyKey: key, AccountId: f.accounts[1],
					FromAccountId: f.accounts[0], ToAccountId: f.accounts[1],
					FromShard: "0", ToShard: "1", AmountPaise: 10,
					Direction: pb.TransferDirection_TRANSFER_DIRECTION_CREDIT, CreatedAtUnixNanos: at,
				}
				f.check(t, ctx)
				if row == 0 {
					req := &pb.TransferRequest{IdempotencyKey: key, FromAccountId: f.accounts[0], ToAccountId: f.accounts[1], AmountPaise: 10}
					for n := 0; n < 2; n++ {
						resp, err := f.payments.Transfer(ctx, req)
						if err != nil || resp.GetState() != pb.TransferState_TRANSFER_STATE_DONE {
							t.Fatalf("retry: %v, %v", resp, err)
						}
					}
					f.check(t, ctx)
					continue
				}
				stage := row
				if row == 5 || row == 6 {
					stage = 1 + iteration%4
				}
				leader, d := f.leader(t, ctx, 0)
				_, c := f.leader(t, ctx, 1)
				if r, err := d.Prepare(ctx, debit); err != nil || !r.GetVoteYes() {
					t.Fatalf("debit prepare: %v, %v", r, err)
				}
				f.check(t, ctx)
				if stage >= 2 {
					if r, err := c.Prepare(ctx, credit); err != nil || !r.GetVoteYes() {
						t.Fatalf("credit prepare: %v, %v", r, err)
					}
					f.check(t, ctx)
					if row == 2 {
						_, err := c.Abort(ctx, &pb.AbortRequest{TransferId: id})
						if status.Code(err) != codes.FailedPrecondition {
							t.Fatalf("credit aborted without decision: %v", err)
						}
					}
				}
				if stage >= 3 {
					if _, err := d.Decide(ctx, &pb.DecideRequest{TransferId: id, Decision: pb.TransferDecision_TRANSFER_DECISION_COMMIT}); err != nil {
						t.Fatal(err)
					}
					f.check(t, ctx)
				}
				if stage == 4 {
					if _, err := c.Commit(ctx, &pb.CommitRequest{TransferId: id}); err != nil {
						t.Fatal(err)
					}
					f.check(t, ctx)
				}
				// Rows 5 and 6 stop the gateway after commit. Row 6 also kills the debit leader.
				if row == 6 {
					if err := f.clusters[0].Kill(leader); err != nil {
						t.Fatal(err)
					}
				}
				time.Sleep(time.Duration(rng.Intn(4)) * time.Millisecond)
				stop := f.recover(ctx)
				want := ledger.TransferStateDone
				if stage <= 2 {
					want = ledger.TransferStateAborted
				}
				deadline := time.Now().Add(10 * time.Second)
				for {
					snapshot := f.snapshot(t, ctx)
					var ds, cs ledger.TransferState
					for _, r := range snapshot.Transfers {
						if r.ID == id {
							if r.Direction == ledger.DirectionDebit {
								ds = r.State
							} else {
								cs = r.State
							}
						}
					}
					if ds == want && (cs == "" || cs == want) {
						break
					}
					if time.Now().After(deadline) {
						stop()
						t.Fatalf("transfer %s states %s/%s, want %s", id, ds, cs, want)
					}
					time.Sleep(10 * time.Millisecond)
				}
				stop()
				if row == 6 {
					if err := f.clusters[0].Restart(leader); err != nil {
						t.Fatal(err)
					}
					lookup := func(ctx context.Context, s, id string) (ledger.TransferState, error) {
						return f.client.GetTransferDecision(ctx, s, id)
					}
					service, err := f.clusters[0].Service(leader, lookup)
					if err != nil {
						t.Fatal(err)
					}
					f.nodes[0][leader].service = service
				}
				f.check(t, ctx)
			}
		})
	}
}

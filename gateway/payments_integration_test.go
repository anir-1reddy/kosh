package gateway_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/anirvan/kosh/gateway"
	"github.com/anirvan/kosh/internal/invariant"
	shardv1 "github.com/anirvan/kosh/proto/shard/v1"
	"github.com/anirvan/kosh/shard"
	"github.com/anirvan/kosh/shard/testcluster"
	"google.golang.org/grpc"
)

// localClient calls the real shard service in process.
type localClient struct {
	shardv1.ShardServiceClient
	service        *shard.Service
	beforeTransfer func()
}

func (c *localClient) CreateAccount(ctx context.Context, req *shardv1.CreateAccountRequest, _ ...grpc.CallOption) (*shardv1.CreateAccountResponse, error) {
	return c.service.CreateAccount(ctx, req)
}

func (c *localClient) GetBalance(ctx context.Context, req *shardv1.GetBalanceRequest, _ ...grpc.CallOption) (*shardv1.GetBalanceResponse, error) {
	return c.service.GetBalance(ctx, req)
}

func (c *localClient) Transfer(ctx context.Context, req *shardv1.TransferRequest, _ ...grpc.CallOption) (*shardv1.TransferResponse, error) {
	if c.beforeTransfer != nil {
		c.beforeTransfer()
		c.beforeTransfer = nil
	}
	return c.service.Transfer(ctx, req)
}

func TestTwoShardPayments(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	const opening = int64(1_000_000)
	var clusters [2]*testcluster.Cluster
	var leaders [2]int
	var nodes [2][]shardv1.ShardServiceClient
	var first [2]*localClient
	for i := range clusters {
		cluster, err := testcluster.New(3)
		if err != nil {
			t.Fatal(err)
		}
		defer cluster.Close()
		clusters[i] = cluster
		leader, err := cluster.WaitForLeader(ctx)
		if err != nil {
			t.Fatal(err)
		}
		leaders[i] = leader
		for offset := 0; offset < 3; offset++ {
			service, err := cluster.Service((leader + offset) % 3)
			if err != nil {
				t.Fatal(err)
			}
			node := &localClient{service: service}
			if offset == 0 {
				first[i] = node
			}
			nodes[i] = append(nodes[i], node)
		}
	}
	client, err := gateway.NewShardClient(nodes[:])
	if err != nil {
		t.Fatal(err)
	}
	payments, err := gateway.NewPayments(client)
	if err != nil {
		t.Fatal(err)
	}
	router, err := gateway.NewRouter(2)
	if err != nil {
		t.Fatal(err)
	}
	var accounts [2][]string
	var distribution [2]int
	for i := 0; i < 1000; i++ {
		id := fmt.Sprintf("account-%04d", i)
		s, err := router.ShardFor(id)
		if err != nil {
			t.Fatal(err)
		}
		distribution[s]++
		if i >= 200 {
			continue
		}
		_, err = payments.CreateAccount(ctx, &shardv1.CreateAccountRequest{
			IdempotencyKey: "create-" + id, AccountId: id, Type: shardv1.AccountType_ACCOUNT_TYPE_USER,
			OpeningBalancePaise: opening, CreatedAtUnixNanos: 1,
		})
		if err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		accounts[s] = append(accounts[s], id)
	}
	for s, count := range distribution {
		if count < 400 || count > 600 || len(accounts[s]) < 2 {
			t.Fatalf("shard %d distribution = %d of 1000, created %d", s, count, len(accounts[s]))
		}
	}
	handler := payments.Handler()
	post := func(key, from, to string) int {
		t.Helper()
		bodyBytes, err := json.Marshal(map[string]any{"from_account_id": from, "to_account_id": to, "amount_paise": 10})
		if err != nil {
			t.Fatal(err)
		}
		body := string(bodyBytes)
		req := httptest.NewRequest(http.MethodPost, "/transfers", strings.NewReader(body)).WithContext(ctx)
		req.Header.Set("Idempotency-Key", key)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != http.StatusOK && res.Code != http.StatusNotImplemented {
			t.Fatalf("transfer %s: HTTP %d: %s", key, res.Code, res.Body.String())
		}
		return res.Code
	}
	rng := rand.New(rand.NewSource(17))
	var transfers [2]int
	var cross int
	for i := 0; i < 100; i++ {
		fromShard, toShard := rng.Intn(2), rng.Intn(2)
		from := accounts[fromShard][rng.Intn(len(accounts[fromShard]))]
		to := accounts[toShard][rng.Intn(len(accounts[toShard]))]
		if from == to {
			to = accounts[toShard][(indexOf(accounts[toShard], to)+1)%len(accounts[toShard])]
		}
		code := post(fmt.Sprintf("payment-%d", i), from, to)
		if fromShard != toShard {
			if code != http.StatusNotImplemented {
				t.Fatalf("cross shard status = %d", code)
			}
			cross++
		} else {
			if code != http.StatusOK {
				t.Fatalf("same shard status = %d", code)
			}
			transfers[fromShard]++
		}
	}
	if cross == 0 || transfers[0]+transfers[1] == 0 {
		t.Fatal("missing transfer cases")
	}

	// Kill the leader as the first request reaches it, then retry the same key.
	first[0].beforeTransfer = func() {
		if err := clusters[0].Kill(leaders[0]); err != nil {
			t.Fatal(err)
		}
	}
	from, to := accounts[0][0], accounts[0][1]
	for i := 0; i < 2; i++ {
		if code := post("failover-payment", from, to); code != http.StatusOK {
			t.Fatalf("failover status = %d", code)
		}
	}
	transfers[0]++

	// Recreate the gateway using the same shard clients and read the balance.
	restarted, err := gateway.NewPayments(client)
	if err != nil {
		t.Fatal(err)
	}
	res := httptest.NewRecorder()
	restarted.Handler().ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/balances/"+from, nil).WithContext(ctx))
	var balance shardv1.GetBalanceResponse
	if res.Code != http.StatusOK || json.Unmarshal(res.Body.Bytes(), &balance) != nil || balance.GetAccountId() != from {
		t.Fatalf("balance after gateway restart: HTTP %d: %s", res.Code, res.Body.String())
	}

	for s, cluster := range clusters {
		leader, err := cluster.WaitForLeader(ctx)
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := cluster.StateSnapshot(leader)
		if err != nil {
			t.Fatal(err)
		}
		if err := invariant.Check(snapshot, int64(len(accounts[s]))*opening, 0, 0); err != nil {
			t.Fatalf("shard %d: %v", s, err)
		}
		if len(snapshot.Entries) != 2*transfers[s] {
			t.Fatalf("shard %d: got %d entries, want %d", s, len(snapshot.Entries), 2*transfers[s])
		}
	}
}

func indexOf(ids []string, id string) int {
	for i, candidate := range ids {
		if candidate == id {
			return i
		}
	}
	return -1
}

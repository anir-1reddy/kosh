package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/anirvan/kosh/gateway"
	"github.com/anirvan/kosh/ledger"
	pb "github.com/anirvan/kosh/proto/shard/v1"
	"github.com/anirvan/kosh/shard"
	"github.com/anirvan/kosh/shard/testcluster"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type featureClient struct {
	cluster *testcluster.Cluster
	index   int
	lookup  shard.DecisionLookup
}

func (c *featureClient) CreateAccount(ctx context.Context, req *pb.CreateAccountRequest, _ ...grpc.CallOption) (*pb.CreateAccountResponse, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.CreateAccount(ctx, req)
}

func (c *featureClient) GetBalance(ctx context.Context, req *pb.GetBalanceRequest, _ ...grpc.CallOption) (*pb.GetBalanceResponse, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.GetBalance(ctx, req)
}

func (c *featureClient) Transfer(ctx context.Context, req *pb.TransferRequest, _ ...grpc.CallOption) (*pb.TransferResponse, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.Transfer(ctx, req)
}

func (c *featureClient) Prepare(ctx context.Context, req *pb.PrepareRequest, _ ...grpc.CallOption) (*pb.PrepareResponse, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.Prepare(ctx, req)
}

func (c *featureClient) Decide(ctx context.Context, req *pb.DecideRequest, _ ...grpc.CallOption) (*pb.DecideResponse, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.Decide(ctx, req)
}

func (c *featureClient) Commit(ctx context.Context, req *pb.CommitRequest, _ ...grpc.CallOption) (*pb.CommitResponse, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.Commit(ctx, req)
}

func (c *featureClient) Abort(ctx context.Context, req *pb.AbortRequest, _ ...grpc.CallOption) (*pb.AbortResponse, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.Abort(ctx, req)
}

func (c *featureClient) GetDecision(ctx context.Context, req *pb.GetDecisionRequest, _ ...grpc.CallOption) (*pb.GetDecisionResponse, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.GetDecision(ctx, req)
}

func (c *featureClient) GetTransferStatus(ctx context.Context, req *pb.GetDecisionRequest, _ ...grpc.CallOption) (*pb.GetDecisionResponse, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.GetTransferStatus(ctx, req)
}

func (c *featureClient) CreatePaymentRequest(ctx context.Context, req *pb.CreatePaymentRequestRequest, _ ...grpc.CallOption) (*pb.PaymentRequest, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.CreatePaymentRequest(ctx, req)
}

func (c *featureClient) UpdatePaymentRequest(ctx context.Context, req *pb.UpdatePaymentRequestRequest, _ ...grpc.CallOption) (*pb.PaymentRequest, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.UpdatePaymentRequest(ctx, req)
}

func (c *featureClient) ListPaymentRequests(ctx context.Context, req *pb.ListPaymentRequestsRequest, _ ...grpc.CallOption) (*pb.ListPaymentRequestsResponse, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.ListPaymentRequests(ctx, req)
}

func (c *featureClient) GetAccountInfo(ctx context.Context, req *pb.GetAccountInfoRequest, _ ...grpc.CallOption) (*pb.AccountInfo, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.GetAccountInfo(ctx, req)
}

func (c *featureClient) ListTransactions(ctx context.Context, req *pb.ListTransactionsRequest, _ ...grpc.CallOption) (*pb.ListTransactionsResponse, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.ListTransactions(ctx, req)
}

func TestPaymentFeatures(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var clusters [2]*testcluster.Cluster
	var nodes [2][]pb.ShardServiceClient
	var client *gateway.ShardClient
	lookup := func(ctx context.Context, group, id string) (ledger.TransferState, error) {
		return client.GetTransferDecision(ctx, group, id)
	}
	for g := range clusters {
		c, err := testcluster.New(3)
		if err != nil {
			t.Fatal(err)
		}
		clusters[g] = c
		defer c.Close()
		if _, err := c.WaitForLeader(ctx); err != nil {
			t.Fatal(err)
		}
		for n := 0; n < 3; n++ {
			nodes[g] = append(nodes[g], &featureClient{cluster: c, index: n, lookup: lookup})
		}
	}
	var err error
	client, err = gateway.NewShardClient(nodes[:])
	if err != nil {
		t.Fatal(err)
	}
	payments, err := gateway.NewCrossShardPayments(client)
	if err != nil {
		t.Fatal(err)
	}
	router, _ := gateway.NewRouter(2)
	var ids [2][]string
	for i := 0; len(ids[0]) < 3 || len(ids[1]) < 3; i++ {
		id := fmt.Sprintf("feature-account-%d", i)
		g, _ := router.ShardFor(id)
		if len(ids[g]) < 3 {
			ids[g] = append(ids[g], id)
		}
	}
	for _, group := range ids {
		for _, id := range group[:2] {
			_, err := payments.CreateAccount(ctx, &pb.CreateAccountRequest{IdempotencyKey: "create-" + id,
				AccountId: id, Type: pb.AccountType_ACCOUNT_TYPE_USER, OpeningBalancePaise: 10000, CreatedAtUnixNanos: 1})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	handler := payments.Handler()
	call := func(method, path, key string, body any, want int, result any) {
		t.Helper()
		var data []byte
		if body != nil {
			data, err = json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
		}
		req := httptest.NewRequest(method, path, bytes.NewReader(data)).WithContext(ctx)
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != want {
			t.Fatalf("%s %s: got %d %s, want %d", method, path, res.Code, res.Body.String(), want)
		}
		if result != nil {
			if err := json.Unmarshal(res.Body.Bytes(), result); err != nil {
				t.Fatal(err)
			}
		}
	}
	call(http.MethodPost, "/accounts", "web-account-create", map[string]any{"account_id": "web-account", "owner_name": "New wallet"}, http.StatusCreated, nil)
	call(http.MethodPost, "/accounts", "web-account-create", map[string]any{"account_id": "web-account", "owner_name": "New wallet"}, http.StatusCreated, nil)
	payer := ids[0][0]
	var firstRequestID string
	for g := 0; g < 2; g++ {
		body := map[string]any{"requester_account_id": ids[g][1], "payer_account_id": payer, "amount_paise": 100}
		var req pb.PaymentRequest
		call(http.MethodPost, "/requests", fmt.Sprintf("request-%d", g), body, 200, &req)
		var retry pb.PaymentRequest
		call(http.MethodPost, "/requests", fmt.Sprintf("request-%d", g), body, 200, &retry)
		if req.GetId() != retry.GetId() {
			t.Fatal("create retry changed ID")
		}
		if g == 0 {
			firstRequestID = req.GetId()
			call(http.MethodPost, "/requests", "request-0", map[string]any{"requester_account_id": ids[g][1], "payer_account_id": payer, "amount_paise": 101}, 409, nil)
		}
		for i := 0; i < 2; i++ {
			var approved pb.PaymentRequest
			call(http.MethodPost, "/requests/"+req.GetId()+"/approve", "", nil, 200, &approved)
			if approved.GetState() != "APPROVED" {
				t.Fatalf("approval: %v", &approved)
			}
		}
		call(http.MethodPost, "/requests/"+req.GetId()+"/decline", "", nil, 409, nil)
	}
	leader, err := clusters[0].WaitForLeader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := clusters[0].Kill(leader); err != nil {
		t.Fatal(err)
	}
	if _, err := clusters[0].WaitForLeader(ctx); err != nil {
		t.Fatal(err)
	}
	var afterFailover pb.PaymentRequest
	call(http.MethodPost, "/requests/"+firstRequestID+"/approve", "", nil, 200, &afterFailover)
	if afterFailover.GetState() != "APPROVED" {
		t.Fatal(&afterFailover)
	}
	if err := clusters[0].Restart(leader); err != nil {
		t.Fatal(err)
	}
	var incoming pb.ListPaymentRequestsResponse
	call(http.MethodGet, "/requests?direction=incoming&account_id="+payer, "", nil, 200, &incoming)
	if len(incoming.GetRequests()) != 2 {
		t.Fatalf("incoming: %v", &incoming)
	}
	var outgoing pb.ListPaymentRequestsResponse
	call(http.MethodGet, "/requests?direction=outgoing&account_id="+ids[1][1], "", nil, 200, &outgoing)
	if len(outgoing.GetRequests()) != 1 {
		t.Fatalf("outgoing: %v", &outgoing)
	}

	var declined pb.PaymentRequest
	call(http.MethodPost, "/requests", "decline-test", map[string]any{"requester_account_id": ids[0][1], "payer_account_id": payer, "amount_paise": 50}, 200, &declined)
	for i := 0; i < 2; i++ {
		call(http.MethodPost, "/requests/"+declined.GetId()+"/decline", "", nil, 200, &declined)
		if declined.GetState() != "DECLINED" {
			t.Fatal(&declined)
		}
	}
	call(http.MethodPost, "/requests/"+declined.GetId()+"/approve", "", nil, 409, nil)

	for g := 0; g < 2; g++ {
		merchant := fmt.Sprintf("shop-%d", g)
		// The merchant ID and its payment account can live on different shards.
		call(http.MethodPost, "/merchants", fmt.Sprintf("merchant-%d", g), map[string]any{"merchant_id": merchant, "account_id": ids[g][2], "name": "Shop"}, 200, nil)
		var qr map[string]string
		call(http.MethodGet, "/merchants/"+merchant+"/qr?amount_paise=25", "", nil, 200, &qr)
		if qr["payload"] == "" {
			t.Fatal("missing QR payload")
		}
		for i := 0; i < 2; i++ {
			call(http.MethodPost, "/merchants/"+merchant+"/pay", fmt.Sprintf("merchant-pay-%d", g), map[string]any{"payer_account_id": payer, "amount_paise": 25}, 200, nil)
		}
	}
	call(http.MethodGet, "/merchants/"+payer+"/qr", "", nil, 404, nil)
	call(http.MethodGet, "/transactions?account_id="+payer+"&cursor=invalid", "", nil, 400, nil)
	var first struct {
		Transactions []pb.Transaction `json:"transactions"`
		Next         string           `json:"next_cursor"`
	}
	call(http.MethodGet, "/transactions?account_id="+payer+"&limit=2", "", nil, 200, &first)
	if len(first.Transactions) != 2 || first.Next == "" {
		t.Fatalf("first page: %+v", first)
	}
	var second struct {
		Transactions []pb.Transaction `json:"transactions"`
		Next         string           `json:"next_cursor"`
	}
	call(http.MethodGet, "/transactions?account_id="+payer+"&limit=2&cursor="+first.Next, "", nil, 200, &second)
	if len(second.Transactions) != 2 || second.Next != "" {
		t.Fatalf("second page: %+v", second)
	}
	seen := map[string]bool{}
	for _, page := range [][]pb.Transaction{first.Transactions, second.Transactions} {
		for i := range page {
			tx := &page[i]
			if seen[tx.GetId()] {
				t.Fatalf("duplicate transaction %s", tx.GetId())
			}
			seen[tx.GetId()] = true
		}
	}
	balance, err := payments.GetBalance(ctx, &pb.GetBalanceRequest{AccountId: payer})
	if err != nil || balance.GetBalancePaise() != 9750 {
		t.Fatalf("payer balance: %v, %v", balance, err)
	}
}

func (c *featureClient) CreateMerchant(ctx context.Context, req *pb.CreateMerchantRequest, _ ...grpc.CallOption) (*pb.Merchant, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.CreateMerchant(ctx, req)
}

func (c *featureClient) GetMerchant(ctx context.Context, req *pb.GetMerchantRequest, _ ...grpc.CallOption) (*pb.Merchant, error) {
	s, err := c.cluster.Service(c.index, c.lookup)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return s.GetMerchant(ctx, req)
}

package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	pb "github.com/anirvan/kosh/proto/shard/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (p *Payments) createRequest(ctx context.Context, key, requester, payer string, amount int64) (*pb.PaymentRequest, error) {
	if key == "" || requester == "" || payer == "" || requester == payer || amount <= 0 {
		return nil, ErrInvalidRequest
	}
	group, err := p.router.ShardFor(requester)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256([]byte(key))
	id := fmt.Sprintf("%d:%s", group, hex.EncodeToString(hash[:]))
	req := &pb.CreatePaymentRequestRequest{IdempotencyKey: key, Request: &pb.PaymentRequest{
		Id: id, RequesterAccountId: requester, PayerAccountId: payer, AmountPaise: amount, CreatedAtUnixNanos: time.Now().UnixNano(),
	}}
	return callShard(ctx, p.client, group, func(ctx context.Context, n pb.ShardServiceClient) (*pb.PaymentRequest, error) {
		return n.CreatePaymentRequest(ctx, req)
	})
}

func (p *Payments) requestShard(id string) (int, error) {
	prefix, digest, ok := strings.Cut(id, ":")
	if !ok || len(digest) != sha256.Size*2 {
		return 0, ErrInvalidRequest
	}
	if _, err := hex.DecodeString(digest); err != nil {
		return 0, ErrInvalidRequest
	}
	group, err := strconv.Atoi(prefix)
	if err != nil || group < 0 || group >= len(p.client.nodes) || strconv.Itoa(group) != prefix {
		return 0, ErrInvalidRequest
	}
	return group, nil
}

func (p *Payments) updateRequest(ctx context.Context, id, action, transferID string) (*pb.PaymentRequest, error) {
	group, err := p.requestShard(id)
	if err != nil {
		return nil, err
	}
	req := &pb.UpdatePaymentRequestRequest{Id: id, Action: action, TransferId: transferID, IdempotencyKey: id + ":" + action}
	return callShard(ctx, p.client, group, func(ctx context.Context, n pb.ShardServiceClient) (*pb.PaymentRequest, error) {
		return n.UpdatePaymentRequest(ctx, req)
	})
}

func (p *Payments) approveRequest(ctx context.Context, id string) (*pb.PaymentRequest, error) {
	r, err := p.updateRequest(ctx, id, "begin", "")
	if err != nil {
		return nil, err
	}
	// A completed retry returns the stored result of the same transfer.
	transfer, err := p.Transfer(ctx, &pb.TransferRequest{IdempotencyKey: id, FromAccountId: r.GetPayerAccountId(),
		ToAccountId: r.GetRequesterAccountId(), AmountPaise: r.GetAmountPaise(), CreatedAtUnixNanos: r.GetCreatedAtUnixNanos()})
	if err != nil {
		return nil, err
	}
	action := "approve"
	if transfer.GetState() == pb.TransferState_TRANSFER_STATE_ABORTED {
		action = "fail"
	}
	if transfer.GetState() != pb.TransferState_TRANSFER_STATE_DONE && action != "fail" {
		return nil, ErrInvalidRequest
	}
	return p.updateRequest(ctx, id, action, transfer.GetTransferId())
}

func (p *Payments) listRequests(ctx context.Context, account, direction string) ([]*pb.PaymentRequest, error) {
	if account == "" || (direction != "incoming" && direction != "outgoing") {
		return nil, ErrInvalidRequest
	}
	var all []*pb.PaymentRequest
	for group := range p.client.nodes {
		r, err := callShard(ctx, p.client, group, func(ctx context.Context, n pb.ShardServiceClient) (*pb.ListPaymentRequestsResponse, error) {
			return n.ListPaymentRequests(ctx, &pb.ListPaymentRequestsRequest{AccountId: account, Direction: direction})
		})
		if err != nil {
			return nil, err
		}
		all = append(all, r.GetRequests()...)
	}
	return all, nil
}

func (p *Payments) accountInfo(ctx context.Context, id string) (*pb.AccountInfo, error) {
	group, err := p.router.ShardFor(id)
	if err != nil {
		return nil, err
	}
	r, err := callShard(ctx, p.client, group, func(ctx context.Context, n pb.ShardServiceClient) (*pb.AccountInfo, error) {
		return n.GetAccountInfo(ctx, &pb.GetAccountInfoRequest{AccountId: id})
	})
	return r, err
}

func (p *Payments) merchant(ctx context.Context, id string) (*pb.Merchant, error) {
	group, err := p.router.ShardFor(id)
	if err != nil {
		return nil, err
	}
	return callShard(ctx, p.client, group, func(ctx context.Context, n pb.ShardServiceClient) (*pb.Merchant, error) {
		return n.GetMerchant(ctx, &pb.GetMerchantRequest{Id: id})
	})
}

func (p *Payments) createMerchant(ctx context.Context, key, id, account, name string) (*pb.Merchant, error) {
	if key == "" || id == "" || account == "" {
		return nil, ErrInvalidRequest
	}
	info, err := p.accountInfo(ctx, account)
	if status.Code(err) == codes.NotFound {
		_, err = p.CreateAccount(ctx, &pb.CreateAccountRequest{IdempotencyKey: "merchant-account:" + key, AccountId: account,
			OwnerName: name, Type: pb.AccountType_ACCOUNT_TYPE_MERCHANT, CreatedAtUnixNanos: time.Now().UnixNano()})
	} else if err == nil && info.GetType() != "MERCHANT" {
		return nil, fmt.Errorf("%w: account is not a merchant", ErrInvalidRequest)
	}
	if err != nil {
		return nil, err
	}
	group, err := p.router.ShardFor(id)
	if err != nil {
		return nil, err
	}
	return callShard(ctx, p.client, group, func(ctx context.Context, n pb.ShardServiceClient) (*pb.Merchant, error) {
		return n.CreateMerchant(ctx, &pb.CreateMerchantRequest{IdempotencyKey: key, Merchant: &pb.Merchant{Id: id, AccountId: account, Name: name}})
	})
}

func (p *Payments) transactions(ctx context.Context, req *pb.ListTransactionsRequest) (*pb.ListTransactionsResponse, error) {
	group, err := p.router.ShardFor(req.GetAccountId())
	if err != nil {
		return nil, err
	}
	return callShard(ctx, p.client, group, func(ctx context.Context, n pb.ShardServiceClient) (*pb.ListTransactionsResponse, error) {
		return n.ListTransactions(ctx, req)
	})
}

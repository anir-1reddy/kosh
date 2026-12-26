package gateway

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	shardv1 "github.com/anirvan/kosh/proto/shard/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Handler returns the HTTP adapter for payment operations. The caller owns
// the HTTP server and its authentication.
func (p *Payments) Handler() http.Handler {
	mux := http.NewServeMux()
	p.featureRoutes(mux)
	mux.HandleFunc("GET /transfers/{id}", func(w http.ResponseWriter, r *http.Request) {
		state, err := p.TransferStatus(r.Context(), r.PathValue("id"))
		if err != nil {
			paymentError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, state)
	})
	mux.HandleFunc("GET /balances/{accountID}", func(w http.ResponseWriter, r *http.Request) {
		balance, err := p.GetBalance(r.Context(), &shardv1.GetBalanceRequest{AccountId: r.PathValue("accountID")})
		if err != nil {
			paymentError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, balance)
	})
	mux.HandleFunc("POST /accounts", func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")
		if key == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Idempotency-Key is required"})
			return
		}
		var body struct {
			AccountID string `json:"account_id"`
			OwnerName string `json:"owner_name"`
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&body); err != nil || body.AccountID == "" || decoder.Decode(&struct{}{}) != io.EOF {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "account_id is required"})
			return
		}
		account, err := p.CreateAccount(r.Context(), &shardv1.CreateAccountRequest{
			IdempotencyKey: key, AccountId: body.AccountID, OwnerName: body.OwnerName,
			Type: shardv1.AccountType_ACCOUNT_TYPE_USER, CreatedAtUnixNanos: time.Now().UnixNano(),
		})
		if err != nil {
			paymentError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, account)
	})
	mux.HandleFunc("POST /transfers", func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")
		if key == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Idempotency-Key is required"})
			return
		}
		var body struct {
			FromAccountID string `json:"from_account_id"`
			ToAccountID   string `json:"to_account_id"`
			AmountPaise   int64  `json:"amount_paise"`
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid transfer body"})
			return
		}
		if err := decoder.Decode(&struct{}{}); err != io.EOF {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid transfer body"})
			return
		}
		transfer, err := p.Transfer(r.Context(), &shardv1.TransferRequest{
			IdempotencyKey: key, TransferId: key, FromAccountId: body.FromAccountID,
			ToAccountId: body.ToAccountID, AmountPaise: body.AmountPaise, CreatedAtUnixNanos: time.Now().UnixNano(),
		})
		if err != nil {
			paymentError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, transfer)
	})
	return mux
}

func paymentError(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	message := "payment request failed"
	switch {
	case errors.Is(err, ErrDifferentShards):
		code, message = http.StatusNotImplemented, "cross shard transfers are not available"
	case errors.Is(err, ErrInvalidRequest), errors.Is(err, ErrEmptyAccountID):
		code, message = http.StatusBadRequest, err.Error()
	default:
		switch status.Code(err) {
		case codes.InvalidArgument:
			code, message = http.StatusBadRequest, "invalid request"
		case codes.NotFound:
			code, message = http.StatusNotFound, "account not found"
		case codes.FailedPrecondition:
			if status.Convert(err).Message() == "NOT_LEADER" {
				code, message = http.StatusServiceUnavailable, "shard unavailable"
			} else {
				code, message = http.StatusConflict, "payment conflict"
			}
		case codes.AlreadyExists:
			code, message = http.StatusConflict, "payment conflict"
		case codes.Unavailable, codes.DeadlineExceeded:
			code, message = http.StatusServiceUnavailable, "shard unavailable"
		}
	}
	writeJSON(w, code, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}

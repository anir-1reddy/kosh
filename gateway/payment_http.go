package gateway

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	pb "github.com/anirvan/kosh/proto/shard/v1"
)

func decodeBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	d.DisallowUnknownFields()
	if d.Decode(dst) != nil || d.Decode(&struct{}{}) != io.EOF {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid body"})
		return false
	}
	return true
}

func featureResult(w http.ResponseWriter, value any, err error) {
	if err != nil {
		paymentError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}

func (p *Payments) featureRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /requests", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Requester string `json:"requester_account_id"`
			Payer     string `json:"payer_account_id"`
			Amount    int64  `json:"amount_paise"`
		}
		if !decodeBody(w, r, &body) {
			return
		}
		result, err := p.createRequest(r.Context(), r.Header.Get("Idempotency-Key"), body.Requester, body.Payer, body.Amount)
		featureResult(w, result, err)
	})
	mux.HandleFunc("GET /requests", func(w http.ResponseWriter, r *http.Request) {
		result, err := p.listRequests(r.Context(), r.URL.Query().Get("account_id"), r.URL.Query().Get("direction"))
		featureResult(w, map[string]any{"requests": result}, err)
	})
	mux.HandleFunc("POST /requests/{id}/approve", func(w http.ResponseWriter, r *http.Request) {
		result, err := p.approveRequest(r.Context(), r.PathValue("id"))
		featureResult(w, result, err)
	})
	mux.HandleFunc("POST /requests/{id}/decline", func(w http.ResponseWriter, r *http.Request) {
		result, err := p.updateRequest(r.Context(), r.PathValue("id"), "decline", "")
		featureResult(w, result, err)
	})
	mux.HandleFunc("POST /merchants", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			MerchantID string `json:"merchant_id"`
			AccountID  string `json:"account_id"`
			Name       string `json:"name"`
		}
		if !decodeBody(w, r, &body) {
			return
		}
		result, err := p.createMerchant(r.Context(), r.Header.Get("Idempotency-Key"), body.MerchantID, body.AccountID, body.Name)
		featureResult(w, result, err)
	})
	mux.HandleFunc("GET /merchants/{id}/qr", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if _, err := p.merchant(r.Context(), id); err != nil {
			paymentError(w, err)
			return
		}
		values := url.Values{"merchant_id": {id}}
		if amount := r.URL.Query().Get("amount_paise"); amount != "" {
			n, err := strconv.ParseInt(amount, 10, 64)
			if err != nil || n <= 0 {
				paymentError(w, ErrInvalidRequest)
				return
			}
			values.Set("amount_paise", strconv.FormatInt(n, 10))
		}
		writeJSON(w, http.StatusOK, map[string]string{"payload": "kosh://pay?" + values.Encode()})
	})
	mux.HandleFunc("POST /merchants/{id}/pay", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Payer  string `json:"payer_account_id"`
			Amount int64  `json:"amount_paise"`
		}
		if !decodeBody(w, r, &body) {
			return
		}
		id := r.PathValue("id")
		merchant, err := p.merchant(r.Context(), id)
		if err != nil {
			paymentError(w, err)
			return
		}
		result, err := p.Transfer(r.Context(), &pb.TransferRequest{IdempotencyKey: r.Header.Get("Idempotency-Key"),
			FromAccountId: body.Payer, ToAccountId: merchant.GetAccountId(), AmountPaise: body.Amount, CreatedAtUnixNanos: time.Now().UnixNano()})
		featureResult(w, result, err)
	})
	mux.HandleFunc("GET /transactions", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		account := q.Get("account_id")
		limit := int64(25)
		if raw := q.Get("limit"); raw != "" {
			n, err := strconv.ParseInt(raw, 10, 32)
			if err != nil || n < 1 || n > 100 {
				paymentError(w, ErrInvalidRequest)
				return
			}
			limit = n
		}
		req := &pb.ListTransactionsRequest{AccountId: account, Limit: int32(limit)}
		if cursor := q.Get("cursor"); cursor != "" {
			var c transactionCursor
			data, err := base64.RawURLEncoding.DecodeString(cursor)
			if err != nil || len(data) > 4096 || json.Unmarshal(data, &c) != nil || c.Account != account || c.ID == "" {
				paymentError(w, ErrInvalidRequest)
				return
			}
			req.BeforeNanos, req.BeforeId = c.Nanos, c.ID
		}
		result, err := p.transactions(r.Context(), req)
		if err != nil {
			paymentError(w, err)
			return
		}
		next := ""
		if result.GetHasMore() && len(result.GetTransactions()) > 0 {
			last := result.GetTransactions()[len(result.GetTransactions())-1]
			data, _ := json.Marshal(transactionCursor{Account: account, Nanos: last.GetCreatedAtUnixNanos(), ID: last.GetId()})
			next = base64.RawURLEncoding.EncodeToString(data)
		}
		writeJSON(w, http.StatusOK, map[string]any{"transactions": result.GetTransactions(), "next_cursor": next})
	})
}

type transactionCursor struct {
	Account string
	Nanos   int64
	ID      string
}

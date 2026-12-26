package ledger

import (
	"fmt"
	"sort"
)

// ApplyPaymentRequest runs inside the shard FSM. Results are retained in snapshots
// so retries after a leader change return the original result.
func (m *MemoryStore) ApplyPaymentRequest(key string, input PaymentRequest, action, transferID string) (PaymentRequest, error) {
	if key == "" || input.ID == "" {
		return PaymentRequest{}, ErrInvalidIdempotency
	}
	hash, err := fingerprint(struct {
		ID, Requester, Payer, Action, Transfer string
		Amount                                 int64
	}{input.ID, input.RequesterAccountID, input.PayerAccountID, action, transferID, input.AmountPaise})
	if err != nil {
		return PaymentRequest{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if prior, ok := m.requestResults[key]; ok {
		if prior.Fingerprint != hash {
			return PaymentRequest{}, ErrIdempotencyConflict
		}
		return prior.Request, nil
	}
	var result PaymentRequest
	if action == "create" {
		if input.RequesterAccountID == "" || input.PayerAccountID == "" || input.RequesterAccountID == input.PayerAccountID || input.AmountPaise <= 0 {
			return PaymentRequest{}, ErrInvalidAmount
		}
		if _, ok := m.accounts[input.RequesterAccountID]; !ok {
			return PaymentRequest{}, ErrUnknownAccount
		}
		if _, ok := m.paymentRequests[input.ID]; ok {
			return PaymentRequest{}, ErrIdempotencyConflict
		}
		result = input
		result.State, result.TransferID = "PENDING", ""
	} else {
		var ok bool
		result, ok = m.paymentRequests[input.ID]
		if !ok {
			return PaymentRequest{}, ErrUnknownAccount
		}
		switch {
		case action == "begin" && result.State == "PENDING":
			result.State = "APPROVING"
		case action == "approve" && result.State == "APPROVING" && transferID != "":
			result.State, result.TransferID = "APPROVED", transferID
		case action == "fail" && result.State == "APPROVING":
			result.State, result.TransferID = "FAILED", transferID
		case action == "decline" && result.State == "PENDING":
			result.State = "DECLINED"
		default:
			return PaymentRequest{}, ErrInvalidRequestState
		}
	}
	m.paymentRequests[result.ID] = result
	m.requestResults[key] = PaymentRequestResult{Key: key, Fingerprint: hash, Request: result}
	return result, nil
}

var ErrInvalidRequestState = fmt.Errorf("payment request state conflict")

func (m *MemoryStore) requestSnapshotLocked() ([]PaymentRequest, []PaymentRequestResult) {
	requests := make([]PaymentRequest, 0, len(m.paymentRequests))
	for _, r := range m.paymentRequests {
		requests = append(requests, r)
	}
	sort.Slice(requests, func(i, j int) bool { return requests[i].ID < requests[j].ID })
	results := make([]PaymentRequestResult, 0, len(m.requestResults))
	for _, r := range m.requestResults {
		results = append(results, r)
	}
	sort.Slice(results, func(i, j int) bool { return results[i].Key < results[j].Key })
	return requests, results
}

package ledger

import (
	"errors"
	"math"
	"sort"
)

var ErrCrossState = errors.New("invalid cross-shard transfer state")

// PrepareCross reserves a debit or records a pending credit.
func (m *MemoryStore) PrepareCross(r TransferRecord) (TransferState, error) {
	if r.ID == "" || r.IdempotencyKey == "" || r.FromAccountID == "" || r.ToAccountID == "" ||
		r.FromShard == "" || r.ToShard == "" || r.FromShard == r.ToShard ||
		r.AmountPaise <= 0 || r.CreatedAtNanos < 0 ||
		(r.Direction != DirectionDebit && r.Direction != DirectionCredit) {
		return "", ErrInvalidAccount
	}
	hash, err := fingerprint(struct {
		ID, Key, From, To, FromShard, ToShard string
		Amount                                int64
	}{r.ID, r.IdempotencyKey, r.FromAccountID, r.ToAccountID, r.FromShard, r.ToShard, r.AmountPaise})
	if err != nil {
		return "", err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.transfers[r.ID]; ok {
		if existing.IdempotencyKey != r.IdempotencyKey || existing.FromAccountID != r.FromAccountID ||
			existing.ToAccountID != r.ToAccountID || existing.FromShard != r.FromShard ||
			existing.ToShard != r.ToShard || existing.AmountPaise != r.AmountPaise || existing.Direction != r.Direction {
			return "", ErrIdempotencyConflict
		}
		return existing.State, nil
	}
	if r.Direction == DirectionDebit {
		if _, ok := m.idempotency[r.IdempotencyKey]; ok {
			return "", ErrIdempotencyConflict
		}
		account, ok := m.accounts[r.FromAccountID]
		if !ok {
			return "", ErrUnknownAccount
		}
		if account.BalancePaise < r.AmountPaise {
			return "", ErrInsufficientFunds
		}
		if r.AmountPaise > math.MaxInt64-account.HeldPaise {
			return "", ErrBalanceOverflow
		}
		account.BalancePaise -= r.AmountPaise
		account.HeldPaise += r.AmountPaise
		m.accounts[account.ID] = account
		m.idempotency[r.IdempotencyKey] = idempotencyRequest{kind: "cross-transfer", requestHash: hash}
	} else {
		if _, ok := m.accounts[r.ToAccountID]; !ok {
			return "", ErrUnknownAccount
		}
		if !m.canCreditLocked(r.ToAccountID, r.AmountPaise) {
			return "", ErrBalanceOverflow
		}
	}
	r.State = TransferStatePreparing
	m.transfers[r.ID] = r
	accountID := r.FromAccountID
	if r.Direction == DirectionCredit {
		accountID = r.ToAccountID
	}
	m.holds = append(m.holds, Hold{TransferID: r.ID, AccountID: accountID, AmountPaise: r.AmountPaise,
		Direction: r.Direction, State: TransferStatePreparing, CreatedAtNanos: r.CreatedAtNanos})
	return r.State, nil
}

// DecideCross records the coordinator's immutable decision.
func (m *MemoryStore) DecideCross(id string, decision TransferState, at int64) (TransferState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.decideCrossLocked(id, decision, at)
}

func (m *MemoryStore) decideCrossLocked(id string, decision TransferState, at int64) (TransferState, error) {
	r, ok := m.transfers[id]
	if !ok {
		return "", ErrUnknownAccount
	}
	if r.Direction != DirectionDebit || (decision != TransferStateCommitted && decision != TransferStateAborted) {
		return "", ErrCrossState
	}
	if r.State == decision || (r.State == TransferStateDone && decision == TransferStateCommitted) {
		return r.State, nil
	}
	if r.State != TransferStatePreparing {
		return "", ErrCrossState
	}
	account := m.accounts[r.FromAccountID]
	account.HeldPaise -= r.AmountPaise
	if decision == TransferStateAborted {
		account.BalancePaise += r.AmountPaise
	} else {
		m.entries = append(m.entries, LedgerEntry{ID: id + ":debit", TransferID: id,
			AccountID: r.FromAccountID, DeltaPaise: -r.AmountPaise, CreatedAtNanos: at})
	}
	m.accounts[account.ID] = account
	m.removeHoldLocked(id)
	r.State = decision
	m.transfers[id] = r
	return r.State, nil
}

// ResolveCross aborts an undecided coordinator transfer in the same log entry
// that reads its decision. A committed decision can never be reversed.
func (m *MemoryStore) ResolveCross(id string, at int64) (TransferState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.transfers[id]
	if !ok {
		return "", ErrUnknownAccount
	}
	if r.Direction == DirectionDebit && r.State == TransferStatePreparing {
		return m.decideCrossLocked(id, TransferStateAborted, at)
	}
	return r.State, nil
}

// CommitCross applies a prepared credit or marks an acknowledged debit done.
// The caller must first confirm the other shard's decision or acknowledgement.
func (m *MemoryStore) CommitCross(id string, at int64) (TransferState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.transfers[id]
	if !ok {
		return "", ErrUnknownAccount
	}
	if r.State == TransferStateDone {
		return r.State, nil
	}
	if r.Direction == DirectionDebit {
		if r.State != TransferStateCommitted {
			return "", ErrCrossState
		}
	} else {
		if r.State != TransferStatePreparing {
			return "", ErrCrossState
		}
		account := m.accounts[r.ToAccountID]
		if r.AmountPaise > math.MaxInt64-account.BalancePaise {
			return "", ErrBalanceOverflow
		}
		account.BalancePaise += r.AmountPaise
		m.accounts[account.ID] = account
		m.removeHoldLocked(id)
		m.entries = append(m.entries, LedgerEntry{ID: id + ":credit", TransferID: id,
			AccountID: r.ToAccountID, DeltaPaise: r.AmountPaise, CreatedAtNanos: at})
	}
	r.State = TransferStateDone
	m.transfers[id] = r
	return r.State, nil
}

// AbortCredit is called only after the coordinator's durable abort is confirmed.
func (m *MemoryStore) AbortCredit(id string) (TransferState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.transfers[id]
	if !ok {
		return "", ErrUnknownAccount
	}
	if r.Direction != DirectionCredit {
		return "", ErrCrossState
	}
	if r.State == TransferStateAborted {
		return r.State, nil
	}
	if r.State != TransferStatePreparing {
		return "", ErrCrossState
	}
	m.removeHoldLocked(id)
	r.State = TransferStateAborted
	m.transfers[id] = r
	return r.State, nil
}

func (m *MemoryStore) CrossRecord(id string) (TransferRecord, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.transfers[id]
	return r, ok
}

func (m *MemoryStore) canCreditLocked(id string, amount int64) bool {
	account, ok := m.accounts[id]
	if !ok || amount <= 0 {
		return false
	}
	room := math.MaxInt64 - account.BalancePaise
	if account.HeldPaise > room {
		return false
	}
	room -= account.HeldPaise
	for _, hold := range m.holds {
		if hold.AccountID == id && hold.Direction == DirectionCredit && hold.State == TransferStatePreparing {
			if hold.AmountPaise > room {
				return false
			}
			room -= hold.AmountPaise
		}
	}
	return amount <= room
}

func (m *MemoryStore) removeHoldLocked(id string) {
	for i, h := range m.holds {
		if h.TransferID == id {
			m.holds = append(m.holds[:i], m.holds[i+1:]...)
			return
		}
	}
}

func (m *MemoryStore) transferRecordsLocked() []TransferRecord {
	records := make([]TransferRecord, 0, len(m.transfers))
	for _, r := range m.transfers {
		records = append(records, r)
	}
	sort.Slice(records, func(i, j int) bool { return records[i].ID < records[j].ID })
	return records
}

func restoreTransfers(records []TransferRecord) (map[string]TransferRecord, error) {
	result := make(map[string]TransferRecord, len(records))
	for _, r := range records {
		if r.ID == "" || r.IdempotencyKey == "" || r.AmountPaise <= 0 ||
			(r.Direction != DirectionDebit && r.Direction != DirectionCredit) ||
			(r.State != TransferStatePreparing && r.State != TransferStateCommitted &&
				r.State != TransferStateAborted && r.State != TransferStateDone) {
			return nil, ErrInvalidSnapshot
		}
		if _, exists := result[r.ID]; exists {
			return nil, ErrInvalidSnapshot
		}
		result[r.ID] = r
	}
	return result, nil
}

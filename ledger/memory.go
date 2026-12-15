package ledger

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

var (
	ErrInvalidAmount       = errors.New("amount must be positive")
	ErrInvalidIdempotency  = errors.New("idempotency key is required")
	ErrIdempotencyConflict = errors.New("idempotency key was already used with different parameters")
	ErrInsufficientFunds   = errors.New("insufficient funds")
	ErrBalanceOverflow     = errors.New("destination balance would overflow")
	ErrUnknownAccount      = errors.New("unknown account")
	ErrSelfTransfer        = errors.New("self-transfer is not allowed")
	ErrAccountExists       = errors.New("account already exists")
	ErrInvalidAccount      = errors.New("invalid account")
)

// MemoryStore is a concurrency-safe in-memory implementation of Ledger.
type MemoryStore struct {
	mu          sync.RWMutex
	accounts    map[string]Account
	entries     []LedgerEntry
	idempotency map[string]idempotencyRequest
}

type idempotencyRequest struct {
	kind                string
	accountID           string
	ownerName           string
	accountType         AccountType
	openingBalancePaise int64
	fromAccountID       string
	toAccountID         string
	amountPaise         int64
	transferResult      TransferResult
}

var _ Ledger = (*MemoryStore)(nil)

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		accounts:    make(map[string]Account),
		idempotency: make(map[string]idempotencyRequest),
	}
}

func (m *MemoryStore) CreateAccount(ctx context.Context, idempotencyKey, id, ownerName string, accountType AccountType, openingBalancePaise int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if idempotencyKey == "" {
		return ErrInvalidIdempotency
	}
	if id == "" || openingBalancePaise < 0 || (accountType != AccountTypeUser && accountType != AccountTypeMerchant) {
		return ErrInvalidAccount
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, exists := m.idempotency[idempotencyKey]; exists {
		if existing.kind != "create-account" || existing.accountID != id || existing.ownerName != ownerName || existing.accountType != accountType || existing.openingBalancePaise != openingBalancePaise {
			return ErrIdempotencyConflict
		}
		return nil
	}
	if _, exists := m.accounts[id]; exists {
		return fmt.Errorf("%w: %s", ErrAccountExists, id)
	}
	m.accounts[id] = Account{
		ID: id, OwnerName: ownerName, Type: accountType,
		BalancePaise: openingBalancePaise,
	}
	m.idempotency[idempotencyKey] = idempotencyRequest{
		kind: "create-account", accountID: id, ownerName: ownerName,
		accountType: accountType, openingBalancePaise: openingBalancePaise,
	}
	return nil
}

func (m *MemoryStore) GetBalance(ctx context.Context, accountID string) (Balance, error) {
	if err := ctx.Err(); err != nil {
		return Balance{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	account, exists := m.accounts[accountID]
	if !exists {
		return Balance{}, fmt.Errorf("%w: %s", ErrUnknownAccount, accountID)
	}
	return Balance{BalancePaise: account.BalancePaise, HeldPaise: account.HeldPaise}, nil
}

func (m *MemoryStore) Transfer(ctx context.Context, idempotencyKey, fromAccountID, toAccountID string, amountPaise int64) (TransferResult, error) {
	if err := ctx.Err(); err != nil {
		return TransferResult{}, err
	}
	if idempotencyKey == "" {
		return TransferResult{}, ErrInvalidIdempotency
	}
	if amountPaise <= 0 {
		return TransferResult{}, ErrInvalidAmount
	}
	if fromAccountID == toAccountID {
		return TransferResult{}, ErrSelfTransfer
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, exists := m.idempotency[idempotencyKey]; exists {
		if existing.kind != "transfer" || existing.fromAccountID != fromAccountID || existing.toAccountID != toAccountID || existing.amountPaise != amountPaise {
			return TransferResult{}, ErrIdempotencyConflict
		}
		return existing.transferResult, nil
	}
	from, exists := m.accounts[fromAccountID]
	if !exists {
		return TransferResult{}, fmt.Errorf("%w: %s", ErrUnknownAccount, fromAccountID)
	}
	to, exists := m.accounts[toAccountID]
	if !exists {
		return TransferResult{}, fmt.Errorf("%w: %s", ErrUnknownAccount, toAccountID)
	}
	if from.BalancePaise < amountPaise {
		return TransferResult{}, ErrInsufficientFunds
	}
	if amountPaise > (1<<63-1)-to.BalancePaise {
		return TransferResult{}, ErrBalanceOverflow
	}

	from.BalancePaise -= amountPaise
	to.BalancePaise += amountPaise
	m.accounts[fromAccountID] = from
	m.accounts[toAccountID] = to
	m.entries = append(m.entries,
		LedgerEntry{ID: idempotencyKey + ":debit", TransferID: idempotencyKey, AccountID: fromAccountID, DeltaPaise: -amountPaise},
		LedgerEntry{ID: idempotencyKey + ":credit", TransferID: idempotencyKey, AccountID: toAccountID, DeltaPaise: amountPaise},
	)
	result := TransferResult{TransferID: idempotencyKey, State: TransferStateDone}
	m.idempotency[idempotencyKey] = idempotencyRequest{
		kind: "transfer", fromAccountID: fromAccountID,
		toAccountID: toAccountID, amountPaise: amountPaise,
		transferResult: result,
	}
	return result, nil
}

func (m *MemoryStore) Snapshot(ctx context.Context) (Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	accountIDs := make([]string, 0, len(m.accounts))
	for accountID := range m.accounts {
		accountIDs = append(accountIDs, accountID)
	}
	sort.Strings(accountIDs)
	accounts := make([]Account, 0, len(accountIDs))
	for _, accountID := range accountIDs {
		accounts = append(accounts, m.accounts[accountID])
	}
	entries := append([]LedgerEntry(nil), m.entries...)
	return Snapshot{Accounts: accounts, Entries: entries}, nil
}

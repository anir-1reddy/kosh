package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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
	holds       []Hold
	entries     []LedgerEntry
	idempotency map[string]idempotencyRequest
}

type idempotencyRequest struct {
	kind           string
	requestHash    string
	transferResult TransferResult
}

var _ Ledger = (*MemoryStore)(nil)

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		accounts:    make(map[string]Account),
		idempotency: make(map[string]idempotencyRequest),
	}
}

func (m *MemoryStore) CreateAccount(ctx context.Context, idempotencyKey, id, ownerName string, accountType AccountType, openingBalancePaise int64) error {
	return m.CreateAccountAt(ctx, idempotencyKey, id, ownerName, accountType, openingBalancePaise, 0)
}

// CreateAccountAt applies an account creation with a caller-supplied timestamp.
func (m *MemoryStore) CreateAccountAt(ctx context.Context, idempotencyKey, id, ownerName string, accountType AccountType, openingBalancePaise, createdAtNanos int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if idempotencyKey == "" {
		return ErrInvalidIdempotency
	}
	if id == "" || openingBalancePaise < 0 || (accountType != AccountTypeUser && accountType != AccountTypeMerchant) {
		return ErrInvalidAccount
	}
	requestHash, err := fingerprint(struct {
		Operation           string
		ID                  string
		OwnerName           string
		AccountType         AccountType
		OpeningBalancePaise int64
	}{"create-account", id, ownerName, accountType, openingBalancePaise})
	if err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, exists := m.idempotency[idempotencyKey]; exists {
		if existing.kind != "create-account" || existing.requestHash != requestHash {
			return ErrIdempotencyConflict
		}
		return nil
	}
	if _, exists := m.accounts[id]; exists {
		return fmt.Errorf("%w: %s", ErrAccountExists, id)
	}
	m.accounts[id] = Account{
		ID: id, OwnerName: ownerName, Type: accountType,
		BalancePaise: openingBalancePaise, CreatedAtNanos: createdAtNanos,
	}
	m.idempotency[idempotencyKey] = idempotencyRequest{
		kind: "create-account", requestHash: requestHash,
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
	return m.TransferAt(ctx, idempotencyKey, fromAccountID, toAccountID, amountPaise, 0)
}

// TransferAt applies a transfer with a caller-supplied timestamp.
func (m *MemoryStore) TransferAt(ctx context.Context, idempotencyKey, fromAccountID, toAccountID string, amountPaise, createdAtNanos int64) (TransferResult, error) {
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
	requestHash, err := fingerprint(struct {
		Operation     string
		FromAccountID string
		ToAccountID   string
		AmountPaise   int64
	}{"transfer", fromAccountID, toAccountID, amountPaise})
	if err != nil {
		return TransferResult{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, exists := m.idempotency[idempotencyKey]; exists {
		if existing.kind != "transfer" || existing.requestHash != requestHash {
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
		LedgerEntry{ID: idempotencyKey + ":debit", TransferID: idempotencyKey, AccountID: fromAccountID, DeltaPaise: -amountPaise, CreatedAtNanos: createdAtNanos},
		LedgerEntry{ID: idempotencyKey + ":credit", TransferID: idempotencyKey, AccountID: toAccountID, DeltaPaise: amountPaise, CreatedAtNanos: createdAtNanos},
	)
	result := TransferResult{TransferID: idempotencyKey, State: TransferStateDone}
	m.idempotency[idempotencyKey] = idempotencyRequest{
		kind: "transfer", requestHash: requestHash, transferResult: result,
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
	holds := append([]Hold(nil), m.holds...)
	sort.Slice(holds, func(i, j int) bool { return holds[i].TransferID < holds[j].TransferID })
	entries := append([]LedgerEntry(nil), m.entries...)
	keys := make([]string, 0, len(m.idempotency))
	for key := range m.idempotency {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	idempotencyRecords := make([]IdempotencyRecord, 0, len(keys))
	for _, key := range keys {
		request := m.idempotency[key]
		record := IdempotencyRecord{Key: key, Operation: request.kind, RequestHash: request.requestHash}
		if request.kind == "transfer" {
			record.TransferID = request.transferResult.TransferID
			record.Status = request.transferResult.State
			record.Result, _ = json.Marshal(request.transferResult)
		}
		idempotencyRecords = append(idempotencyRecords, record)
	}
	return Snapshot{Accounts: accounts, Holds: holds, Entries: entries, IdempotencyRecords: idempotencyRecords}, nil
}

// Restore replaces the store state from a validated snapshot.
func (m *MemoryStore) Restore(snapshot Snapshot) error {
	accounts := make(map[string]Account, len(snapshot.Accounts))
	for _, account := range snapshot.Accounts {
		if account.ID == "" {
			return ErrInvalidSnapshot
		}
		if _, exists := accounts[account.ID]; exists {
			return ErrInvalidSnapshot
		}
		accounts[account.ID] = account
	}
	idempotency := make(map[string]idempotencyRequest, len(snapshot.IdempotencyRecords))
	for _, record := range snapshot.IdempotencyRecords {
		if record.Key == "" || record.RequestHash == "" {
			return ErrInvalidSnapshot
		}
		if _, exists := idempotency[record.Key]; exists {
			return ErrInvalidSnapshot
		}
		request := idempotencyRequest{kind: record.Operation, requestHash: record.RequestHash}
		if record.Operation == "transfer" {
			if err := json.Unmarshal(record.Result, &request.transferResult); err != nil || request.transferResult.TransferID == "" || request.transferResult.State == "" {
				return ErrInvalidSnapshot
			}
		} else if record.Operation != "create-account" {
			return ErrInvalidSnapshot
		}
		idempotency[record.Key] = request
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.accounts = accounts
	m.holds = append([]Hold(nil), snapshot.Holds...)
	m.entries = append([]LedgerEntry(nil), snapshot.Entries...)
	m.idempotency = idempotency
	return nil
}

var ErrInvalidSnapshot = errors.New("invalid ledger snapshot")

func fingerprint(value any) (string, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}

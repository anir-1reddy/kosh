package ledger

import "context"

// Ledger is the API implemented by the in-memory ledger and later by a shard.
type Ledger interface {
	CreateAccount(ctx context.Context, idempotencyKey, id, ownerName string, accountType AccountType, openingBalancePaise int64) error
	GetBalance(ctx context.Context, accountID string) (Balance, error)
	Transfer(ctx context.Context, idempotencyKey, fromAccountID, toAccountID string, amountPaise int64) (TransferResult, error)
	Snapshot(ctx context.Context) (Snapshot, error)
}

type Balance struct {
	BalancePaise int64
	HeldPaise    int64
}

type TransferResult struct {
	TransferID string
	State      TransferState
}

type Snapshot struct {
	Merchants             []Merchant
	PaymentRequests       []PaymentRequest
	PaymentRequestResults []PaymentRequestResult
	Transfers             []TransferRecord
	Accounts              []Account
	Holds                 []Hold
	Entries               []LedgerEntry
	IdempotencyRecords    []IdempotencyRecord
}

type Merchant struct {
	ID, AccountID, Name, IdempotencyKey string
}

// PaymentRequest is owned by the requester account's shard.
type PaymentRequest struct {
	ID, RequesterAccountID, PayerAccountID string
	AmountPaise, CreatedAtNanos            int64
	State, TransferID                      string
}

type PaymentRequestResult struct {
	Key, Fingerprint string
	Request          PaymentRequest
}

// Account stores balances as integer paise. Held is the amount reserved for
// in-flight debit transfers and is included in the conservation invariant.
type Account struct {
	ID             string
	OwnerName      string
	Type           AccountType
	BalancePaise   int64
	HeldPaise      int64
	CreatedAtNanos int64
}

type AccountType string

const (
	AccountTypeUser     AccountType = "USER"
	AccountTypeMerchant AccountType = "MERCHANT"
)

// Hold records money reserved while a transfer is in progress.
type Hold struct {
	TransferID     string
	AccountID      string
	AmountPaise    int64
	Direction      TransferDirection
	State          TransferState
	CreatedAtNanos int64
}

type TransferDirection string

const (
	DirectionDebit  TransferDirection = "DEBIT"
	DirectionCredit TransferDirection = "CREDIT"
)

type TransferState string

const (
	TransferStatePreparing TransferState = "PREPARING"
	TransferStateCommitted TransferState = "COMMITTED"
	TransferStateAborted   TransferState = "ABORTED"
	TransferStateDone      TransferState = "DONE"
)

// LedgerEntry is one side of a double-entry transfer. DeltaPaise is negative
// for a debit and positive for a credit.
type LedgerEntry struct {
	ID             string
	TransferID     string
	AccountID      string
	DeltaPaise     int64
	CreatedAtNanos int64
}

// IdempotencyRecord preserves the original result for retries of a write.
type IdempotencyRecord struct {
	Key         string
	Operation   string
	RequestHash string
	TransferID  string
	Status      TransferState
	Result      []byte
}

// TransferRecord tracks the coordinator's durable view of a transfer.
type TransferRecord struct {
	IdempotencyKey string
	Direction      TransferDirection
	ID             string
	FromAccountID  string
	ToAccountID    string
	AmountPaise    int64
	FromShard      string
	ToShard        string
	State          TransferState
	CreatedAtNanos int64
}

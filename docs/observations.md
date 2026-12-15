# Kosh observations

## Phase 0: foundation and referee

- Added the repo scaffold, Go module, agent rules, Makefile, and CI workflow.
- Defined the shard RPC schema in `proto/shard/v1/shard.proto` and generated the Go message and gRPC files with `protoc`.
- Added the initial ledger models and the invariant checker/load generator.
- The deliberately broken fake ledger increases the total by 25 paise; the checker catches the resulting 125 paise total against the expected 100 paise.
- A snapshot with 75 paise in balance and 25 paise in an active debit hold passes against an expected total of 100 paise.
- `go test ./... -race` passed on Windows after installing a 64-bit MinGW-w64 compiler. The gateway, ledger, shard, and generated proto packages have no direct unit tests yet; the invariant package tests pass.

## Phase 1: single-shard ledger

- Added a concurrency-safe in-memory ledger with account creation, balance reads, and atomic same-shard transfers.
- Transfers reject insufficient funds, missing accounts, zero or negative amounts, self-transfers, and destination balance overflow without changing ledger state.
- Repeating a transfer with the same idempotency key and parameters returns its original result and writes no extra entries. Reusing the key with different parameters returns an error.
- One hundred concurrent calls using the same key produced one debit and one credit.
- A seeded load of 1,000 transfers across 50 accounts, including 100 duplicate retries, passed the conservation and paired-entry checks.
- `go test ./... -race -count=20` passed on Windows.

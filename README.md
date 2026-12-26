# Kosh

Kosh is a Go project for a sharded payments ledger. It uses Raft to replicate each shard, Protobuf and gRPC service definitions for shard operations, and a two-phase commit flow for transfers between shards. Balances are stored as integer paise.

The repository currently contains the ledger and shard libraries, gateway HTTP handlers, an in-process reliability runner, and a React wallet interface. The gateway has no executable server entry point yet, and Phase 8 deployment files have not been added. You can run the tests and chaos runner now, and you can start the frontend on its own.

## Requirements

- Go 1.26 or later
- Node.js and npm for the web interface
- A C compiler such as MinGW-w64 GCC on Windows to run Go's race detector

## Run the Go checks

From the repository root:

```powershell
go test ./... -race -count=1
go vet ./...
```

Run the in-process chaos checks for 50 seeds:

```powershell
go run ./chaos --seed 1 --seeds 50
```

Run one seed when investigating a result:

```powershell
go run ./chaos --seed 38
```

The chaos runner creates two in-memory three-node Raft groups. It sends same-shard and cross-shard payments with duplicate idempotency keys while it kills leaders, restarts nodes, and partitions and reconnects nodes. It then checks money conservation, duplicate transfers, negative balances, stuck holds, and balance reads.

## Start the web interface

From the repository root:

```powershell
cd web
npm ci
npm run dev
```

Open the local URL printed by Vite, usually `http://localhost:5173`.

The frontend includes wallet overview and account creation, transfers, payment requests, merchant QR display and scanning, and transaction history. It needs a running HTTP gateway to perform wallet operations. If the gateway runs on a different origin, set `VITE_API_BASE_URL` to its origin before starting Vite. The gateway must allow requests from the frontend origin.

To create production frontend assets:

```powershell
npm run build
```

## Project layout

- `ledger/` stores balances, holds, entries, payment requests, and merchant records.
- `shard/` applies commands through Raft and recovers cross-shard transfers.
- `gateway/` contains payment routing and HTTP handlers.
- `proto/shard/v1/` contains the Protobuf API and generated Go code.
- `internal/invariant/` checks ledger safety and supplies seeded load generation.
- `chaos/` runs repeatable in-process failure scenarios.
- `web/` contains the React, Vite, and Tailwind wallet interface.
- `docs/` contains phase observations, payment API notes, and the cross-shard crash matrix.

## Current limitations

- There is no `main` package that starts a live gateway and Raft clusters. Gateway operations are exercised by in-process integration tests.
- JWT login is not implemented. The frontend currently selects a wallet using an account ID stored in browser local storage.
- The cluster screen expects `/admin/cluster` and `/admin/invariant` endpoints. The gateway does not expose those endpoints yet.
- Docker Compose and the end-to-end demo package are planned for Phase 8.

See [docs/observations.md](docs/observations.md) for completed phase notes and verification results.

package invariant

import (
	"context"
	"fmt"
	"math/rand"
	"sync"

	"github.com/anirvan/kosh/ledger"
)

// Ledger is the minimal write interface used by the load generator.
type Ledger interface {
	Transfer(ctx context.Context, idempotencyKey, fromAccountID, toAccountID string, amountPaise int64) (ledger.TransferResult, error)
}

// LoadConfig controls reproducible transfer generation. DuplicateEvery set to
// N retries every Nth request with the same idempotency key and parameters.
type LoadConfig struct {
	Seed           int64
	Operations     int
	AccountIDs     []string
	MaxAmountPaise int64
	DuplicateEvery int
	Workers        int
}

type loadRequest struct {
	key       string
	from      string
	to        string
	amount    int64
	duplicate bool
}

type loadOutcome struct {
	duplicate bool
	err       error
}

type LoadStats struct {
	Attempts          int
	Succeeded         int
	Failed            int
	DuplicateRetries  int
	DuplicateFailures int
}

// RunLoad sends seeded random transfers and deliberate duplicate requests.
// Individual transfer errors are counted in the returned stats; invalid
// configuration and context cancellation are returned as errors.
func RunLoad(ctx context.Context, target Ledger, config LoadConfig) (LoadStats, error) {
	var stats LoadStats
	if target == nil {
		return stats, fmt.Errorf("ledger is required")
	}
	if config.Operations < 0 || config.MaxAmountPaise <= 0 || len(config.AccountIDs) < 2 || config.Workers < 0 {
		return stats, fmt.Errorf("load requires nonnegative operations and workers, a positive max amount, and at least two accounts")
	}
	if config.DuplicateEvery < 0 {
		return stats, fmt.Errorf("duplicate interval cannot be negative")
	}

	requests := make([]loadRequest, 0, config.Operations)
	rng := rand.New(rand.NewSource(config.Seed))
	for i := 0; i < config.Operations; i++ {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		fromIndex := rng.Intn(len(config.AccountIDs))
		toIndex := rng.Intn(len(config.AccountIDs) - 1)
		if toIndex >= fromIndex {
			toIndex++
		}
		amount := rng.Int63n(config.MaxAmountPaise) + 1
		requests = append(requests, loadRequest{
			key:  fmt.Sprintf("load-%d-%d", config.Seed, i),
			from: config.AccountIDs[fromIndex], to: config.AccountIDs[toIndex],
			amount:    amount,
			duplicate: config.DuplicateEvery > 0 && (i+1)%config.DuplicateEvery == 0,
		})
	}

	workerCount := config.Workers
	if workerCount == 0 {
		workerCount = 1
	}
	if workerCount > len(requests) {
		workerCount = len(requests)
	}
	attemptCapacity := len(requests)
	for _, request := range requests {
		if request.duplicate {
			stats.DuplicateRetries++
			attemptCapacity++
		}
	}
	jobs := make(chan loadRequest, len(requests))
	outcomes := make(chan loadOutcome, attemptCapacity)
	var workers sync.WaitGroup
	for i := 0; i < workerCount; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for request := range jobs {
				_, err := target.Transfer(ctx, request.key, request.from, request.to, request.amount)
				outcomes <- loadOutcome{err: err}
				if request.duplicate {
					_, err = target.Transfer(ctx, request.key, request.from, request.to, request.amount)
					outcomes <- loadOutcome{duplicate: true, err: err}
				}
			}
		}()
	}
	for _, request := range requests {
		jobs <- request
	}
	close(jobs)
	workers.Wait()
	close(outcomes)
	for outcome := range outcomes {
		stats.Attempts++
		if outcome.err != nil {
			stats.Failed++
			if outcome.duplicate {
				stats.DuplicateFailures++
			}
		} else {
			stats.Succeeded++
		}
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	return stats, nil
}

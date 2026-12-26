// Package invariant checks conservation and structural properties of ledger snapshots.
package invariant

import (
	"fmt"
	"math/big"
	"sort"

	"github.com/anirvan/kosh/ledger"
)

// Snapshot is a point-in-time view across the ledger shards being checked.
type Snapshot = ledger.Snapshot

// Check verifies money conservation, nonnegative balances, paired ledger
// entries, and the age of active holds. expectedTotalPaise is the initial
// money supply; nowNanos and maxHoldAgeNanos are supplied by the caller.
func Check(snapshot Snapshot, expectedTotalPaise int64, nowNanos, maxHoldAgeNanos int64) error {
	var problems []string
	accountHeld := make(map[string]*big.Int, len(snapshot.Accounts))
	total := new(big.Int)

	for _, account := range snapshot.Accounts {
		if account.BalancePaise < 0 {
			problems = append(problems, fmt.Sprintf("account %q has negative balance %d", account.ID, account.BalancePaise))
		}
		if account.HeldPaise < 0 {
			problems = append(problems, fmt.Sprintf("account %q has negative held amount %d", account.ID, account.HeldPaise))
		}
		total.Add(total, big.NewInt(account.BalancePaise))
		accountHeld[account.ID] = new(big.Int)
	}

	for _, hold := range snapshot.Holds {
		if hold.AmountPaise < 0 {
			problems = append(problems, fmt.Sprintf("hold %q has negative amount %d", hold.TransferID, hold.AmountPaise))
			continue
		}
		if hold.State != ledger.TransferStatePreparing {
			continue
		}
		if maxHoldAgeNanos >= 0 && nowNanos >= hold.CreatedAtNanos {
			age := new(big.Int).Sub(big.NewInt(nowNanos), big.NewInt(hold.CreatedAtNanos))
			if age.Cmp(big.NewInt(maxHoldAgeNanos)) > 0 {
				problems = append(problems, fmt.Sprintf("active hold %q is older than the allowed age", hold.TransferID))
			}
		}
		if hold.Direction == ledger.DirectionDebit {
			if held, ok := accountHeld[hold.AccountID]; ok {
				held.Add(held, big.NewInt(hold.AmountPaise))
			} else {
				problems = append(problems, fmt.Sprintf("active debit hold %q references unknown account %q", hold.TransferID, hold.AccountID))
			}
			total.Add(total, big.NewInt(hold.AmountPaise))
		}
	}

	for _, account := range snapshot.Accounts {
		if held := accountHeld[account.ID]; held.Cmp(big.NewInt(account.HeldPaise)) != 0 {
			problems = append(problems, fmt.Sprintf("account %q held amount %d does not match active debit holds %s", account.ID, account.HeldPaise, held.String()))
		}
	}
	crossIDs, transit, crossProblems := checkCross(snapshot.Transfers, snapshot.Entries)
	total.Add(total, transit)
	problems = append(problems, crossProblems...)
	if total.Cmp(big.NewInt(expectedTotalPaise)) != 0 {
		problems = append(problems, fmt.Sprintf("money total is %s paise; expected %d", total.String(), expectedTotalPaise))
	}

	entriesByTransfer := make(map[string][]ledger.LedgerEntry)
	for _, entry := range snapshot.Entries {
		entriesByTransfer[entry.TransferID] = append(entriesByTransfer[entry.TransferID], entry)
	}
	for transferID, entries := range entriesByTransfer {
		if crossIDs[transferID] {
			continue
		}
		if len(entries) != 2 {
			problems = append(problems, fmt.Sprintf("transfer %q has %d ledger entries; expected 2", transferID, len(entries)))
			continue
		}
		deltaTotal := new(big.Int).Add(big.NewInt(entries[0].DeltaPaise), big.NewInt(entries[1].DeltaPaise))
		if entries[0].AccountID == entries[1].AccountID || entries[0].DeltaPaise == 0 || deltaTotal.Sign() != 0 {
			problems = append(problems, fmt.Sprintf("transfer %q does not have matching opposite ledger entries", transferID))
		}
	}

	if len(problems) == 0 {
		return nil
	}
	sort.Strings(problems)
	return fmt.Errorf("invariant check failed: %s", joinProblems(problems))
}

func joinProblems(problems []string) string {
	result := problems[0]
	for _, problem := range problems[1:] {
		result += "; " + problem
	}
	return result
}

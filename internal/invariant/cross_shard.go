package invariant

import (
	"fmt"
	"math/big"

	"github.com/anirvan/kosh/ledger"
)

// checkCross checks a combined snapshot of all shards. Committed debits
// without an applied credit are money in transit.
func checkCross(records []ledger.TransferRecord, entries []ledger.LedgerEntry) (map[string]bool, *big.Int, []string) {
	type pair struct {
		debit, credit *ledger.TransferRecord
	}
	pairs := make(map[string]*pair)
	for i := range records {
		r := &records[i]
		p := pairs[r.ID]
		if p == nil {
			p = &pair{}
			pairs[r.ID] = p
		}
		if r.Direction == ledger.DirectionDebit {
			p.debit = r
		} else if r.Direction == ledger.DirectionCredit {
			p.credit = r
		}
	}
	byID := make(map[string][]ledger.LedgerEntry)
	for _, e := range entries {
		if pairs[e.TransferID] != nil {
			byID[e.TransferID] = append(byID[e.TransferID], e)
		}
	}
	ids := make(map[string]bool, len(pairs))
	transit := new(big.Int)
	var problems []string
	for id, p := range pairs {
		ids[id] = true
		if p.debit == nil {
			problems = append(problems, fmt.Sprintf("cross transfer %q has no debit record", id))
			continue
		}
		d := p.debit
		if p.credit != nil {
			c := p.credit
			if d.FromAccountID != c.FromAccountID || d.ToAccountID != c.ToAccountID ||
				d.AmountPaise != c.AmountPaise || d.FromShard != c.FromShard || d.ToShard != c.ToShard {
				problems = append(problems, fmt.Sprintf("cross transfer %q has mismatched records", id))
			}
			if c.State == ledger.TransferStateDone && d.State != ledger.TransferStateCommitted && d.State != ledger.TransferStateDone {
				problems = append(problems, fmt.Sprintf("cross transfer %q credited without a commit", id))
			}
		}
		creditDone := p.credit != nil && p.credit.State == ledger.TransferStateDone
		if d.State == ledger.TransferStateDone && !creditDone {
			problems = append(problems, fmt.Sprintf("cross transfer %q finished without a credit", id))
		}
		debitDone := d.State == ledger.TransferStateCommitted || d.State == ledger.TransferStateDone
		if debitDone && !creditDone {
			transit.Add(transit, big.NewInt(d.AmountPaise))
		}
		var debitCount, creditCount int
		for _, e := range byID[id] {
			switch {
			case e.AccountID == d.FromAccountID && e.DeltaPaise == -d.AmountPaise:
				debitCount++
			case e.AccountID == d.ToAccountID && e.DeltaPaise == d.AmountPaise:
				creditCount++
			default:
				problems = append(problems, fmt.Sprintf("cross transfer %q has an invalid entry", id))
			}
		}
		wantDebit, wantCredit := 0, 0
		if debitDone {
			wantDebit = 1
		}
		if creditDone {
			wantCredit = 1
		}
		if debitCount != wantDebit || creditCount != wantCredit {
			problems = append(problems, fmt.Sprintf("cross transfer %q has %d debit and %d credit entries, expected %d and %d", id, debitCount, creditCount, wantDebit, wantCredit))
		}
	}
	return ids, transit, problems
}

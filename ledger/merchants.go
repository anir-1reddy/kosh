package ledger

import "sort"

func (m *MemoryStore) CreateMerchant(key string, merchant Merchant) (Merchant, error) {
	if key == "" {
		return Merchant{}, ErrInvalidIdempotency
	}
	if merchant.ID == "" || merchant.AccountID == "" {
		return Merchant{}, ErrInvalidAccount
	}
	merchant.IdempotencyKey = key
	m.mu.Lock()
	defer m.mu.Unlock()
	if id, ok := m.merchantKeys[key]; ok {
		if m.merchants[id] != merchant {
			return Merchant{}, ErrIdempotencyConflict
		}
		return m.merchants[id], nil
	}
	if _, ok := m.merchants[merchant.ID]; ok {
		return Merchant{}, ErrAccountExists
	}
	m.merchants[merchant.ID], m.merchantKeys[key] = merchant, merchant.ID
	return merchant, nil
}

func (m *MemoryStore) merchantSnapshotLocked() []Merchant {
	result := make([]Merchant, 0, len(m.merchants))
	for _, merchant := range m.merchants {
		result = append(result, merchant)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

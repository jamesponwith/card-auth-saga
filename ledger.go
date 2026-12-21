package main

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"
)

// Entry is one leg of a double-entry posting, in cents. Debits are positive,
// credits negative; the legs of every posting sum to zero.
type Entry struct {
	Account string
	Amount  int64
}

// ErrUnbalanced rejects a posting whose legs don't sum to zero.
var ErrUnbalanced = errors.New("ledger: posting needs at least two legs summing to zero")

// Ledger is a double-entry ledger. Every posting is atomic and idempotent per
// key: re-posting a key is a no-op, so a retried activity never double-posts.
type Ledger interface {
	Post(ctx context.Context, key string, entries ...Entry) error
	// PostWithin posts only if, after the posting, every cap holds: its
	// accounts' balances sum to at most its limit. The checks and the posting
	// are one atomic step. It reports whether the posting is in the ledger
	// (true for a replayed key).
	PostWithin(ctx context.Context, key string, caps []Cap, entries ...Entry) (bool, error)
	Balance(ctx context.Context, account string) (int64, error)
	// Posted reports whether key's posting is in the ledger.
	Posted(ctx context.Context, key string) (bool, error)
	// Accounts is every account with its balance, for the audit.
	// ponytail: loads them all at once; page by ID when the ledger outgrows memory.
	Accounts(ctx context.Context) (map[string]int64, error)
	// RecordAttempt notes auth attempt id on card, once per id, and counts the
	// card's attempts in the window ending at this attempt, this one included.
	// A card's attempts are recorded one at a time, each at the later of `at`
	// and just after the card's previous attempt, so arrival order is time
	// order and a burst is counted exactly. A retry gets the same count.
	RecordAttempt(ctx context.Context, card, id string, at time.Time, window time.Duration) (int, error)
	// SaveStatement keeps a closed statement, once per card and number: a
	// retry changes nothing.
	SaveStatement(ctx context.Context, card string, r StatementRecord) error
	// Statements is the card's kept statements, oldest first, each with what
	// it has been paid so far.
	Statements(ctx context.Context, card string) ([]StatementRecord, error)
}

// Cap is one of PostWithin's limits: Accounts must sum to at most Limit.
type Cap struct {
	Accounts []string
	Limit    int64
}

// StatementRecord is a closed statement as the card's history keeps it (SPEC
// M25). Paid is read from the statement's paid account, so it stays current.
type StatementRecord struct {
	Statement
	ClosedAt, DueAt time.Time
}

func balanced(entries []Entry) bool {
	var sum int64
	for _, e := range entries {
		sum += e.Amount
	}
	return len(entries) >= 2 && sum == 0
}

// accountIDs returns the distinct accounts touched, sorted so every
// transaction locks rows in the same order and can't deadlock another.
func accountIDs(caps []Cap, entries []Entry) []string {
	var ids []string
	for _, c := range caps {
		ids = append(ids, c.Accounts...)
	}
	for _, e := range entries {
		ids = append(ids, e.Account)
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

// within reports whether each cap's accounts (distinct ids) stay at or under
// its limit once the entries are applied to the current balances.
func within(balances map[string]int64, caps []Cap, entries []Entry) bool {
	for _, c := range caps {
		var used int64
		for _, id := range c.Accounts {
			used += balances[id]
		}
		for _, e := range entries {
			if slices.Contains(c.Accounts, e.Account) {
				used += e.Amount
			}
		}
		if used > c.Limit {
			return false
		}
	}
	return true
}

// MemLedger is the in-memory Ledger used by unit tests.
type MemLedger struct {
	mu       sync.Mutex
	balances map[string]int64
	posted   map[string]bool                 // idempotency keys already applied
	attempts map[string]map[string]time.Time // card → auth ID → first seen
	stmts    map[string]map[int]StatementRecord
}

func NewMemLedger() *MemLedger {
	return &MemLedger{balances: map[string]int64{}, posted: map[string]bool{}, attempts: map[string]map[string]time.Time{}, stmts: map[string]map[int]StatementRecord{}}
}

func (l *MemLedger) SaveStatement(_ context.Context, card string, r StatementRecord) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stmts[card] == nil {
		l.stmts[card] = map[int]StatementRecord{}
	}
	if _, ok := l.stmts[card][r.N]; !ok {
		r.Paid = 0
		l.stmts[card][r.N] = r
	}
	return nil
}

func (l *MemLedger) Statements(_ context.Context, card string) ([]StatementRecord, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []StatementRecord
	for _, n := range slices.Sorted(maps.Keys(l.stmts[card])) {
		r := l.stmts[card][n]
		r.Paid = l.balances[paidAccount(card, n)]
		out = append(out, r)
	}
	return out, nil
}

func (l *MemLedger) RecordAttempt(_ context.Context, card, id string, at time.Time, window time.Duration) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.attempts[card] == nil {
		l.attempts[card] = map[string]time.Time{}
	}
	if first, ok := l.attempts[card][id]; ok {
		at = first
	} else {
		for _, t := range l.attempts[card] {
			if !t.Before(at) {
				at = t.Add(time.Microsecond)
			}
		}
		l.attempts[card][id] = at
	}
	n := 0
	for _, t := range l.attempts[card] {
		if t.After(at.Add(-window)) && !t.After(at) {
			n++
		}
	}
	return n, nil
}

func (l *MemLedger) Post(ctx context.Context, key string, entries ...Entry) error {
	_, err := l.PostWithin(ctx, key, nil, entries...)
	return err
}

func (l *MemLedger) PostWithin(_ context.Context, key string, caps []Cap, entries ...Entry) (bool, error) {
	if !balanced(entries) {
		return false, ErrUnbalanced
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.posted[key] {
		return true, nil
	}
	if !within(l.balances, caps, entries) {
		return false, nil
	}
	for _, e := range entries {
		l.balances[e.Account] += e.Amount
	}
	l.posted[key] = true
	return true, nil
}

func (l *MemLedger) Balance(_ context.Context, account string) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.balances[account], nil
}

func (l *MemLedger) Posted(_ context.Context, key string) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.posted[key], nil
}

func (l *MemLedger) Accounts(context.Context) (map[string]int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return maps.Clone(l.balances), nil
}

// Total sums every balance. A correct ledger always returns 0.
func (l *MemLedger) Total() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var t int64
	for _, b := range l.balances {
		t += b
	}
	return t
}

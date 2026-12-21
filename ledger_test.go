package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var runID = time.Now().UnixNano()

// forEachLedger runs the contract against the in-memory ledger and, when
// CAS_MYSQL_DSN is set and -short is off, against MySQL. Each run gets a name
// prefix so tests sharing one database never see each other's accounts or keys.
func forEachLedger(t *testing.T, test func(t *testing.T, l Ledger, n func(string) string)) {
	t.Run("mem", func(t *testing.T) {
		test(t, NewMemLedger(), func(s string) string { return s })
	})
	dsn := os.Getenv("CAS_MYSQL_DSN")
	t.Run("mysql", func(t *testing.T) {
		if dsn == "" || testing.Short() {
			t.Skip("set CAS_MYSQL_DSN and drop -short to run against MySQL")
		}
		l, err := OpenMySQL(context.Background(), dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		prefix := fmt.Sprintf("%s-%d:", t.Name(), runID)
		test(t, l, func(s string) string { return prefix + s })
	})
}

func balance(t *testing.T, l Ledger, account string) int64 {
	t.Helper()
	b, err := l.Balance(context.Background(), account)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestLedgerPost(t *testing.T) {
	tests := []struct {
		name    string
		entries []Entry // accounts a, b, c
		wantErr error
		wantA   int64 // balance of "a" afterwards
	}{
		{"balanced", []Entry{{"a", 500}, {"b", -500}}, nil, 500},
		{"unbalanced", []Entry{{"a", 500}, {"b", -400}}, ErrUnbalanced, 0},
		{"single leg", []Entry{{"a", 0}}, ErrUnbalanced, 0},
		{"no legs", nil, ErrUnbalanced, 0},
		{"three legs", []Entry{{"a", 300}, {"b", -100}, {"c", -200}}, nil, 300},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			forEachLedger(t, func(t *testing.T, l Ledger, n func(string) string) {
				entries := make([]Entry, len(tt.entries))
				for i, e := range tt.entries {
					entries[i] = Entry{n(e.Account), e.Amount}
				}
				if err := l.Post(context.Background(), n("k"), entries...); !errors.Is(err, tt.wantErr) {
					t.Fatalf("Post err = %v, want %v", err, tt.wantErr)
				}
				if got := balance(t, l, n("a")); got != tt.wantA {
					t.Errorf("Balance(a) = %d, want %d", got, tt.wantA)
				}
				if sum := balance(t, l, n("a")) + balance(t, l, n("b")) + balance(t, l, n("c")); sum != 0 {
					t.Errorf("a+b+c = %d, want 0", sum)
				}
			})
		})
	}
}

func TestLedgerPostIsIdempotent(t *testing.T) {
	forEachLedger(t, func(t *testing.T, l Ledger, n func(string) string) {
		for range 3 {
			if err := l.Post(context.Background(), n("same-key"), Entry{n("a"), 100}, Entry{n("b"), -100}); err != nil {
				t.Fatal(err)
			}
		}
		if got := balance(t, l, n("a")); got != 100 {
			t.Errorf("Balance(a) = %d after 3 posts of one key, want 100", got)
		}
	})
}

// Posted reports whether a key is in the ledger: posted, not just tried.
func TestLedgerPosted(t *testing.T) {
	forEachLedger(t, func(t *testing.T, l Ledger, n func(string) string) {
		ctx := context.Background()
		posted := func(key string) bool {
			t.Helper()
			ok, err := l.Posted(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			return ok
		}
		if posted(n("k")) {
			t.Error("Posted before posting")
		}
		if err := l.Post(ctx, n("k"), Entry{n("a"), 1}, Entry{n("b"), -1}); err != nil {
			t.Fatal(err)
		}
		if !posted(n("k")) {
			t.Error("not Posted after posting")
		}
		if ok, err := l.PostWithin(ctx, n("over"), []Cap{{[]string{n("a")}, 0}}, Entry{n("a"), 5}, Entry{n("b"), -5}); err != nil || ok {
			t.Fatalf("PostWithin over the limit = %v, %v; want declined", ok, err)
		}
		if posted(n("over")) {
			t.Error("a declined PostWithin counts as Posted")
		}
	})
}

func TestLedgerPostWithin(t *testing.T) {
	tests := []struct {
		name   string
		seed   int64 // already in the capped account
		amount int64
		want   bool
		wantH  int64 // capped balance afterwards
	}{
		{"under the limit", 0, 60, true, 60},
		{"exactly the limit", 0, 100, true, 100},
		{"over the limit", 0, 101, false, 0},
		{"over once seeded", 70, 40, false, 70},
		{"fits once seeded", 70, 30, true, 100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			forEachLedger(t, func(t *testing.T, l Ledger, n func(string) string) {
				ctx := context.Background()
				if err := l.Post(ctx, n("seed"), Entry{n("h"), tt.seed}, Entry{n("otb"), -tt.seed}); err != nil {
					t.Fatal(err)
				}
				ok, err := l.PostWithin(ctx, n("hold"), []Cap{{[]string{n("h")}, 100}}, Entry{n("h"), tt.amount}, Entry{n("otb"), -tt.amount})
				if err != nil {
					t.Fatal(err)
				}
				if ok != tt.want {
					t.Errorf("PostWithin = %v, want %v", ok, tt.want)
				}
				if got := balance(t, l, n("h")); got != tt.wantH {
					t.Errorf("capped balance = %d, want %d", got, tt.wantH)
				}
			})
		})
	}
}

// Every cap must hold: an account limit and a user's limit (SPEC M28) are
// checked in the same atomic step.
func TestLedgerPostWithinCaps(t *testing.T) {
	tests := []struct {
		name         string
		seedH, seedU int64
		amount       int64
		want         bool
	}{
		{"both hold", 0, 0, 50, true},
		{"the account cap fails", 70, 0, 40, false},
		{"the user cap fails", 0, 50, 40, false},
		{"both at their limits", 50, 30, 50, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			forEachLedger(t, func(t *testing.T, l Ledger, n func(string) string) {
				ctx := context.Background()
				if err := l.Post(ctx, n("seed"), Entry{n("h"), tt.seedH}, Entry{n("u"), tt.seedU}, Entry{n("otb"), -tt.seedH - tt.seedU}); err != nil {
					t.Fatal(err)
				}
				caps := []Cap{{[]string{n("h")}, 100}, {[]string{n("u")}, 80}}
				ok, err := l.PostWithin(ctx, n("hold"), caps, Entry{n("h"), tt.amount}, Entry{n("u"), tt.amount}, Entry{n("otb"), -2 * tt.amount})
				if err != nil || ok != tt.want {
					t.Fatalf("PostWithin = %v, %v; want %v", ok, err, tt.want)
				}
				if got, want := balance(t, l, n("u")), tt.seedU+map[bool]int64{true: tt.amount}[ok]; got != want {
					t.Errorf("user balance = %d, want %d", got, want)
				}
			})
		})
	}
}

// A replayed key reports success even though re-checking now would fail.
func TestLedgerPostWithinReplay(t *testing.T) {
	forEachLedger(t, func(t *testing.T, l Ledger, n func(string) string) {
		ctx := context.Background()
		for range 2 {
			ok, err := l.PostWithin(ctx, n("hold"), []Cap{{[]string{n("h")}, 100}}, Entry{n("h"), 80}, Entry{n("otb"), -80})
			if err != nil || !ok {
				t.Fatalf("PostWithin = %v, %v; want true, nil", ok, err)
			}
		}
		if got := balance(t, l, n("h")); got != 80 {
			t.Errorf("capped balance = %d after a replay, want 80", got)
		}
	})
}

// The race M1 and M2 left open: concurrent holds on one card must never
// oversubscribe its limit.
func TestLedgerPostWithinConcurrent(t *testing.T) {
	forEachLedger(t, func(t *testing.T, l Ledger, n func(string) string) {
		const tries, each, limit = 20, 10, 100
		var wg sync.WaitGroup
		var accepted atomic.Int64
		for i := range tries {
			wg.Go(func() {
				ok, err := l.PostWithin(context.Background(), n(fmt.Sprintf("hold-%d", i)),
					[]Cap{{[]string{n("h")}, limit}}, Entry{n("h"), each}, Entry{n("otb"), -each})
				if err != nil {
					t.Error(err)
				}
				if ok {
					accepted.Add(1)
				}
			})
		}
		wg.Wait()
		if got := accepted.Load(); got != limit/each {
			t.Errorf("accepted %d holds, want %d", got, limit/each)
		}
		if got := balance(t, l, n("h")); got != limit {
			t.Errorf("capped balance = %d, want %d", got, limit)
		}
	})
}

// Each attempt counts the card's attempts in the minute ending at its first
// recorded time, so a retry gets the same count however many arrived since.
func TestRecordAttempt(t *testing.T) {
	forEachLedger(t, func(t *testing.T, l Ledger, n func(string) string) {
		t0 := time.Unix(1_000_000, 0)
		tests := []struct {
			id   string
			at   time.Duration
			want int
		}{
			{"a", 0, 1},
			{"b", 10 * time.Second, 2},
			{"a", 20 * time.Second, 1}, // retry of a
			{"c", 30 * time.Second, 3},
			// e's clock read 5s but it arrived after c: it counts every attempt
			// before it (and takes a time just after c's), not just those before 5s.
			{"e", 5 * time.Second, 4},
			{"d", 70 * time.Second, 3}, // a and b have aged out; c and e haven't
			{"b", 90 * time.Second, 2}, // retry of b
		}
		for _, tt := range tests {
			got, err := l.RecordAttempt(context.Background(), n("card"), tt.id, t0.Add(tt.at), time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("attempt %s at %v: %d in the window, want %d", tt.id, tt.at, got, tt.want)
			}
		}
		if got, _ := l.RecordAttempt(context.Background(), n("other-card"), "a", t0, time.Minute); got != 1 {
			t.Errorf("another card's count = %d, want 1", got)
		}
	})
}

// Accounts lists every account with its balance.
func TestLedgerAccounts(t *testing.T) {
	forEachLedger(t, func(t *testing.T, l Ledger, n func(string) string) {
		if err := l.Post(context.Background(), n("k"), Entry{n("a"), 300}, Entry{n("b"), -300}); err != nil {
			t.Fatal(err)
		}
		all, err := l.Accounts(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if all[n("a")] != 300 || all[n("b")] != -300 {
			t.Errorf("Accounts = %v, want a = 300 and b = -300", all)
		}
	})
}

// Attempts racing on one card are counted in a strict order: twenty at the
// same instant get exactly the counts 1 through 20, never a repeat that would
// let a burst slip past the cap.
func TestRecordAttemptConcurrent(t *testing.T) {
	forEachLedger(t, func(t *testing.T, l Ledger, n func(string) string) {
		at := time.Unix(2_000_000, 0)
		counts := make([]int, 20)
		var wg sync.WaitGroup
		for i := range counts {
			wg.Go(func() {
				c, err := l.RecordAttempt(context.Background(), n("burst-card"), fmt.Sprint("auth-", i), at, time.Minute)
				if err != nil {
					t.Error(err)
				}
				counts[i] = c
			})
		}
		wg.Wait()
		slices.Sort(counts)
		for i, c := range counts {
			if c != i+1 {
				t.Fatalf("sorted counts = %v, want 1 through 20", counts)
			}
		}
	})
}

// A closed statement is kept once per card and number, comes back oldest
// first, and reads what it's been paid from its paid account (SPEC M25).
func TestLedgerStatements(t *testing.T) {
	forEachLedger(t, func(t *testing.T, l Ledger, n func(string) string) {
		ctx := context.Background()
		card := n("card")
		at := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
		s2 := StatementRecord{Statement{N: 2, Balance: -1_000}, at.AddDate(0, 1, 0), at.AddDate(0, 1, 25)}
		s1 := StatementRecord{Statement{N: 1, Balance: 50_000, MinDue: 2_500, Fees: 2_500, Interest: 991}, at, at.AddDate(0, 0, 25)}
		for _, r := range []StatementRecord{s2, s1, {Statement{N: 1, Balance: 7}, at, at}} { // the last is a retry with other figures
			if err := l.SaveStatement(ctx, card, r); err != nil {
				t.Fatal(err)
			}
		}
		if err := l.Post(ctx, n("pay"), Entry{paidAccount(card, 1), 2_500}, Entry{n("payments"), -2_500}); err != nil {
			t.Fatal(err)
		}
		got, err := l.Statements(ctx, card)
		s1.Paid = 2_500
		if err != nil || !slices.Equal(got, []StatementRecord{s1, s2}) {
			t.Errorf("Statements = %+v, %v; want %+v", got, err, []StatementRecord{s1, s2})
		}
		if got, err := l.Statements(ctx, n("other")); err != nil || len(got) != 0 {
			t.Errorf("another card's statements = %v, %v; want none", got, err)
		}
	})
}

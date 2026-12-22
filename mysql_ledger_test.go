package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

var freshDBs atomic.Int64

// freshDB creates an empty database for one test and returns its DSN. It skips
// unless CAS_MYSQL_DSN is set and -short is off.
func freshDB(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("CAS_MYSQL_DSN")
	if dsn == "" || testing.Short() {
		t.Skip("set CAS_MYSQL_DSN and drop -short to run against MySQL")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DBName = ""
	admin, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	cfg.DBName = fmt.Sprintf("cas_test_%d_%d", runID%1_000_000_000, freshDBs.Add(1))
	if _, err := admin.Exec("CREATE DATABASE " + cfg.DBName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec("DROP DATABASE " + cfg.DBName) })
	return cfg.FormatDSN()
}

func open(t *testing.T, dsn string) *MySQLLedger {
	t.Helper()
	l, err := OpenMySQL(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func exec(t *testing.T, dsn string, stmts ...string) {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
}

// versions lists the recorded migrations, in order.
func versions(t *testing.T, dsn string) []int {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT version FROM schema_migrations ORDER BY version")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var vs []int
	for rows.Next() {
		var v int
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		vs = append(vs, v)
	}
	return vs
}

func allVersions() []int {
	vs := make([]int, len(migrations))
	for i := range vs {
		vs[i] = i + 1
	}
	return vs
}

// The schema as the binary created it before versioned migrations: on boot,
// with CREATE TABLE IF NOT EXISTS. Frozen here so adoption stays tested.
var (
	preVersioningLedger = []string{
		`CREATE TABLE accounts (id VARCHAR(191) PRIMARY KEY, balance BIGINT NOT NULL DEFAULT 0)`,
		`CREATE TABLE postings (idem_key VARCHAR(191) PRIMARY KEY, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		`CREATE TABLE entries (id BIGINT AUTO_INCREMENT PRIMARY KEY, idem_key VARCHAR(191) NOT NULL, account VARCHAR(191) NOT NULL,
			amount BIGINT NOT NULL, FOREIGN KEY (idem_key) REFERENCES postings (idem_key))`,
	}
	preVersioningAttempts = `CREATE TABLE attempts (card VARCHAR(191) NOT NULL, auth_id VARCHAR(191) NOT NULL, at_us BIGINT NOT NULL,
		PRIMARY KEY (card, auth_id), INDEX (card, at_us))`
)

func TestMigrate(t *testing.T) {
	tests := []struct {
		name   string
		before []string // schema and data already in the database
	}{
		{"fresh database", nil},
		{"adopts the original ledger schema", append(slices.Clone(preVersioningLedger),
			`INSERT INTO accounts (id, balance) VALUES ('a', 700), ('b', -700)`,
			`INSERT INTO postings (idem_key) VALUES ('k')`)},
		{"adopts the schema with velocity attempts", append(slices.Clone(preVersioningLedger), preVersioningAttempts,
			`INSERT INTO accounts (id, balance) VALUES ('a', 700), ('b', -700)`,
			`INSERT INTO postings (idem_key) VALUES ('k')`)},
		{"backfills the numbers of cards made before replacement", append(slices.Clone(preVersioningLedger),
			`INSERT INTO accounts (id, balance) VALUES ('a', 700), ('b', -700)`,
			`INSERT INTO postings (idem_key) VALUES ('k')`,
			`CREATE TABLE cards (id VARCHAR(191) PRIMARY KEY, credit_limit BIGINT NOT NULL)`,
			`INSERT INTO cards (id, credit_limit) VALUES ('old-card', 100)`)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dsn := freshDB(t)
			exec(t, dsn, tt.before...)
			l := open(t, dsn)

			if got := versions(t, dsn); fmt.Sprint(got) != fmt.Sprint(allVersions()) {
				t.Fatalf("recorded versions = %v, want %v", got, allVersions())
			}
			ctx := context.Background()
			if tt.before != nil { // the data survived, and the old idempotency key still holds
				if got := balance(t, l, "a"); got != 700 {
					t.Errorf("balance(a) = %d after migrating, want 700", got)
				}
				if err := l.Post(ctx, "k", Entry{"a", 1}, Entry{"b", -1}); err != nil || balance(t, l, "a") != 700 {
					t.Errorf("re-posting an existing key changed balances (err %v)", err)
				}
			}
			// Every table the code uses works.
			if err := l.Post(ctx, "new", Entry{"c", 5}, Entry{"d", -5}); err != nil {
				t.Error(err)
			}
			if _, err := l.RecordAttempt(ctx, "card", "auth", time.Now(), VelocityWindow); err != nil {
				t.Error(err)
			}
			if err := l.SetCreditLimit(ctx, "card", 100); err != nil {
				t.Error(err)
			}
			if err := l.SetRewardRate(ctx, "shop", 2); err != nil {
				t.Error(err)
			}
			if err := l.ReplaceCard(ctx, "card", "card-new"); err != nil {
				t.Error(err)
			}
			if strings.Contains(fmt.Sprint(tt.before), "old-card") { // its number is taken, though it predates the table
				if err := l.ReplaceCard(ctx, "card-new", "old-card"); err == nil {
					t.Error("replaced a card with the number of a card made before migration 7")
				}
			}
		})
	}
}

// DDL commits as it goes, so a migration that died halfway is finished by
// running it again: every migration must be safe to re-apply.
func TestMigrationsAreRerunnable(t *testing.T) {
	dsn := freshDB(t)
	l := open(t, dsn)
	if err := l.SetCreditLimit(context.Background(), "card", 100); err != nil {
		t.Fatal(err)
	}
	exec(t, dsn, "DELETE FROM schema_migrations") // as if no migration had been recorded

	l2 := open(t, dsn)

	if got := versions(t, dsn); fmt.Sprint(got) != fmt.Sprint(allVersions()) {
		t.Errorf("recorded versions = %v, want %v", got, allVersions())
	}
	if limit, ok, err := l2.CreditLimit(context.Background(), "card"); err != nil || !ok || limit != 100 {
		t.Errorf("CreditLimit after re-running migrations = %d, %v, %v; want 100", limit, ok, err)
	}
}

// Workers booting together migrate once; the rest wait on the lock and find
// nothing left to do.
func TestMigrateConcurrentBoots(t *testing.T) {
	dsn := freshDB(t)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			l, err := OpenMySQL(context.Background(), dsn)
			if err != nil {
				t.Error(err)
				return
			}
			_ = l.Close()
		})
	}
	wg.Wait()
	if got := versions(t, dsn); fmt.Sprint(got) != fmt.Sprint(allVersions()) {
		t.Errorf("recorded versions = %v, want %v", got, allVersions())
	}
}

// A running worker keeps its connections, so the migrate lock must be released,
// not left on a pooled session, or the next worker's boot would hang.
func TestMigrateReleasesLock(t *testing.T) {
	dsn := freshDB(t)
	open(t, dsn) // stays open, like a running worker
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	l, err := OpenMySQL(ctx, dsn)
	if err != nil {
		t.Fatalf("second boot while the first is running: %v", err)
	}
	_ = l.Close()
}

// A boot that can't get the lock must not migrate unguarded.
func TestMigrateWaitsForTheLock(t *testing.T) {
	dsn := freshDB(t)
	old := migrateLockWait
	migrateLockWait = time.Second
	t.Cleanup(func() { migrateLockWait = old })
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	holder, err := db.Conn(context.Background()) // another boot, mid-migration
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	if _, err := holder.ExecContext(context.Background(), "DO GET_LOCK(?, 0)", migrateLock); err != nil {
		t.Fatal(err)
	}

	if _, err := OpenMySQL(context.Background(), dsn); err == nil || !strings.Contains(err.Error(), "lock") {
		t.Errorf("OpenMySQL while another boot holds the lock: %v, want a lock timeout", err)
	}
	var tables int
	if err := db.QueryRow("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()").Scan(&tables); err != nil {
		t.Fatal(err)
	}
	if tables != 0 {
		t.Errorf("created %d tables without the lock, want none", tables)
	}
}

// An old binary must not run against a schema it doesn't know.
func TestMigrateRefusesNewerDatabase(t *testing.T) {
	dsn := freshDB(t)
	open(t, dsn)
	exec(t, dsn, fmt.Sprintf("INSERT INTO schema_migrations (version) VALUES (%d)", len(migrations)+1))

	_, err := OpenMySQL(context.Background(), dsn)
	if err == nil || !strings.Contains(err.Error(), "newer") {
		t.Errorf("OpenMySQL on a newer database: %v, want a refusal", err)
	}
}

func TestMySQLConfig(t *testing.T) {
	l := open(t, freshDB(t))
	ctx := context.Background()
	if _, ok, err := l.CreditLimit(ctx, "card-1"); ok || err != nil {
		t.Errorf("unknown card: ok %v, err %v; want not found", ok, err)
	}
	if _, ok, err := l.RewardRate(ctx, "shop"); ok || err != nil {
		t.Errorf("unknown merchant: ok %v, err %v; want not found", ok, err)
	}
	if _, ok, err := l.APR(ctx, "card-1"); ok || err != nil {
		t.Errorf("unknown card APR: ok %v, err %v; want not found", ok, err)
	}
	steps := []struct {
		name    string
		set     func() error
		limit   int64 // card-1 afterwards
		rate    int64 // shop afterwards
		wantErr bool
	}{
		{"set a limit", func() error { return l.SetCreditLimit(ctx, "card-1", 100_000) }, 100_000, -1, false},
		{"raise it", func() error { return l.SetCreditLimit(ctx, "card-1", 150_000) }, 150_000, -1, false},
		{"zero is a limit", func() error { return l.SetCreditLimit(ctx, "card-1", 0) }, 0, -1, false},
		{"negative limit rejected", func() error { return l.SetCreditLimit(ctx, "card-1", -1) }, 0, -1, true},
		{"set a rate", func() error { return l.SetRewardRate(ctx, "shop", 3) }, 0, 3, false},
		{"zero is a rate", func() error { return l.SetRewardRate(ctx, "shop", 0) }, 0, 0, false},
		{"negative rate rejected", func() error { return l.SetRewardRate(ctx, "shop", -2) }, 0, 0, true},
	}
	for _, st := range steps {
		if err := st.set(); (err != nil) != st.wantErr {
			t.Fatalf("%s: err = %v, wantErr %v", st.name, err, st.wantErr)
		}
		if limit, ok, err := l.CreditLimit(ctx, "card-1"); err != nil || !ok || limit != st.limit {
			t.Errorf("%s: CreditLimit = %d, %v, %v; want %d", st.name, limit, ok, err, st.limit)
		}
		if st.rate >= 0 {
			if rate, ok, err := l.RewardRate(ctx, "shop"); err != nil || !ok || rate != st.rate {
				t.Errorf("%s: RewardRate = %d, %v, %v; want %d", st.name, rate, ok, err, st.rate)
			}
		}
	}

	// A new card gets the default APR; it can be changed, never made negative.
	for _, st := range []struct {
		set     int64 // -1: don't set
		want    int64
		wantErr bool
	}{{-1, DefaultAPRBps, false}, {1_999, 1_999, false}, {0, 0, false}, {-5, 0, true}} {
		if st.set != -1 || st.wantErr {
			if err := l.SetAPR(ctx, "card-1", st.set); (err != nil) != st.wantErr {
				t.Fatalf("SetAPR(%d): err = %v, wantErr %v", st.set, err, st.wantErr)
			}
		}
		if bps, ok, err := l.APR(ctx, "card-1"); err != nil || !ok || bps != st.want {
			t.Errorf("after SetAPR(%d): APR = %d, %v, %v; want %d", st.set, bps, ok, err, st.want)
		}
	}
	if err := l.SetAPR(ctx, "no-such-card", 1_000); err == nil {
		t.Error("SetAPR on a missing card succeeded")
	}

	// Autopay starts off; it takes off, min or full, set twice is still fine.
	for _, st := range []struct {
		set     string // "": don't set
		want    string
		wantErr bool
	}{{"", AutopayOff, false}, {AutopayFull, AutopayFull, false}, {AutopayFull, AutopayFull, false}, {AutopayMin, AutopayMin, false}, {"weekly", AutopayMin, true}} {
		if st.set != "" {
			if err := l.SetAutopay(ctx, "card-1", st.set); (err != nil) != st.wantErr {
				t.Fatalf("SetAutopay(%q): err = %v, wantErr %v", st.set, err, st.wantErr)
			}
		}
		if mode, err := l.Autopay(ctx, "card-1"); err != nil || mode != st.want {
			t.Errorf("after SetAutopay(%q): Autopay = %q, %v; want %q", st.set, mode, err, st.want)
		}
	}
	if mode, err := l.Autopay(ctx, "no-such-card"); err != nil || mode != AutopayOff {
		t.Errorf("unknown card's Autopay = %q, %v; want off", mode, err)
	}
	if err := l.SetAutopay(ctx, "no-such-card", AutopayMin); err == nil {
		t.Error("SetAutopay on a missing card succeeded")
	}
}

// Status moves active ⇄ frozen and either way to closed; closed is final, and
// a closed card's limit can't be set (it would restart its statements).
func TestCardStatusTransitions(t *testing.T) {
	l := open(t, freshDB(t))
	ctx := context.Background()
	if err := l.SetCreditLimit(ctx, "card-1", 100_000); err != nil {
		t.Fatal(err)
	}
	steps := []struct {
		to      string
		want    string // status afterwards
		wantErr bool
	}{
		{"", CardActive, false}, // a new card is active
		{CardFrozen, CardFrozen, false},
		{CardFrozen, CardFrozen, false}, // freezing twice is fine
		{CardActive, CardActive, false},
		{CardClosed, CardClosed, false},
		{CardActive, CardClosed, true}, // closed is final
		{CardFrozen, CardClosed, true},
	}
	for _, st := range steps {
		if st.to != "" {
			if err := l.SetCardStatus(ctx, "card-1", st.to); (err != nil) != st.wantErr {
				t.Fatalf("SetCardStatus(%s): err = %v, wantErr %v", st.to, err, st.wantErr)
			}
		}
		if got, ok, err := l.CardStatus(ctx, "card-1"); err != nil || !ok || got != st.want {
			t.Errorf("after %q: status = %q, %v, %v; want %q", st.to, got, ok, err, st.want)
		}
	}
	if err := l.SetCreditLimit(ctx, "card-1", 200_000); err == nil {
		t.Error("set a closed card's limit")
	}
	if err := l.SetCardStatus(ctx, "no-such-card", CardFrozen); err == nil {
		t.Error("froze a card that doesn't exist")
	}
	if err := l.SetCreditLimit(ctx, "card-2", 1_000); err != nil {
		t.Fatal(err)
	}
	if err := l.SetCardStatus(ctx, "card-2", "lost"); err == nil { // not a status: the CHECK rejects it
		t.Error("set an active card's status to \"lost\"")
	}
}

// Replacing a card gives its account a new number; every number maps to one
// account, ever (SPEC M18).
func TestReplaceCard(t *testing.T) {
	l := open(t, freshDB(t))
	ctx := context.Background()
	for _, c := range []string{"card-1", "card-5", "card-7"} {
		if err := l.SetCreditLimit(ctx, c, 100_000); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.SetCardStatus(ctx, "card-7", CardClosed); err != nil {
		t.Fatal(err)
	}
	steps := []struct {
		number, replacement string
		wantErr             string // substring; empty for success
	}{
		{"card-1", "card-2", ""},
		{"card-1", "card-3", "already replaced"},
		{"card-2", "card-3", ""}, // a replacement can itself be replaced
		{"card-3", "card-1", "in use"},
		{"card-3", "card-5", "in use"}, // another card's number
		{"card-3", "card-3", "in use"},
		{"card-7", "card-8", "closed"},
		{"no-such-card", "card-9", "no card"},
	}
	for _, st := range steps {
		err := l.ReplaceCard(ctx, st.number, st.replacement)
		if (err == nil) != (st.wantErr == "") || err != nil && !strings.Contains(err.Error(), st.wantErr) {
			t.Errorf("ReplaceCard(%s, %s) = %v, want error containing %q", st.number, st.replacement, err, st.wantErr)
		}
	}
	for _, tt := range []struct {
		number, account string
		replaced        bool
	}{
		{"card-1", "card-1", true},
		{"card-2", "card-1", true},
		{"card-3", "card-1", false},
		{"card-5", "card-5", false},
		{"card-8", "card-8", false}, // never created: its own account, unknown to CreditLimit
		{"unknown", "unknown", false},
	} {
		got, err := l.CardAccount(ctx, tt.number)
		if err != nil || got != (CardNumber{Account: tt.account, Replaced: tt.replaced}) {
			t.Errorf("CardAccount(%s) = %+v, %v; want %q, replaced %v", tt.number, got, err, tt.account, tt.replaced)
		}
	}
	for number, want := range map[string]string{"card-1": "card-3", "card-2": "card-3", "card-3": "card-3", "card-5": "card-5", "unknown": "unknown"} {
		if got, err := l.CurrentNumber(ctx, number); err != nil || got != want {
			t.Errorf("CurrentNumber(%s) = %q, %v; want %q", number, got, err, want)
		}
	}
	// A number that belongs to an account can't become an account of its own.
	if err := l.SetCreditLimit(ctx, "card-3", 1); err == nil || !strings.Contains(err.Error(), "card-1") {
		t.Errorf("SetCreditLimit on card-1's number card-3: %v, want a refusal naming card-1", err)
	}
	if limit, _, _ := l.CreditLimit(ctx, "card-1"); limit != 100_000 {
		t.Errorf("card-1 limit = %d after the refused set-limit, want 100000", limit)
	}
}

// Authorized users: their own numbers on the account, each replaced along its
// own chain, removable only while live (SPEC M27).
func TestAuthorizedUsers(t *testing.T) {
	l := open(t, freshDB(t))
	ctx := context.Background()
	for _, c := range []string{"card-1", "card-7"} {
		if err := l.SetCreditLimit(ctx, c, 100_000); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.SetCardStatus(ctx, "card-7", CardClosed); err != nil {
		t.Fatal(err)
	}
	steps := []struct {
		name    string
		do      func() error
		wantErr string // substring; empty for success
	}{
		{"add a user", func() error { return l.AddUser(ctx, "card-1", "u1") }, ""},
		{"add one through a user's number", func() error { return l.AddUser(ctx, "u1", "u2") }, ""},
		{"a number in use", func() error { return l.AddUser(ctx, "card-1", "u1") }, "in use"},
		{"another card's number", func() error { return l.AddUser(ctx, "card-1", "card-7") }, "in use"},
		{"a closed card", func() error { return l.AddUser(ctx, "card-7", "u9") }, "closed"},
		{"an unknown card", func() error { return l.AddUser(ctx, "nope", "u9") }, "no card"},
		{"limit a user", func() error { return l.SetUserLimit(ctx, "u1", new(int64(50_000))) }, ""},
		{"a negative limit", func() error { return l.SetUserLimit(ctx, "u1", new(int64(-1))) }, "constraint"},
		{"limit the primary", func() error { return l.SetUserLimit(ctx, "card-1", new(int64(1))) }, "isn't an authorized user's"},
		{"limit and lift u2's", func() error {
			return errors.Join(l.SetUserLimit(ctx, "u2", new(int64(1))), l.SetUserLimit(ctx, "u2", nil))
		}, ""},
		{"replace a user's card", func() error { return l.ReplaceCard(ctx, "u1", "u1b") }, ""},
		{"limit them through the new card", func() error { return l.SetUserLimit(ctx, "u1b", new(int64(60_000))) }, ""},
		{"the same limit again", func() error { return l.SetUserLimit(ctx, "u1b", new(int64(60_000))) }, ""},
		{"limit through a replaced card", func() error { return l.SetUserLimit(ctx, "u1", nil) }, "already replaced"},
		{"replace the primary", func() error { return l.ReplaceCard(ctx, "card-1", "card-2") }, ""},
		{"remove a user", func() error { return l.RemoveUser(ctx, "u1b") }, ""},
		{"remove them again", func() error { return l.RemoveUser(ctx, "u1b") }, "isn't a live"},
		{"remove a replaced user number", func() error { return l.RemoveUser(ctx, "u1") }, "isn't a live"},
		{"remove the primary", func() error { return l.RemoveUser(ctx, "card-2") }, "isn't a live"},
		{"remove an unknown number", func() error { return l.RemoveUser(ctx, "nope") }, "isn't a live"},
		{"replace a removed number", func() error { return l.ReplaceCard(ctx, "u1b", "u1c") }, "removed"},
		{"add a user through a removed number", func() error { return l.AddUser(ctx, "u1b", "u3") }, "removed"},
		{"limit a removed user", func() error { return l.SetUserLimit(ctx, "u1b", nil) }, "removed"},
	}
	for _, st := range steps {
		if err := st.do(); (err == nil) != (st.wantErr == "") || err != nil && !strings.Contains(err.Error(), st.wantErr) {
			t.Errorf("%s: %v, want error containing %q", st.name, err, st.wantErr)
		}
	}
	for number, want := range map[string]CardNumber{
		"u1": {Account: "card-1", Replaced: true, User: true, UserID: "u1"}, "u1b": {Account: "card-1", Removed: true, User: true, UserID: "u1"},
		"u2": {Account: "card-1", User: true, UserID: "u2"}, "card-2": {Account: "card-1"},
	} {
		if got, err := l.CardAccount(ctx, number); err != nil || got != want {
			t.Errorf("CardAccount(%s) = %+v, %v; want %+v", number, got, err, want)
		}
	}
	// Each card follows its own chain: the primary's replacement left the users alone.
	for number, want := range map[string]string{"card-1": "card-2", "u1": "u1b", "u1b": "u1b", "u2": "u2"} {
		if got, err := l.CurrentNumber(ctx, number); err != nil || got != want {
			t.Errorf("CurrentNumber(%s) = %q, %v; want %q", number, got, err, want)
		}
	}
	limit := sql.NullInt64{Int64: 60_000, Valid: true} // set through u1's new card, on every card of theirs
	want := []CardNumberRow{{"card-1", "card-2", false, false, sql.NullInt64{}, ""}, {"card-2", "", false, false, sql.NullInt64{}, ""},
		{"u1", "u1b", true, false, limit, "u1"}, {"u1b", "", true, true, limit, "u1"}, {"u2", "", true, false, sql.NullInt64{}, "u2"}}
	if got, err := l.Numbers(ctx, "card-1"); err != nil || !slices.Equal(got, want) {
		t.Errorf("Numbers = %+v, %v; want %+v", got, err, want)
	}
}

// Before migration 11 an account had one live number, so each replaced number's
// successor is that number: the chain backfills to it.
func TestMigrateBackfillsSuccessors(t *testing.T) {
	dsn := freshDB(t)
	before := []string{`CREATE TABLE schema_migrations (version INT PRIMARY KEY, applied_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)`}
	for v, stmts := range migrations[:10] {
		before = append(before, stmts...)
		before = append(before, fmt.Sprintf(`INSERT INTO schema_migrations (version) VALUES (%d)`, v+1))
	}
	before = append(before, `INSERT INTO cards (id, credit_limit) VALUES ('a', 100), ('b', 100)`,
		`INSERT INTO card_numbers (number, account, replaced_at) VALUES ('a', 'a', NOW(6)), ('a2', 'a', NOW(6)), ('a3', 'a', NULL), ('b', 'b', NULL)`)
	exec(t, dsn, before...)
	l := open(t, dsn)
	for number, want := range map[string]string{"a": "a3", "a2": "a3", "a3": "a3", "b": "b"} {
		if got, err := l.CurrentNumber(context.Background(), number); err != nil || got != want {
			t.Errorf("CurrentNumber(%s) = %q, %v; want %q", number, got, err, want)
		}
	}
}

// Before migration 13 users had no ID: each user's chain backfills to its first number.
func TestMigrateBackfillsUserIDs(t *testing.T) {
	dsn := freshDB(t)
	before := []string{`CREATE TABLE schema_migrations (version INT PRIMARY KEY, applied_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)`}
	for v, stmts := range migrations[:12] {
		before = append(before, stmts...)
		before = append(before, fmt.Sprintf(`INSERT INTO schema_migrations (version) VALUES (%d)`, v+1))
	}
	before = append(before, `INSERT INTO cards (id, credit_limit) VALUES ('a', 100)`,
		`INSERT INTO card_numbers (number, account, authorized_user, replaced_at, replaced_by) VALUES
			('a', 'a', FALSE, NOW(6), 'a2'), ('a2', 'a', FALSE, NULL, NULL),
			('u', 'a', TRUE, NOW(6), 'u2'), ('u2', 'a', TRUE, NOW(6), 'u3'), ('u3', 'a', TRUE, NULL, NULL), ('v', 'a', TRUE, NULL, NULL)`)
	exec(t, dsn, before...)
	l := open(t, dsn)
	for number, want := range map[string]string{"a": "", "a2": "", "u": "u", "u2": "u", "u3": "u", "v": "v"} {
		if got, err := l.CardAccount(context.Background(), number); err != nil || got.UserID != want {
			t.Errorf("CardAccount(%s).UserID = %q, %v; want %q", number, got.UserID, err, want)
		}
	}
}

// A card's merchant blocks: per account, so every number of the card shares
// them, and idempotent both ways (SPEC M22).
func TestMerchantBlocks(t *testing.T) {
	l := open(t, freshDB(t))
	ctx := context.Background()
	if err := l.SetCreditLimit(ctx, "card-1", 100_000); err != nil {
		t.Fatal(err)
	}
	blocked := func(merchant string) bool {
		t.Helper()
		ok, err := l.MerchantBlocked(ctx, "card-1", merchant)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	for range 2 {
		if err := l.SetMerchantBlocked(ctx, "card-1", "shop", true); err != nil {
			t.Fatal(err)
		}
	}
	if !blocked("shop") || blocked("cafe") {
		t.Errorf("blocked shop, cafe = %v, %v; want true, false", blocked("shop"), blocked("cafe"))
	}
	if got, err := l.BlockedMerchants(ctx, "card-1"); err != nil || fmt.Sprint(got) != "[shop]" {
		t.Errorf("BlockedMerchants = %v, %v; want [shop]", got, err)
	}
	for range 2 {
		if err := l.SetMerchantBlocked(ctx, "card-1", "shop", false); err != nil {
			t.Fatal(err)
		}
	}
	if blocked("shop") {
		t.Error("shop still blocked after unblocking")
	}
	if err := l.SetMerchantBlocked(ctx, "no-such-card", "shop", true); err == nil || !strings.Contains(err.Error(), "no card") {
		t.Errorf("blocking for an unknown card: %v, want a refusal", err)
	}
}

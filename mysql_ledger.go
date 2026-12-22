package main

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

const mysqlDupKey = 1062

// MySQLLedger keeps balances in `accounts` and the append-only history in
// `postings` + `entries`. Each posting is one transaction (ADR 0004). It also
// serves Config from `cards` and `partners`.
type MySQLLedger struct {
	db *sql.DB
}

// OpenMySQL connects and brings the schema up to date (ADR 0005).
func OpenMySQL(ctx context.Context, dsn string) (*MySQLLedger, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	// database/sql keeps 2 idle connections by default, so a worker running
	// dozens of activities at once would open (and handshake) a new MySQL
	// connection for most queries. Keep enough idle to cover the concurrency.
	db.SetMaxIdleConns(64)
	if err := db.PingContext(ctx); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	if err := migrate(ctx, db); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return &MySQLLedger{db: db}, nil
}

func (l *MySQLLedger) Close() error { return l.db.Close() }

// Ping checks the database is reachable, for /healthz.
func (l *MySQLLedger) Ping(ctx context.Context) error { return l.db.PingContext(ctx) }

func (l *MySQLLedger) Post(ctx context.Context, key string, entries ...Entry) error {
	_, err := l.PostWithin(ctx, key, nil, entries...)
	return err
}

func (l *MySQLLedger) PostWithin(ctx context.Context, key string, caps []Cap, entries ...Entry) (bool, error) {
	if !balanced(entries) {
		return false, ErrUnbalanced
	}
	ids := accountIDs(caps, entries)
	marks := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	// Create missing accounts outside the transaction: INSERT IGNORE on an
	// existing row takes a shared lock, and upgrading it to FOR UPDATE inside
	// the transaction would deadlock two concurrent holds on one card.
	if _, err := l.db.ExecContext(ctx, `INSERT IGNORE INTO accounts (id) VALUES `+strings.TrimSuffix(strings.Repeat("(?),", len(ids)), ","), args...); err != nil {
		return false, err
	}

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit

	// Claim the key first. A concurrent poster of the same key blocks here
	// until we commit, then gets a duplicate key and reports success.
	if _, err := tx.ExecContext(ctx, `INSERT INTO postings (idem_key) VALUES (?)`, key); err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == mysqlDupKey {
			return true, nil
		}
		return false, err
	}

	rows, err := tx.QueryContext(ctx, `SELECT id, balance FROM accounts WHERE id IN (`+marks+`) ORDER BY id FOR UPDATE`, args...)
	if err != nil {
		return false, err
	}
	balances := map[string]int64{}
	for rows.Next() {
		var id string
		var b int64
		if err := rows.Scan(&id, &b); err != nil {
			return false, errors.Join(err, rows.Close())
		}
		balances[id] = b
	}
	// Next returning false closed rows, freeing the connection for the writes below.
	if err := rows.Err(); err != nil {
		return false, err
	}

	if !within(balances, caps, entries) {
		return false, nil // rollback releases the key, so a later retry re-checks
	}
	for _, e := range entries {
		if _, err := tx.ExecContext(ctx, `INSERT INTO entries (idem_key, account, amount) VALUES (?, ?, ?)`, key, e.Account, e.Amount); err != nil {
			return false, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + ? WHERE id = ?`, e.Amount, e.Account); err != nil {
			return false, err
		}
	}
	return true, tx.Commit()
}

func (l *MySQLLedger) RecordAttempt(ctx context.Context, card, id string, at time.Time, window time.Duration) (int, error) {
	// The lock row is created outside the transaction, for the same reason
	// PostWithin creates accounts first: INSERT IGNORE on an existing row
	// takes a shared lock that FOR UPDATE would then deadlock upgrading.
	if _, err := l.db.ExecContext(ctx, `INSERT IGNORE INTO attempt_locks (card) VALUES (?)`, card); err != nil {
		return 0, err
	}
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	if _, err := tx.ExecContext(ctx, `SELECT card FROM attempt_locks WHERE card = ? FOR UPDATE`, card); err != nil {
		return 0, err
	}
	// A new attempt lands just after the card's last one, at the earliest; a
	// retry hits IGNORE and keeps its first time.
	if _, err := tx.ExecContext(ctx, `INSERT IGNORE INTO attempts (card, auth_id, at_us)
		SELECT ?, ?, GREATEST(?, COALESCE(MAX(at_us), 0) + 1) FROM attempts WHERE card = ?`, card, id, at.UnixMicro(), card); err != nil {
		return 0, err
	}
	var atUs int64
	if err := tx.QueryRowContext(ctx, `SELECT at_us FROM attempts WHERE card = ? AND auth_id = ?`, card, id).Scan(&atUs); err != nil {
		return 0, err
	}
	var n int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM attempts WHERE card = ? AND at_us <= ? AND at_us > ?`,
		card, atUs, atUs-window.Microseconds()).Scan(&n); err != nil {
		return 0, err
	}
	return n, tx.Commit()
}

func (l *MySQLLedger) SaveStatement(ctx context.Context, card string, r StatementRecord) error {
	_, err := l.db.ExecContext(ctx, `INSERT IGNORE INTO statements (card, n, balance, min_due, fees, interest, closed_us, due_us)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, card, r.N, r.Balance, r.MinDue, r.Fees, r.Interest, r.ClosedAt.UnixMicro(), r.DueAt.UnixMicro())
	return err
}

func (l *MySQLLedger) Statements(ctx context.Context, card string) ([]StatementRecord, error) {
	rows, err := l.db.QueryContext(ctx, `SELECT s.n, s.balance, s.min_due, s.fees, s.interest, COALESCE(a.balance, 0), s.closed_us, s.due_us
		FROM statements s LEFT JOIN accounts a ON a.id = CONCAT('card:', s.card, ':paid:s', s.n)
		WHERE s.card = ? ORDER BY s.n`, card)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }() // Err below reports what matters
	var out []StatementRecord
	for rows.Next() {
		var r StatementRecord
		var closed, due int64
		if err := rows.Scan(&r.N, &r.Balance, &r.MinDue, &r.Fees, &r.Interest, &r.Paid, &closed, &due); err != nil {
			return nil, err
		}
		r.ClosedAt, r.DueAt = time.UnixMicro(closed).UTC(), time.UnixMicro(due).UTC()
		out = append(out, r)
	}
	return out, rows.Err()
}

func (l *MySQLLedger) Accounts(ctx context.Context) (map[string]int64, error) {
	rows, err := l.db.QueryContext(ctx, `SELECT id, balance FROM accounts`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }() // Err below reports what matters
	out := map[string]int64{}
	for rows.Next() {
		var id string
		var b int64
		if err := rows.Scan(&id, &b); err != nil {
			return nil, err
		}
		out[id] = b
	}
	return out, rows.Err()
}

func (l *MySQLLedger) Posted(ctx context.Context, key string) (bool, error) {
	var n int
	err := l.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM postings WHERE idem_key = ?`, key).Scan(&n)
	return n > 0, err
}

func (l *MySQLLedger) Balance(ctx context.Context, account string) (int64, error) {
	var b int64
	err := l.db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = ?`, account).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return b, err
}

func (l *MySQLLedger) CreditLimit(ctx context.Context, card string) (int64, bool, error) {
	return l.lookup(ctx, `SELECT credit_limit FROM cards WHERE id = ?`, card)
}

func (l *MySQLLedger) RewardRate(ctx context.Context, merchant string) (int64, bool, error) {
	return l.lookup(ctx, `SELECT points_per_dollar FROM partners WHERE merchant = ?`, merchant)
}

func (l *MySQLLedger) APR(ctx context.Context, card string) (int64, bool, error) {
	return l.lookup(ctx, `SELECT apr_bps FROM cards WHERE id = ?`, card)
}

// Autopay is the card's autopay setting; an unknown card has none.
func (l *MySQLLedger) Autopay(ctx context.Context, card string) (string, error) {
	mode := AutopayOff
	err := l.db.QueryRowContext(ctx, `SELECT autopay FROM cards WHERE id = ?`, card).Scan(&mode)
	if errors.Is(err, sql.ErrNoRows) {
		return AutopayOff, nil
	}
	return mode, err
}

// SetAutopay changes an existing card's autopay setting. Anything but off,
// min or full fails the column's CHECK constraint.
func (l *MySQLLedger) SetAutopay(ctx context.Context, card, mode string) error {
	res, err := l.db.ExecContext(ctx, `UPDATE cards SET autopay = ? WHERE id = ?`, mode, card)
	if err != nil {
		return err
	}
	return l.mustExist(ctx, res, card)
}

func (l *MySQLLedger) lookup(ctx context.Context, query, key string) (int64, bool, error) {
	var v int64
	err := l.db.QueryRowContext(ctx, query, key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	return v, err == nil, err
}

// SetCreditLimit creates or updates a card. A negative limit fails the
// table's CHECK constraint, and a closed card can't be changed: a new limit
// would restart its statements.
func (l *MySQLLedger) SetCreditLimit(ctx context.Context, card string, limit int64) error {
	if status, ok, err := l.CardStatus(ctx, card); err != nil {
		return err
	} else if ok && status == CardClosed {
		return fmt.Errorf("card %q is closed", card)
	}
	return l.tx(ctx, func(tx *sql.Tx) error {
		// Locks the number, or the gap where it would go, so a replacement
		// taking it waits for this card and then finds it in use.
		var account string
		switch err := tx.QueryRowContext(ctx, `SELECT account FROM card_numbers WHERE number = ? FOR UPDATE`, card).Scan(&account); {
		case err == nil && account != card:
			return fmt.Errorf("%q is a number of card %q, not a card of its own", card, account)
		case err != nil && !errors.Is(err, sql.ErrNoRows):
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO cards (id, credit_limit) VALUES (?, ?) AS new
			ON DUPLICATE KEY UPDATE credit_limit = IF(cards.status = 'closed', cards.credit_limit, new.credit_limit)`, card, limit); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT IGNORE INTO card_numbers (number, account) VALUES (?, ?)`, card, card)
		return err
	})
}

// tx runs f in a transaction, and commits if f succeeds.
func (l *MySQLLedger) tx(ctx context.Context, f func(*sql.Tx) error) error {
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	if err := f(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (l *MySQLLedger) CardAccount(ctx context.Context, number string) (CardNumber, error) {
	var n CardNumber
	err := l.db.QueryRowContext(ctx, `SELECT account, replaced_at IS NOT NULL, removed_at IS NOT NULL, authorized_user, COALESCE(user_id, '')
		FROM card_numbers WHERE number = ?`, number).Scan(&n.Account, &n.Replaced, &n.Removed, &n.User, &n.UserID)
	if errors.Is(err, sql.ErrNoRows) {
		return CardNumber{Account: number}, nil
	}
	return n, err
}

// CurrentNumber follows the number's chain of replacements to its end. A
// number with no successor, or no row, is current.
func (l *MySQLLedger) CurrentNumber(ctx context.Context, number string) (string, error) {
	for {
		var next sql.NullString
		err := l.db.QueryRowContext(ctx, `SELECT replaced_by FROM card_numbers WHERE number = ?`, number).Scan(&next)
		if errors.Is(err, sql.ErrNoRows) || err == nil && !next.Valid {
			return number, nil
		}
		if err != nil {
			return "", err
		}
		number = next.String // a chain ends: each number is inserted live, and replaced once
	}
}

func (l *MySQLLedger) MerchantBlocked(ctx context.Context, account, merchant string) (bool, error) {
	var n int
	err := l.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM merchant_blocks WHERE account = ? AND merchant = ?`, account, merchant).Scan(&n)
	return n > 0, err
}

// SetMerchantBlocked blocks or unblocks a merchant for an account. Both are
// idempotent.
func (l *MySQLLedger) SetMerchantBlocked(ctx context.Context, account, merchant string, blocked bool) error {
	if _, ok, err := l.CardStatus(ctx, account); err != nil {
		return err
	} else if !ok {
		return fmt.Errorf("no card %q", account)
	}
	q := `DELETE FROM merchant_blocks WHERE account = ? AND merchant = ?`
	if blocked {
		q = `INSERT IGNORE INTO merchant_blocks (account, merchant) VALUES (?, ?)`
	}
	_, err := l.db.ExecContext(ctx, q, account, merchant)
	return err
}

// BlockedMerchants lists an account's blocked merchants, sorted.
func (l *MySQLLedger) BlockedMerchants(ctx context.Context, account string) ([]string, error) {
	rows, err := l.db.QueryContext(ctx, `SELECT merchant FROM merchant_blocks WHERE account = ? ORDER BY merchant`, account)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var merchants []string
	for rows.Next() {
		var m string
		if err := rows.Scan(&m); err != nil {
			return nil, err
		}
		merchants = append(merchants, m)
	}
	return merchants, rows.Err()
}

// ReplaceCard retires number and gives its account the replacement number.
// Only a card's current number can be replaced, and not on a closed card;
// a number already in use anywhere is refused by card_numbers' primary key.
func (l *MySQLLedger) ReplaceCard(ctx context.Context, number, replacement string) error {
	return l.tx(ctx, func(tx *sql.Tx) error {
		account, user, err := liveNumber(ctx, tx, number)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE card_numbers SET replaced_at = NOW(6), replaced_by = ? WHERE number = ?`, replacement, number); err != nil {
			return err
		}
		if err := addNumber(ctx, tx, replacement, account, user); err != nil {
			return err
		}
		// A user's replacement card keeps their limit.
		_, err = tx.ExecContext(ctx, `UPDATE card_numbers n JOIN card_numbers o ON o.number = ?
			SET n.spend_limit = o.spend_limit WHERE n.number = ?`, number, replacement)
		return err
	})
}

// UserLimit reads the user's first number: every number of theirs has the same limit.
func (l *MySQLLedger) UserLimit(ctx context.Context, user string) (int64, bool, error) {
	var limit sql.NullInt64
	err := l.db.QueryRowContext(ctx, `SELECT spend_limit FROM card_numbers WHERE number = ?`, user).Scan(&limit)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	return limit.Int64, limit.Valid, err
}

// SetUserLimit sets or, with nil, lifts a live authorized user's monthly
// spending limit (SPEC M28), on every number of theirs. A negative limit
// fails the column's CHECK.
func (l *MySQLLedger) SetUserLimit(ctx context.Context, number string, limit *int64) error {
	return l.tx(ctx, func(tx *sql.Tx) error {
		_, user, err := liveNumber(ctx, tx, number)
		if err != nil {
			return err
		}
		if user == "" {
			return fmt.Errorf("%q isn't an authorized user's number (set-limit sets the account's)", number)
		}
		_, err = tx.ExecContext(ctx, `UPDATE card_numbers SET spend_limit = ? WHERE user_id = ?`, limit, user)
		return err
	})
}

// AddUser gives an authorized user a number of their own on the account that
// number belongs to (SPEC M27).
func (l *MySQLLedger) AddUser(ctx context.Context, number, user string) error {
	return l.tx(ctx, func(tx *sql.Tx) error {
		account, _, err := liveNumber(ctx, tx, number)
		if err != nil {
			return err
		}
		return addNumber(ctx, tx, user, account, user)
	})
}

// RemoveUser takes an authorized user's live number off its account: it
// declines Removed from now on.
func (l *MySQLLedger) RemoveUser(ctx context.Context, number string) error {
	res, err := l.db.ExecContext(ctx, `UPDATE card_numbers SET removed_at = NOW(6)
		WHERE number = ? AND authorized_user AND replaced_at IS NULL AND removed_at IS NULL`, number)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return cmp.Or(err, fmt.Errorf("%q isn't a live authorized user's number (close the card to stop the primary)", number))
	}
	return nil
}

// liveNumber locks a number that can take a replacement, a new user or a
// limit: known, not replaced or removed, on an account that isn't closed. It
// returns the account, and the user the number is an authorized user's, if any.
func liveNumber(ctx context.Context, tx *sql.Tx, number string) (account, user string, err error) {
	var replaced, removed bool
	err = tx.QueryRowContext(ctx, `SELECT account, COALESCE(user_id, ''), replaced_at IS NOT NULL, removed_at IS NOT NULL
		FROM card_numbers WHERE number = ? FOR UPDATE`, number).Scan(&account, &user, &replaced, &removed)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return "", "", fmt.Errorf("no card %q", number)
	case err != nil:
		return "", "", err
	case replaced:
		return "", "", fmt.Errorf("card %q was already replaced", number)
	case removed:
		return "", "", fmt.Errorf("card %q was removed from its account", number)
	}
	var status string
	if err := tx.QueryRowContext(ctx, `SELECT status FROM cards WHERE id = ? FOR UPDATE`, account).Scan(&status); err != nil {
		return "", "", err
	}
	if status == CardClosed {
		return "", "", fmt.Errorf("card %q is closed", account)
	}
	return account, user, nil
}

// addNumber puts a new number on the account, for the user given or, with
// none, the account's own; a number belongs to one account, ever.
func addNumber(ctx context.Context, tx *sql.Tx, number, account, user string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO card_numbers (number, account, authorized_user, user_id) VALUES (?, ?, ?, NULLIF(?, ''))`,
		number, account, user != "", user)
	var me *mysql.MySQLError
	if errors.As(err, &me) && me.Number == mysqlDupKey {
		return fmt.Errorf("number %q is in use", number)
	}
	return err
}

// CardNumberRow is one of an account's numbers, as `numbers` lists them.
type CardNumberRow struct {
	Number, ReplacedBy string // ReplacedBy is empty for a number never replaced
	User, Removed      bool
	Limit              sql.NullInt64 // a user's monthly spending limit (SPEC M28)
	UserID             string        // the user's first number; empty for the account's own
}

// Numbers is every number on the account: the account's own first, then by number.
func (l *MySQLLedger) Numbers(ctx context.Context, account string) ([]CardNumberRow, error) {
	rows, err := l.db.QueryContext(ctx, `SELECT number, COALESCE(replaced_by, ''), authorized_user, removed_at IS NOT NULL, spend_limit, COALESCE(user_id, '')
		FROM card_numbers WHERE account = ? ORDER BY number = account DESC, number`, account)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }() // Err below reports what matters
	var out []CardNumberRow
	for rows.Next() {
		var r CardNumberRow
		if err := rows.Scan(&r.Number, &r.ReplacedBy, &r.User, &r.Removed, &r.Limit, &r.UserID); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (l *MySQLLedger) CardStatus(ctx context.Context, card string) (string, bool, error) {
	var status string
	err := l.db.QueryRowContext(ctx, `SELECT status FROM cards WHERE id = ?`, card).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return status, err == nil, err
}

// SetCardStatus freezes, unfreezes or closes a card. Closed is final: the
// UPDATE never touches a closed row, so a race can't reopen one either.
func (l *MySQLLedger) SetCardStatus(ctx context.Context, card, status string) error {
	cur, ok, err := l.CardStatus(ctx, card)
	switch {
	case err != nil:
		return err
	case !ok:
		return fmt.Errorf("no card %q", card)
	case cur == CardClosed:
		return fmt.Errorf("card %q is closed", card)
	}
	_, err = l.db.ExecContext(ctx, `UPDATE cards SET status = ? WHERE id = ? AND status <> 'closed'`, status, card)
	return err
}

// SetRewardRate creates or updates a partner's rate. A negative rate fails
// the table's CHECK constraint.
func (l *MySQLLedger) SetRewardRate(ctx context.Context, merchant string, rate int64) error {
	_, err := l.db.ExecContext(ctx, `INSERT INTO partners (merchant, points_per_dollar) VALUES (?, ?) AS new
		ON DUPLICATE KEY UPDATE points_per_dollar = new.points_per_dollar`, merchant, rate)
	return err
}

// SetAPR changes an existing card's APR, in basis points. A negative APR fails
// the column's CHECK constraint.
func (l *MySQLLedger) SetAPR(ctx context.Context, card string, bps int64) error {
	res, err := l.db.ExecContext(ctx, `UPDATE cards SET apr_bps = ? WHERE id = ?`, bps, card)
	if err != nil {
		return err
	}
	return l.mustExist(ctx, res, card)
}

// mustExist turns an UPDATE of a card that matched no row into an error. A
// row that already held the value matches but isn't affected, so it asks.
func (l *MySQLLedger) mustExist(ctx context.Context, res sql.Result, card string) error {
	if n, err := res.RowsAffected(); err == nil && n == 0 {
		var exists int
		if err := l.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM cards WHERE id = ?`, card).Scan(&exists); err != nil {
			return err
		}
		if exists == 0 {
			return fmt.Errorf("no card %q: set-limit creates it", card)
		}
	}
	return nil
}

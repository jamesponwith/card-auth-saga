package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
)

// migrations is the schema history, oldest first: version n is migrations[n-1].
// Append only. MySQL DDL commits as it goes, so a migration that dies halfway
// can't roll back; it is finished by running it again on the next boot. Every
// statement must therefore be safe to re-run: IF NOT EXISTS, or an error the
// loop below treats as already applied (ADR 0005).
var migrations = [][]string{
	{ // 1: the ledger, as first created on boot before versioning
		`CREATE TABLE IF NOT EXISTS accounts (
			id      VARCHAR(191) PRIMARY KEY,
			balance BIGINT NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS postings (
			idem_key   VARCHAR(191) PRIMARY KEY,
			created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE IF NOT EXISTS entries (
			id       BIGINT AUTO_INCREMENT PRIMARY KEY,
			idem_key VARCHAR(191) NOT NULL,
			account  VARCHAR(191) NOT NULL,
			amount   BIGINT NOT NULL,
			FOREIGN KEY (idem_key) REFERENCES postings (idem_key)
		)`,
	},
	{ // 2: auth attempts for the velocity check
		`CREATE TABLE IF NOT EXISTS attempts (
			card    VARCHAR(191) NOT NULL,
			auth_id VARCHAR(191) NOT NULL,
			at_us   BIGINT NOT NULL, -- unix microseconds; no DATETIME/timezone parsing
			PRIMARY KEY (card, auth_id),
			INDEX (card, at_us)
		)`,
	},
	{ // 3: per-card and per-partner config
		`CREATE TABLE IF NOT EXISTS cards (
			id           VARCHAR(191) PRIMARY KEY,
			credit_limit BIGINT NOT NULL,
			CONSTRAINT cards_credit_limit_non_negative CHECK (credit_limit >= 0)
		)`,
		`CREATE TABLE IF NOT EXISTS partners (
			merchant          VARCHAR(191) PRIMARY KEY,
			points_per_dollar BIGINT NOT NULL,
			CONSTRAINT partners_rate_non_negative CHECK (points_per_dollar >= 0)
		)`,
	},
	{ // 4: each card's APR, read at every statement close
		`ALTER TABLE cards ADD COLUMN apr_bps BIGINT NOT NULL DEFAULT 2499 CHECK (apr_bps >= 0)`,
	},
	{ // 5: freezing and closing cards
		`ALTER TABLE cards ADD COLUMN status VARCHAR(16) NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'frozen', 'closed'))`,
	},
	{ // 6: one lock row per card, serializing its velocity attempts
		`CREATE TABLE IF NOT EXISTS attempt_locks (card VARCHAR(191) PRIMARY KEY)`,
	},
	{ // 7: card numbers, so a replacement number authorizes on its account (ADR 0009)
		`CREATE TABLE IF NOT EXISTS card_numbers (
			number      VARCHAR(191) PRIMARY KEY, -- one account per number, ever
			account     VARCHAR(191) NOT NULL,
			replaced_at DATETIME(6) NULL,         -- set once a newer number takes over
			INDEX (account),
			FOREIGN KEY (account) REFERENCES cards (id)
		)`,
		`INSERT IGNORE INTO card_numbers (number, account) SELECT id, id FROM cards`,
	},
	{ // 8: merchants a cardholder has blocked, per account (SPEC M22)
		`CREATE TABLE IF NOT EXISTS merchant_blocks (
			account  VARCHAR(191) NOT NULL,
			merchant VARCHAR(191) NOT NULL,
			PRIMARY KEY (account, merchant),
			FOREIGN KEY (account) REFERENCES cards (id)
		)`,
	},
	{ // 9: what each card's statements pay on their due date (SPEC M24)
		`ALTER TABLE cards ADD COLUMN autopay VARCHAR(8) NOT NULL DEFAULT 'off' CHECK (autopay IN ('off', 'min', 'full'))`,
	},
	{ // 10: every closed statement, for the card's history (SPEC M25)
		`CREATE TABLE IF NOT EXISTS statements (
			card      VARCHAR(191) NOT NULL,
			n         INT NOT NULL,
			balance   BIGINT NOT NULL,
			min_due   BIGINT NOT NULL,
			fees      BIGINT NOT NULL,
			interest  BIGINT NOT NULL,
			closed_us BIGINT NOT NULL, -- unix microseconds, as attempts.at_us
			due_us    BIGINT NOT NULL,
			PRIMARY KEY (card, n)
		)`,
	},
	{ // 11: authorized users, and each replacement's successor (ADR 0013)
		`ALTER TABLE card_numbers ADD COLUMN replaced_by VARCHAR(191) NULL`,
		`ALTER TABLE card_numbers ADD COLUMN authorized_user BOOLEAN NOT NULL DEFAULT FALSE`,
		`ALTER TABLE card_numbers ADD COLUMN removed_at DATETIME(6) NULL`,
		// Until now an account had one live number, so it succeeds every replaced one.
		`UPDATE card_numbers old JOIN card_numbers cur ON cur.account = old.account AND cur.replaced_at IS NULL
			SET old.replaced_by = cur.number WHERE old.replaced_at IS NOT NULL AND old.replaced_by IS NULL`,
	},
	{ // 12: an authorized user's monthly spending limit, cents; NULL is none (SPEC M28)
		`ALTER TABLE card_numbers ADD COLUMN spend_limit BIGINT NULL CHECK (spend_limit >= 0)`,
	},
	{ // 13: each user's first number, which their replacements keep (SPEC M28)
		`ALTER TABLE card_numbers ADD COLUMN user_id VARCHAR(191) NULL`,
		// Walk each user's chain from its first number, the one nothing replaced.
		`UPDATE card_numbers n JOIN (
			WITH RECURSIVE chain (number, root) AS (
				SELECT number, number FROM card_numbers f
				WHERE authorized_user AND NOT EXISTS (SELECT 1 FROM card_numbers p WHERE p.replaced_by = f.number)
				UNION ALL
				SELECT c.replaced_by, chain.root FROM chain JOIN card_numbers c ON c.number = chain.number WHERE c.replaced_by IS NOT NULL
			) SELECT number, root FROM chain
		) users ON users.number = n.number SET n.user_id = users.root WHERE n.user_id IS NULL`,
	},
}

// mysqlDupColumn is ADD COLUMN on a column that exists: MySQL has no
// ADD COLUMN IF NOT EXISTS, so a re-run of an ADD COLUMN lands here.
const mysqlDupColumn = 1060

const migrateLock = "card-auth-saga:migrate"

// migrateLockWait bounds the wait for another boot's migration. A var so a
// test can shrink it.
var migrateLockWait = 60 * time.Second

// migrate brings the schema up to date. Concurrent boots serialize on a MySQL
// advisory lock, so each migration runs once; the others find nothing to do.
func migrate(ctx context.Context, db *sql.DB) (err error) {
	conn, err := db.Conn(ctx) // the lock belongs to this session
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, conn.Close()) }()
	var locked sql.NullInt64
	if err := conn.QueryRowContext(ctx, `SELECT GET_LOCK(?, ?)`, migrateLock, migrateLockWait.Seconds()).Scan(&locked); err != nil {
		return fmt.Errorf("migrate: lock: %w", err)
	}
	if locked.Int64 != 1 { // 0: timed out; NULL: error
		return fmt.Errorf("migrate: another boot held the migration lock for %v", migrateLockWait)
	}
	// Released explicitly: Close returns the session to the pool, lock and all.
	defer func() {
		_, rerr := conn.ExecContext(context.WithoutCancel(ctx), `DO RELEASE_LOCK(?)`, migrateLock)
		err = errors.Join(err, rerr)
	}()

	if _, err := conn.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version    INT PRIMARY KEY,
		applied_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
	)`); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	var current int
	if err := conn.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM schema_migrations`).Scan(&current); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	if current > len(migrations) {
		return fmt.Errorf("migrate: database is at version %d, newer than this binary's %d; run the newer binary", current, len(migrations))
	}
	for v := current + 1; v <= len(migrations); v++ {
		for _, stmt := range migrations[v-1] {
			_, err := conn.ExecContext(ctx, stmt)
			var me *mysql.MySQLError
			if errors.As(err, &me) && me.Number == mysqlDupColumn {
				continue // already applied
			}
			if err != nil {
				return fmt.Errorf("migrate: version %d: %w", v, err)
			}
		}
		if _, err := conn.ExecContext(ctx, `INSERT INTO schema_migrations (version) VALUES (?)`, v); err != nil {
			return fmt.Errorf("migrate: record version %d: %w", v, err)
		}
	}
	return nil
}

package main

import (
	"cmp"
	"context"
)

// Config is the per-card and per-partner configuration the activities read.
// The MySQL ledger serves it from the cards and partners tables.
type Config interface {
	// CreditLimit is the card's limit in cents; ok is false for an unknown card.
	CreditLimit(ctx context.Context, card string) (limit int64, ok bool, err error)
	// RewardRate is the partner's points per $1; ok is false for a merchant
	// with no partner rate.
	RewardRate(ctx context.Context, merchant string) (rate int64, ok bool, err error)
	// APR is the card's annual rate in basis points; ok is false for an unknown card.
	APR(ctx context.Context, card string) (bps int64, ok bool, err error)
	// CardStatus is CardActive, CardFrozen or CardClosed; ok is false for an unknown card.
	CardStatus(ctx context.Context, card string) (status string, ok bool, err error)
	// CardAccount is the account a card number belongs to, and whether that
	// number has been replaced (SPEC M18) or its user removed (M27). A number
	// with no record is its own account, so an unknown number reaches the
	// limit check and declines there.
	CardAccount(ctx context.Context, number string) (CardNumber, error)
	// CurrentNumber is the number its card carries now: the number itself, or
	// the end of its chain of replacements (SPEC M19's account updater, M27).
	CurrentNumber(ctx context.Context, number string) (string, error)
	// MerchantBlocked reports whether the card's account has blocked the merchant (SPEC M22).
	MerchantBlocked(ctx context.Context, account, merchant string) (bool, error)
	// UserLimit is what an authorized user (named by their first number) may
	// spend in a calendar month, in cents; ok is false for no limit (SPEC M28).
	UserLimit(ctx context.Context, user string) (limit int64, ok bool, err error)
	// Autopay is what the card's statements pay on their due date: AutopayOff,
	// AutopayMin or AutopayFull (SPEC M24).
	Autopay(ctx context.Context, card string) (string, error)
}

// Autopay settings (SPEC M24).
const (
	AutopayOff  = "off"
	AutopayMin  = "min"  // the minimum due
	AutopayFull = "full" // the statement balance
)

// Card statuses (SPEC M16). Closed is final.
const (
	CardActive = "active"
	CardFrozen = "frozen"
	CardClosed = "closed"
)

// StaticConfig is a fixed Config, for tests and the in-memory worker.
type StaticConfig struct {
	Limits   map[string]int64   // card → credit limit, cents
	Rates    map[string]int64   // merchant → points per $1
	APRs     map[string]int64   // card → APR, basis points
	Statuses map[string]string  // card → status; missing is active
	Numbers  map[string]string  // replacement or user number → account; missing is its own account
	Next     map[string]string  // replaced number → the number that replaced it
	Removed  map[string]bool    // authorized users' numbers that were removed
	Blocked  map[[2]string]bool // {account, merchant} pairs the cardholder blocked
	Autopays map[string]string  // card → autopay setting; missing is off
	Users    map[string]bool    // authorized users' numbers
	UserCaps map[string]int64   // user's first number → monthly spending limit, cents; missing is none
}

func (c StaticConfig) UserLimit(_ context.Context, user string) (int64, bool, error) {
	limit, ok := c.UserCaps[user]
	return limit, ok, nil
}

// userID walks a user's number back to their first.
func (c StaticConfig) userID(number string) string {
	for prev, next := range c.Next {
		if next == number {
			return c.userID(prev)
		}
	}
	return number
}

func (c StaticConfig) Autopay(_ context.Context, card string) (string, error) {
	return cmp.Or(c.Autopays[card], AutopayOff), nil
}

func (c StaticConfig) MerchantBlocked(_ context.Context, account, merchant string) (bool, error) {
	return c.Blocked[[2]string{account, merchant}], nil
}

func (c StaticConfig) CardAccount(_ context.Context, number string) (CardNumber, error) {
	n := CardNumber{Account: cmp.Or(c.Numbers[number], number), Replaced: c.Next[number] != "", Removed: c.Removed[number], User: c.Users[number]}
	if n.User {
		n.UserID = c.userID(number)
	}
	return n, nil
}

func (c StaticConfig) CurrentNumber(_ context.Context, number string) (string, error) {
	for c.Next[number] != "" {
		number = c.Next[number]
	}
	return number, nil
}

func (c StaticConfig) CreditLimit(_ context.Context, card string) (int64, bool, error) {
	limit, ok := c.Limits[card]
	return limit, ok, nil
}

func (c StaticConfig) RewardRate(_ context.Context, merchant string) (int64, bool, error) {
	rate, ok := c.Rates[merchant]
	return rate, ok, nil
}

func (c StaticConfig) APR(_ context.Context, card string) (int64, bool, error) {
	bps, ok := c.APRs[card]
	return bps, ok, nil
}

func (c StaticConfig) CardStatus(_ context.Context, card string) (string, bool, error) {
	if s, ok := c.Statuses[card]; ok {
		return s, true, nil
	}
	return CardActive, true, nil
}

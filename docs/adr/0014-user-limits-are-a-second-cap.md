# 0014. An authorized user's limit is a second cap on the same posting

Date: 2026-12-21
Status: accepted

## Context

ADR 0013 left users on the account's limit alone. A user's own limit can't be read and then checked
separately: two auths by the same user could both pass it. Payments go to the account, not to a user,
so a limit on a user's outstanding balance would never come back down.

## Decision

A user's limit caps what they spend in a calendar month (UTC), as card issuers' monthly limits do.
`PostWithin` takes a list of caps, and a user's hold carries a second cap on a memo account for that
user and month (`card:<account>:spend:<user>:<month>`). Holds count, and released holds come back off.
The month is the auth's decision time, fixed in the workflow so every later step posts to the same memo.

## Consequences

Both limits are checked in one atomic step, on both ledgers. A failed user check declines `OverLimit`,
the same as the account's. Refunds and chargebacks don't give back the month's room, and a replaced
number starts its month at zero (it keeps the limit). Key the memo by user if either matters.

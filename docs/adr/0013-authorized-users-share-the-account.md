# 0013. Authorized users are numbers on the account, and replacements are a chain

Date: 2026-12-21
Status: accepted

## Context

An authorized user carries their own card on someone else's account. ADR 0009 already lets an
account have many numbers, but assumes one is live: the account updater (`CurrentNumber`) finds
"the" unreplaced number. With users, an account has several live numbers, and a user's
subscription must follow that user's card, not the primary's.

## Decision

A user is a `card_numbers` row flagged `authorized_user`. Each replacement records its successor
(`replaced_by`), and `CurrentNumber` follows that chain, so every card's lineage is its own.
Removing a user sets `removed_at`: the number declines `Removed` and has no successor. Limit,
balance, statement, points, velocity and status stay per account. There's no per-user limit (until ADR 0014).

## Consequences

Nothing keyed by account changes, and an existing account's chain is backfilled from its one live
number. A per-user limit would need a second cap checked atomically with the account's (`PostWithin`
takes one), so it waits for a real need. ADR 0014 adds it. Spend isn't broken down by user: auths carry the account.

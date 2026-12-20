# 0012. Clearing posts every presentment, forced ones as auths

Date: 2026-12-20
Status: accepted

## Context

A network's clearing file is money the issuer has already paid out. Presentments arrive late, over
the hold, with no auth, or twice. Refusing one doesn't get the money back, so an issuer posts it and
fights it with a dispute. A presentment with no hold to capture still needs everything an auth
gets afterwards: refunds, disputes, rewards, the audit, and the statement's last-auth check.

## Decision

Post every presentment once. One that matches an open hold captures it. The rest, or the part above
the hold, runs as a forced `AuthorizeWorkflow` (`clearing:<record-id>`) that skips the limit, status,
block and velocity checks. Clearing reaches auths through the worker's client, as subscriptions do
(ADR 0010). Each record is planned in one activity and applied in another, so the decision is recorded
once and a retried apply never decides again.

## Consequences

Clearing adds no ledger accounts and no special cases downstream: a forced post is an auth. A card can
go over its limit through clearing, as real cards do. Duplicate detection lasts as long as Temporal
keeps closed workflows.

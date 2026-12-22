# card-auth-saga — Spec

**One-liner:** A Temporal-orchestrated card authorization → capture/reversal saga in Go, posting to a double-entry MySQL ledger with rewards accrual.

**Why:** Learn Temporal by building the shape of a modern card issuer's backend (authorization, ledger, rewards) — the same money-moving problems as Capital One card authorizations, but with durable workflows instead of hand-rolled leases and retries.

## Scope

1. **Authorization workflow** — check limit → place a hold (pending ledger entries) → wait for a `capture` signal or the hold-expiry timer → post or release.
2. **Double-entry ledger** — every money movement balances to zero; every activity carries an idempotency key so retries never double-post.
3. **Saga compensation** — failed capture, partial capture, and refunds post compensating entries instead of mutating history.
4. **Rewards accrual** — points accrue on settlement per a partner rule table, and are clawed back on refund.
5. **Failure drills** — kill the worker mid-hold, duplicate signals, activity timeouts; the ledger must stay balanced and the workflow must finish.

## Ledger accounts

Each card has three accounts; every posting sums to zero.

| Step | holds | posted | open-to-buy |
|------|------:|-------:|------------:|
| Hold A | +A | | −A |
| Increment X (limit-checked like a hold) | +X | | −X |
| Partial capture C ≤ open hold H | −C | +C | |
| Final capture C ≤ H | −H | +C | +(H−C) |
| Release (expiry, reversal, failed capture) | −H | | +H |

H is the open hold: A plus increments, minus partial captures.
| Refund R ≤ captured − refunded | | −R | +R |

Rewards are points, not cents, and balance against the brand partner that funds them:

| Step | card points | partner points-issued |
|------|------------:|----------------------:|
| Settle C at rate r | +⌊C·r/100⌋ | −⌊C·r/100⌋ |
| Refund R (remaining L → L−R) | −(⌊L·r/100⌋ − ⌊(L−R)·r/100⌋) | +same |

The rate (points per $1, default 1) is read once at settlement and reused for every refund, and
clawback is computed from the remaining spend rather than the refund alone, so a full refund always
returns the card to exactly 0 points.

Limit check: `holds + posted + amount ≤ limit`, evaluated in the same transaction as the hold (row locks on the card's accounts), so concurrent auths can't oversubscribe a card.

## Synchronous decision (M6)

A network needs approve/decline in ~100ms, but the workflow's result arrives days later. The caller
sends an `authorize` Update with **Update-with-Start** (conflict policy `USE_EXISTING`, workflow ID =
auth ID). The update returns a `Decision` (`Approved`, plus a decline `Reason`) as soon as the hold is placed or declined; the workflow
carries on with the hold.

- A retried request with the same auth ID attaches to the running workflow and gets the same answer.
  No second hold is placed.
- If `PlaceHold` fails (bad amount), the update returns that error rather than hanging.
- The update has no arguments and no side effects, so old histories without it still replay.
- `PlaceHold`, the one step the decision waits on, runs as a local activity in the workflow worker
  (`GetVersion("local-place-hold")`; earlier runs replay on the remote activity).

## Capture, reverse, refund as updates (M7)

Signals are fire-and-forget: a bad capture or an over-refund is logged and dropped, and the merchant
never finds out. `capture`, `reverse` and `refund` are also Updates (same names as the signals):

- **Validators** reject a request before it is written to history: wrong phase (capture after
  release, refund before capture or after the window), bad amount, a refund ID already used, or a
  refund over what is left.
- The update **returns once the ledger has posted**, or with the error that stopped it.
- A network retry reuses the same **update ID**, so Temporal returns the first result instead of
  running the update again. A new update ID with a used refund ID is rejected.
- Concurrent requests can't double-capture or over-refund. A capture or release claims the hold
  before its first activity, and a refund reserves its amount before it posts.
- Signals keep working as before, so workflows already running on old code and the golden
  histories still replay.

## Incremental auth and multiple captures (M8)

Split shipments capture several times against one hold, and hotels and car rentals raise the hold
after the first auth.

- `Capture{Amount, Partial: true}` posts without closing the hold. A final capture (`Partial: false`,
  the old behaviour), a reversal or expiry closes it and releases whatever is left. If anything was
  captured, the auth ends `captured`.
- The `increment` update (`{ID, Amount}`) raises the hold while it's open. The limit check is the same
  atomic one a hold uses, and the update returns `false` if the card can't cover it.
- Rewards accrue once on the captured total when the hold closes, and the refund cap is that total.
- Workflows started before M8 keep single-capture behaviour. `workflow.GetVersion` tags new runs, and
  old runs reject partial captures and increments, so their histories still replay.

## Statement cycle (M9)

One `StatementWorkflow` per card (workflow ID `statement:<card>`) closes a statement every cycle
(30 days by default):

| Step | posted | open-to-buy |
|------|-------:|------------:|
| Payment P | −P | +P |
| Late fee F, or interest I | +F / +I | −F / −I |

- **Close:** the statement balance is the card's posted balance. The minimum due is the larger of
  $25 and 2% of the balance, but never more than the balance. Payment is due 25 days after close.
- **Late fee ($25):** charged at the due date if payments since close are below the minimum.
- **Interest:** charged at the next close on the average daily balance (M12).
- **Payments:** a `pay` update (`{ID, Amount}`). Each ID posts once in the ledger, ever. The posting
  also credits a memo account for that statement (`card:<id>:paid:s<N>`, balanced by
  `card:<id>:payments`), and the statement's paid total is read back from it. So a payment resent in a
  later cycle posts nothing and counts for nothing. While the statement
  is closing, `pay` is rejected so the caller retries against the next cycle.
- A `statement` query returns the current statement.
- After each close, **ContinueAsNew** carries only the new statement forward, so history stays bounded.

## Velocity check (M10)

Card-testing fraud hits a card with many rapid small auths. `PlaceHold` records each auth attempt
per card and declines one that makes **more than 5 attempts in 60 seconds**, before the limit check.
Declined attempts count too.

- Attempts are keyed by auth ID, and each is counted in the window ending at its *first* recorded
  time. A retried `PlaceHold` therefore gets the same answer, even if more attempts arrived since.
- A card's attempts are recorded one at a time, under a lock row (`attempt_locks`, migration 6). Each
  is recorded at the later of its clock and just after the card's previous attempt, so arrival order is
  time order: racing attempts are counted exactly, and a burst can never slip past the cap.
- No workflow code changes. The check happens inside an existing activity, so old histories replay
  untouched.
- Every decline carries a reason, in both the authorize `Decision` and `AuthResult.Reason`:
  `Velocity`, `OverLimit` or `UnknownCard`. `PlaceHold` reports velocity and unknown-card declines as
  non-retryable typed errors, and an over-limit decline as `false`. Old histories only hold
  `true`/`false` results, so they replay unchanged.

## Per-card config and migrations (M11)

Card limits and partner reward rates live in MySQL, not in code:

- `cards(id, credit_limit)` and `partners(merchant, points_per_dollar)`. `CHECK` constraints reject
  negative values. A card with no row is an `UnknownCard` decline, and a merchant with no row earns the
  default rate. A partner row with rate 0 earns no points.
- Activities read them through a `Config` interface. Tests and the in-memory worker use a static
  map; the MySQL worker uses the tables. Set them with `go run . set-limit <card> <cents>` and
  `go run . set-rate <merchant> <points-per-dollar>`.
- The limit is read just before the hold's ledger transaction. A limit change that races an auth
  applies one value or the other, never a mix. Balances are still checked under the row locks.
- The schema is versioned (ADR 0005). Migrations are ordered and recorded in `schema_migrations`,
  applied under an advisory lock, and each one is re-runnable. A database newer than the binary is
  refused.

## Statements v2 (M12)

- **Statements start with the card.** `set-limit` starts `statement:<card>` with conflict policy
  `USE_EXISTING`, so it creates the cycle once and leaves a running one alone. If Temporal is
  unreachable, the limit is still saved and the command says to run it again.
- **APR per card.** The rate lives in `cards.apr_bps` (default 2499, `CHECK >= 0`), is set with
  `set-apr`, and is read at each close, so a change applies from the next statement. Migration 4 adds
  the column. It's the first `ALTER`; on a re-run, MySQL's duplicate-column error counts as already
  applied (ADR 0005).
- **Average daily balance.** The cycle runs day by day. At the end of each day it samples the posted
  balance, counting a credit as 0. On the due day, the late fee posts before that day's sample.
  Interest = Σ daily balances × APR / 365. It's waived if the last statement was paid in full by the
  close, and the first cycle never carries interest.
- **Outages don't end billing.** The statement's own ledger steps retry until the ledger answers.
  A statement has nothing to compensate, so giving up would stop the card's billing for good.
- Runs started earlier stay on the close-timer path (`GetVersion("daily-balance-interest")`), and their
  recorded histories are kept so they keep replaying.

## Disputes (M13)

A cardholder can dispute part or all of a captured charge while refunds are open. The dispute runs
inside the auth's own workflow, so refunds and disputes share one cap: together they never credit
more than was captured.

| Step | posted | open-to-buy |
|------|-------:|------------:|
| Provisional credit D, on opening | −D | +D |
| Cardholder wins | (the credit stands) | |
| Merchant wins: rebill D | +D | −D |

1. **Open:** the `dispute` update (`{ID, Amount}`) is validated against what's left after refunds and
   other disputes. It posts the provisional credit, so the statement's daily balances and interest
   stop counting the disputed amount right away, and it returns.
2. **Merchant response** (default 45 days): the `merchant-response` update (`{DisputeID, Accept}`).
   Accepting, or letting the deadline pass, means the cardholder wins. Contesting (`Accept: false`)
   sends the dispute to review.
3. **Review** (default 30 days): the `resolve-dispute` update (`{DisputeID, CardholderWins}`) records the
   analyst's ruling. A ruling that doesn't arrive by the deadline goes to the cardholder.
4. **Outcome:** if the cardholder wins, the dispute's points are clawed back like a refund's. If the
   merchant wins, the credit is rebilled and the points stay.

- Each dispute claims its money share when it opens. Its place in the points clawback chain is
  claimed when it's won, so the clawbacks always telescope to exact points (SPEC rewards), even when
  a lost dispute sits between refunds.
- A lost dispute keeps its share: the cardholder can't re-dispute or refund the same amount.
- The auth workflow stays open until every dispute resolves. `AuthResult.ChargedBack` is the total
  won. `Status` is `refunded` once refunds plus chargebacks equal the capture.
- The `disputes` query lists each dispute and its stage. Money steps retry until the ledger answers,
  because a provisional credit or rebill has nothing to compensate with.

## Ledger auditor (M15)

`AuditWorkflow` runs on a Temporal Schedule (`ledger-audit`, every 24h, overlapping runs skipped), and
on demand with `go run . audit`. It reports findings rather than fixing anything.

| Check | Rule |
|---|---|
| Card money | holds + posted + open-to-buy nets to 0, per card |
| Holds | never negative, per card |
| Points | a card's points plus those it redeemed are never negative (a refund after a redemption can take points below 0, never past what was earned); card points + redeemed + partner points-issued net to 0 |
| Payment memos | each card's `paid:s<N>` accounts + `payments` net to 0 |
| Whole ledger | every account sums to 0 |
| Stuck auths | no `AuthorizeWorkflow` running past its longest life (hold + refunds + both dispute deadlines: 120 days) |
| Stuck statements | no `StatementWorkflow` run older than two cycles (60 days) |
| Failures | no workflow failed or timed out since the previous audit (the last 24h) |
| Orphaned holds | no card holds money while no auth runs on it (checked twice, 2s apart, so an auth settling mid-audit isn't reported) |
| Unbilled | no card has a posted balance, owed or a credit, while no statement runs on it (checked twice the same way, so a ContinueAsNew isn't reported) |

- The workflow's result is the report, and each finding is logged. While the most recent scheduled
  audit has findings, `/healthz` reports `degraded: audit: <n> findings`, so the Operate prober files
  the incident with no new integration.
- The worker creates the schedule on boot if it's missing, and leaves an existing one alone.
- Account IDs are `card:<id>:<kind>` and `partner:<merchant>:points-issued`, and the audit quotes card
  IDs in visibility queries. So card IDs can't contain `:`, quotes or `\`, and `set-limit` rejects them.
- Each `AuthorizeWorkflow` tags itself with a `CardID` search attribute
  (`GetVersion("card-id-attribute")`), which the worker registers on boot. Auths started before
  tagging can't be attributed to a card, so while any is running the orphan check stands down.

## Freezing and closing cards (M16)

`cards.status` is `active`, `frozen` or `closed` (migration 5, `CHECK`), set with
`go run . freeze|unfreeze|close <card>`.

- **Frozen:** new auths decline with `Reason: Frozen`, and increments decline. Holds already placed
  carry on: captures, refunds and disputes in progress all finish, because freezing stops new credit,
  not existing obligations. `unfreeze` lifts it.
- **Closed:** like frozen, with `Reason: Closed`, and permanent. Freeze, unfreeze and `set-limit` on a
  closed card are refused, so a closed card can't be reopened by accident. The statement cycle keeps
  billing until a close finds nothing posted, nothing held and no auth still running on the card, then
  ends instead of continuing as new. Waiting for the last auth means a refund or chargeback can't land
  after the final statement.
- `PlaceHold` reads the status with the limit, so a status change applies to the next auth. Runs
  started before this replay unchanged: an old `PlaceHold` result is only `true`/`false`, and statement
  runs gate the new close step with `GetVersion("end-when-closed")`.

## Card replacement (M18)

A lost or stolen card gets a new number on the same account (ADR 0009):
`go run . replace <card> <new-number>`.

- **One account, many numbers.** The ID a card was created with is its account ID: its ledger
  accounts, `cards` row, `statement:<id>` and `CardID` attribute keep using it. `card_numbers`
  (migration 7, backfilled with each card's own ID) maps each number to its account. Replacing marks
  the old number `replaced_at` and adds the new one. Its primary key means a number can belong to
  only one account, ever.
- **Auths.** `ResolveCard` is a local activity that runs before `PlaceHold`. It maps the number to its
  account. A replaced number declines with `Reason: Replaced` and no attempt recorded, so a thief
  trying the old number can't trip the new card's velocity check. Otherwise the auth puts the account
  in `AuthRequest.CardID` and tags itself with it, so holds, captures, refunds, disputes, rewards,
  velocity and the audit all see one card. A number with no row is its own account, so an unknown
  number still declines `UnknownCard`.
- **Auths already running** on the old number carry on: captures, refunds and disputes settle on the
  account as usual.
- **Admin commands** (`set-limit`, `set-apr`, `freeze`, `unfreeze`, `close`, `replace`) accept any of the
  card's numbers and act on its account. `set-limit` with a new ID creates the card and its number,
  and refuses an ID that is already another card's number.
- **Refused:** replacing a number that was already replaced, a closed card, an unknown card, or
  replacing with a number already in use. The new number follows card-ID rules (no `:`, quotes or `\`).
  The card's status is unchanged, so a card frozen when it was reported lost stays frozen until `unfreeze`.
- **Accepted race:** an auth that resolved its number just before the replacement committed can still
  be approved on the old number. That's the same window a network has, and the auth still settles on
  the account.
- Runs started earlier replay unchanged: they never resolve, and their `CardID` is their account.

## Recurring charges (M19)

A subscription charges a card a fixed amount every cycle without the cardholder present (ADR 0010):
`go run . subscribe <id> <card> <merchant> <cents>` and `go run . unsubscribe <id>`.

- **One workflow per subscription**, `subscription:<id>`. Each run is one cycle. It charges at the start
  of the cycle (the first charge is at signup), then continues as new when the cycle ends. Billing
  stays anchored to the cycle start, even when retries took days. The default cycle is 30 days.
- **A charge is an ordinary auth.** `ChargeCard` sends an Update-with-Start `authorize`, then captures
  in full, like a network. So limits, velocity, status, the ledger, rewards, refunds, disputes and the
  audit all apply unchanged. Auth IDs are `<subscription>:c<cycle>:a<attempt>`, and the capture has a fixed
  update ID, so a retried charge never charges twice.
- **Account updater.** Each charge first looks up the card's current number (`CurrentNumber`), so a
  replaced card's subscriptions carry on with no re-signup (M18). Replaced numbers still decline for
  everyone else: nothing in the request can bypass that.
- **Declines.**
  - `OverLimit`, `Frozen` or `Velocity` puts the subscription **past-due** and retries after 1, 2 and 4 days
    (days 1, 3 and 7). A charge that succeeds clears it. One that fails after the last retry **lapses** it:
    no more charges.
  - `Closed` or `UnknownCard` **ends** it at once.
- **Cancel:** the `cancel` update stops future charges. A charge already made stands, and a refund goes
  through its auth as usual. Cancelling a subscription that has already finished fails: nothing is left to stop.
- The `subscription` query returns the cycle, status, total charged, failures in a row and the last
  decline reason.

## Decision deadline and timeout reversals (M20)

A network waits about 2 seconds for a decision. Without one, it declines the auth itself and sends a
timeout reversal. The workflow can't impose that deadline. The time is lost before its code runs (a
workflow task queued behind a busy worker) or inside a local activity, which a timer can't interrupt.
So the deadline belongs to the caller, as it does in real networks, and the issuer's job is to make
the reversal safe whenever it lands:

- **Before the hold** (it arrived with the start, or started the auth itself): `reverse` is accepted
  while deciding, and no hold is placed and no velocity attempt recorded. The auth ends `reversed`.
- **While the hold is being placed:** the reversal releases the hold as soon as it lands, and the
  `reverse` update returns once nothing is held. An update reaches a running local activity only when
  the SDK heartbeats the workflow task, so mostly this is a plain reversal just after the decision.
- **After a decline, or on an auth that has finished:** there's nothing to reverse, and it succeeds.
- `authorize` answers `Reversed` when a reversal beat the decision.

`authorizeWithin` (network.go) plays the network. It sends Update-with-Start `authorize` and waits up
to `DecisionDeadline` (2s). Without an answer, whatever the reason, it sends the reversal and reports
`Timeout`. The reversal is itself an Update-with-Start, so a start still in flight finds the auth already
reversed. It uses a fixed update ID, so a resend is a no-op. An auth ID runs once: the network's own
request, arriving late, starts nothing. `go run . authorize <auth-id> <card> <merchant> <cents>`
does the same from the command line.

No `GetVersion` is needed. The new paths start only from a `reverse` update accepted while deciding,
which runs from before M20 rejected. Rejected updates never reach history.

## Points redemption (M21)

Points become a statement credit, 1 point per cent, through the card's statement workflow: the `redeem`
update (`{ID, Points}`).

| Step | card points | points-redeemed | posted | open-to-buy |
|------|------------:|----------------:|-------:|------------:|
| Redeem P | −P | +P | −P | +P |

- **One posting**, keyed by the redemption ID, once per card ever. A resend, even in a later cycle,
  credits nothing more. A retry after the posting landed reports success, not "too few points"
  (`Posted` checks the key first).
- **A credit, not a payment.** It lowers the balance the next statement closes on, but doesn't count
  toward the minimum due, so a card that only redeems still pays a late fee.
- **Refused:** more points than the card holds (an update error), a used or empty ID, non-positive
  points, and a redemption while the statement is closing or while another is posting. Redemptions
  run one at a time, so two can't spend the same points.
- **Clawback after redeeming.** A refund that lands after a redemption claws its points back as usual,
  and can take the card below 0. The audit's points check is therefore points + redeemed ≥ 0: never
  clawed back more than was earned.
- Old statement runs replay unchanged. Registering a handler records nothing, and only a `redeem`
  update reaches the new activity.

## Subscription controls (M22)

A cardholder can see their subscriptions and stop one from their own side, without the merchant's help.

- **Listing:** `go run . subscriptions <card>` lists the account's running subscriptions with merchant,
  amount and status, whichever of its numbers each was signed up on, then the blocked merchants. Each
  `SubscriptionWorkflow` resolves its signup number's account once (`GetVersion("subscription-card-id")`),
  carries it in its terms, and tags every run with it as `CardID`. Merchant and amount ride in the
  workflow memo, set at `subscribe`, which continue-as-new keeps. The audit's and statements' `CardID`
  queries all filter on `AuthorizeWorkflow`, so the tag doesn't touch them.
- **Blocking:** `go run . block|unblock <card> <merchant>` (migration 8, `merchant_blocks`, per account
  so it survives replacement). The merchant's new auths decline with `Reason: MerchantBlocked` before
  the velocity check, so a block spends none of the card's velocity, and its increments decline too.
  Holds already placed still capture, refund and dispute.
- **A blocked merchant's subscription ends** at its next charge (`MerchantBlocked`, like `Closed`). Blocking
  is how a cardholder stops a subscription, and unblocking doesn't restart it: they sign up again.
- Old runs replay unchanged. Subscription runs from before the tag skip it, `PlaceHold`'s old results
  were only ever the existing reasons, and the subscription golden history from before is kept.

## Clearing (M23)

The `capture` update is the network's online completion. Real money moves later, in the network's
daily clearing file: one presentment per purchase, and they don't always match an auth. A tip clears
above the hold. A hotel clears after the hold expired. An in-flight purchase was never authorized. A
file gets resent. The issuer has already settled each presentment with the network, so it posts every
one exactly once, and disputes the ones it shouldn't have paid (ADR 0012).

`go run . clear <file-id> <records.csv>` starts `ClearingWorkflow` (`clearing-file:<file-id>`). Each CSV
line is a presentment: `id,auth-id,card,merchant,cents`, with `auth-id` empty when there was none. Each
record is planned, then applied, one at a time:

| Outcome | When | Posts |
|---|---|---|
| `matched` | the auth is holding, on this card, and covers the amount | a final capture on the auth |
| `over` | the same, but the amount is above the open hold | captures the whole hold; the rest is forced |
| `late` | the auth exists but isn't holding (expired, reversed, already captured) | forced |
| `unmatched` | no auth ID, no such auth, or the auth is on another card | forced |
| `duplicate` | the record already posted, from this file or another | nothing |
| `returned` | an unknown card, or no positive amount | nothing: it goes back to the acquirer |

- **A forced post is an auth.** It runs `AuthorizeWorkflow` as `clearing:<record-id>` with
  `AuthRequest.Forced`, then captures in full. `PlaceHold` skips the limit, status, merchant-block
  and velocity checks: the money has moved, and it isn't an attempt. It still needs a known card, and
  a replaced number posts to its account. Refunds, disputes, rewards and the audit all apply unchanged.
- **Once per record.** A capture carries its record ID (`Capture.Record`), and the auth refuses a
  second capture for one. A forced auth's ID is unique to its record, and auth IDs run once. Planning
  reads both (the auth's `auth` query, which also answers for a finished auth), so a resent record is
  a `duplicate`. Applying is idempotent: the capture's update ID is `clearing:<record-id>`, and a
  hold that went away between plan and apply makes the record `late` instead.
- **The plan is recorded.** Planning is its own activity, so a retried apply never decides again
  after its own capture changed the auth.
- The report counts each outcome and lists every record that wasn't `matched`, with what was
  captured and forced. Rerunning a file ID returns its first report.
- **Ceilings.** Duplicates are caught while the namespace keeps the closed workflows (its
  retention). A file is one workflow input (2MB, ~15k records). Split shipments clear as one
  `matched` record, then the later ones as `late`. All the money is right, but the hold is released at
  the first one.
- **Billing resumes.** A closed card's statements end once it owes nothing (M16), but a presentment
  can land after that. A forced post restarts them if they ended (`COMPLETED`), at the next statement
  number, because ledger keys and paid memos are per statement number. A card that never had
  statements, or whose statements were terminated, is left alone. Accepted race: a post landing
  during the final close's last workflow task restarts nothing; the audit's `unbilled` check names it.
- Old runs replay unchanged. The `auth` query records nothing, and `Forced` and `Capture.Record` are
  zero in every earlier history.

## Autopay (M24)

A cardholder can have each statement pay itself on its due date: `go run . set-autopay <card>
off|min|full` (migration 9, `cards.autopay`, default `off`, per account so it survives replacement).

- **When:** on the due day, before the late fee check, so an autopaid statement never takes the fee.
  The setting is read then, so a change applies to the next due date, even mid-cycle.
- **How much:** `min` pays the minimum due, `full` the statement balance, less whatever the statement
  has been paid since it closed. Nothing is due on a credit, a zero balance, or the first cycle.
- **A payment like any other.** It posts through `Pay` with payment ID `autopay:s<N>`, so it counts
  toward the minimum and the grace period, posts once however often the activity retries, and a
  `full` autopay waives the next interest. The `pay` update rejects IDs starting `autopay:`, so a
  cardholder's payment can't take that key first.
- **It pays the statement, not today's balance.** A refund or redemption since the close isn't a
  payment, so a `full` autopay still pays the whole statement and leaves a credit.
- **No bank.** There's no funding account to fail, so autopay always succeeds; real money is a non-goal.
- Accepted race: a `pay` still posting while autopay reads the paid total is paid twice over, and
  the overpayment is a credit.
- Old runs replay unchanged (`GetVersion("autopay")`), and the statement golden history from before is
  kept.

## Statement history (M25)

A statement run carries only the statement it last closed, and Temporal forgets closed runs after its
retention. So each close also keeps the statement in the ledger's store (migration 10, `statements`,
one row per card and statement number).

- **What's kept:** number, balance, minimum due, fees, interest, the close time, and the due time (the
  day end the late fee is checked at). `go run . statements <card>` lists them oldest first.
- **Paid is live.** It isn't stored: each listing reads the statement's paid account (`paid:s<N>`), so a
  payment made after the close shows against the right statement.
- **Once.** The row is keyed by card and number and the first write wins, so a retried activity changes
  nothing. Restarted statements (M23) continue the numbering, so they never collide.
- History starts with this change: statements closed before it aren't recovered. Old runs replay
  unchanged (`GetVersion("statement-history")`), and the statement golden history from before is kept.

## Dispute reasons (M26)

Every new dispute names its reason (`Dispute.Reason`), as a network's dispute does:

| Reason | The cardholder says | Amount |
|---|---|---|
| `fraud` | they didn't make the purchase | all that's left of the charge |
| `duplicate` | it was charged twice, and this is the copy | all that's left of the charge |
| `not-received` | it never arrived | any part |
| `not-as-described` | it arrived, but not as sold | any part |
| `credit-not-processed` | the merchant promised a refund that never came | any part |

- "All that's left" is the capture less refunds and other disputes. A partial fraud or duplicate claim
  makes no sense, so the update rejects it.
- The `disputes` query shows each dispute's reason.
- Only the update's validator checks the reason. The handler runs again on replay, and disputes opened
  before reasons have none, so it doesn't check, and the dispute golden history replays unchanged.

## Authorized users (M27)

A cardholder can give someone else a card on their account (ADR 0013):
`go run . add-user <card> <user-number>` and `go run . remove-user <user-number>`.

- **Same account.** A user's number authorizes on the account like any of its numbers (M18): one
  limit, balance, statement, points, velocity count and status. Freezing or closing the card covers
  every user. A user can also have a monthly limit of their own (M28).
- **Replacement is a chain.** Migration 11 adds `replaced_by`, `authorized_user` and `removed_at` to
  `card_numbers`, and backfills each replaced number's successor from its account's one live number.
  `replace` records the successor and passes the user flag on, so a user's lost card is replaced on
  its own, and the primary's replacement leaves users alone.
- **Account updater.** `CurrentNumber` follows the chain from the number a subscription signed up on,
  so a user's subscription follows the user's card, not the primary's.
- **Removing a user** stamps `removed_at`. The number declines with `Reason: Removed`, records no
  attempt (as `Replaced`), and its subscriptions end. Auths already placed still settle on the account,
  and clearing still forces presentments onto it. Only a user's live number can be removed; the
  primary is closed with `close`.
- **Refused:** adding a user to a closed or unknown card, a number already in use, or one that breaks
  card-ID rules; removing a number that isn't a live user; replacing a removed number.
- `go run . numbers <card>` lists the account's numbers: primary or user, and live, replaced (by what)
  or removed.
- Runs started earlier replay unchanged: `ResolveCard`'s recorded results have no `Removed`, so they
  take the same branches.

## Per-user limits (M28)

A cardholder can cap what an authorized user spends each month (ADR 0014):
`go run . set-user-limit <user-number> <cents>`, or `none` to lift it.

- **What it caps.** What the user's number holds in a calendar month (UTC), on top of the account's
  limit. A hold counts. What a capture or expiry releases, a refund returns, or a chargeback the
  cardholder wins comes back off, in the month the auth was made. A lost dispute's rebill keeps it.
  Over the limit declines `OverLimit`, like the account's limit.
- **One atomic step.** `PostWithin` takes a list of caps. A user's hold also posts to a memo account
  for that user and month, `card:<account>:spend:<user>:<month>`, which is balanced by
  `card:<account>:spend`. Both caps are checked under the same row locks, so concurrent auths by one
  user can't overspend either limit.
- **The month** is the auth's decision time (`workflow.Now`), carried in the request as `SpendMonth`
  with the user's number (`User`). Every later release from that hold credits the same month.
- **Increments** check the user's limit too. **Forced presentments** count toward it but are never
  refused (M23).
- **A user is their first number.** Migration 13 adds `card_numbers.user_id` and backfills it by
  walking each user's chain from its first number. Replacements inherit it, and the spend memo and
  the limit are keyed by it, so a new card carries the month on.
- **Limits live** in `card_numbers.spend_limit` (migration 12, nullable, non-negative), on every number
  of the user's. Only a live user's number takes one, and setting it through any live number sets it
  for the user.
- `numbers <card>` shows each user's limit and what they've spent this month, on their latest number.
- Runs started earlier replay unchanged: `ResolveCard`'s recorded results have no `User`, so they
  carry no user. A won chargeback's `ReturnSpend` runs behind the `user-spend-chargebacks` version,
  which only user auths ask. `testdata/history-user_limits.json` records one.

## Non-goals

- Real card networks (ISO 8583), PCI scope, or real money.
- UI. A CLI and `temporal` web UI are enough.
- Multi-region / multi-cluster Temporal.
- Temporal Cloud — the local dev server (`temporal server start-dev`) is free and sufficient.

## Milestones

- **M1**: Temporal Go SDK wired up; authorization workflow skeleton tested with the SDK test suite (no server needed); in-memory ledger with a balance invariant test.
- **M2**: Hold → capture / expire using signals and timers; idempotent activities.
- **M3**: MySQL ledger (transactions + unique idempotency keys); reversals and refunds as compensations.
- **M4**: Rewards accrual and refund clawback.
- **M5**: Failure drills + writeup (README demo, blog post) → resume Open Source line.
- **M6**: Synchronous approve/decline via Update-with-Start.
- **M7**: Capture, reverse and refund as validated updates.
- **M8**: Incremental auth and multiple captures.
- **M9**: Monthly statement cycle (ContinueAsNew, query, late fee, interest).
- **M10**: Velocity check (more than 5 auths in 60s declines).
- **M11**: Per-card config tables and versioned migrations.
- **M12**: Statements start with the card; per-card APR; average-daily-balance interest.
- **M13**: Disputes (provisional credit, merchant response, analyst review, chargeback or rebill).
- **M14**: Operate stage: `/healthz` with dependency checks, SDK metrics via expvar, SLO contract (ADR 0006).
- **M15**: Nightly ledger auditor on a Temporal Schedule.
- **M16**: Freezing and closing cards.
- **M17**: Deploy to Fly.io on release tags (ADR 0007).
- **M18**: Card replacement: a new number on the same account (ADR 0009).
- **M19**: Recurring charges: subscriptions with retries, lapse, cancel and account updater (ADR 0010).
- **M20**: Decision deadline: timeout reversals that leave no hold, whenever they land.
- **M21**: Points redemption for statement credit.
- **M22**: Subscription controls: list a card's subscriptions, block a merchant.
- **M23**: Clearing: post every presentment once, matched to its auth or forced (ADR 0012).
- **M24**: Autopay: a statement pays its minimum or full balance on the due date.
- **M25**: Statement history: every closed statement kept and listed, with what it has been paid.
- **M26**: Dispute reasons: every dispute names one; fraud and duplicate claims cover the whole charge.
- **M27**: Authorized users: more live numbers on one account, each with its own replacement chain (ADR 0013).
- **M28**: Per-user limits: a user's monthly spend capped in the same atomic step as the account's limit (ADR 0014).

## Success criteria

All met as of M5. Evidence in `workflow_test.go`, `ledger_test.go`, and `drill_test.go`:

- [x] Ledger sums to zero after every test and every drill.
- [x] A workflow survives a worker kill mid-hold and completes correctly on restart.
- [x] Duplicate `capture` signals post exactly once (and duplicate refund IDs).
- [x] Workflow replay test passes (determinism checked with the SDK replayer, against committed golden histories).
- [x] `go test -short ./...` stays under 10s; PR gate green.

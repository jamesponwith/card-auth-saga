# A card authorization saga on Temporal, and proving it keeps the money straight

Card authorization looks like one request, but it's a long-running process with money at every step. The
issuer places a hold, waits up to a week for the merchant to capture, settles the captured amount, releases
the rest, accrues rewards, and keeps taking refunds for another month. Every step has to survive retries,
crashes, and duplicate messages without posting money twice or losing it.

At Capital One I built resiliency machinery for card authorizations the hard way: distributed leases on
DynamoDB, and retries and failover logic that we wrote and operated ourselves. This project asks a narrower
question: how much of that does a durable-execution engine take off your hands, and what still has to be
designed carefully? The answer turned out to be "the orchestration, but not the ledger".

## Shape

- **One workflow per authorization** (`AuthorizeWorkflow`), which lives as long as the transaction:
  - An `authorize` update, sent with Update-with-Start, returns approve or decline as soon as the
    hold is placed, with a reason: over the limit, velocity, frozen, closed, or unknown card.
  - The hold takes increments and partial captures until a final capture, a reversal, or a 7-day
    timer closes it.
  - After capture it takes refunds and disputes. A dispute credits the card provisionally, waits on
    the merchant and then an analyst, and ends in a chargeback or a rebill.
  - Each of these is a validated update, or a signal for callers that don't wait for an answer.
- **One workflow per card for statements** (`StatementWorkflow`), started when the card is created.
  Each run is one cycle: daily balance samples, a late fee on the due day, and interest on the average
  daily balance at close. Then it continues as new, so history never grows past a cycle. A closed
  card's cycle ends once nothing is owed.
- **A nightly auditor** (`AuditWorkflow` on a Temporal Schedule) checks the ledger's invariants and
  looks for stuck or failed workflows. The worker's `/healthz` reports any findings, so the Operate
  stage's prober turns them into incidents.
- **A double-entry ledger** (MySQL, `database/sql`, versioned migrations). Every posting sums to zero,
  and every posting is keyed `<workflow ID>:<step>` with a unique index, so a retried activity hits the
  duplicate key and becomes a no-op. Card limits, APRs, partner rates and card status live in tables
  next to it.
- **Compensations, not mutations.** Reversals, failed captures, refunds, provisional credits and rebills
  each post new balancing entries. History is never edited.
- **Rewards in points**, funded by the brand partner's account, so points balance the same way money
  does. Clawbacks chain so that a full return always lands on exactly zero points.
- **Eight version gates and seventeen recorded histories.** Every change to a workflow's commands was gated
  with `GetVersion`, and replays of histories recorded before each change catch any that weren't.

## What Temporal did not solve

**Check-then-act on the limit.** M1 checked the card's limit in one activity and placed the hold in the next.
Temporal ran both reliably, which didn't help: two concurrent authorizations on one card could both pass the
check. The fix belongs in the ledger. `PostWithin` locks the card's account rows (`SELECT … FOR UPDATE`, in
sorted order) so the check and the hold commit in one transaction. Removing the lock as an experiment
let MySQL accept **20 holds worth 200 against a limit of 100**, in 3 of 3 runs. With it, exactly 10 get through.

**A deadlock hiding in "create if missing".** `INSERT IGNORE` on an account row that already exists takes a
shared lock, and `FOR UPDATE` then needs to upgrade it. Two holds on one card would each hold the shared lock
and wait on the other. Account rows are now created before the transaction starts.

**Rounding.** Clawing back each refund's own rounded points leaves stray points after a full refund
($2.00 refunded as $1.50 + $0.50 claws back 1 + 0 of 2 points). The clawback is instead computed
as points(remaining before) − points(remaining after), using the rate fixed at settlement, so a full refund
always lands on exactly zero, even if the partner changes its rate in between.

**Check-then-act, again, inside the workflow.** With signals, one loop handled one request at a time.
Updates run as concurrent handlers. Workflow code is single-threaded, but every activity is a yield
point, so a second capture could pass its validator while the first was still posting. Each step
now claims its share before its first activity: a capture or release marks the hold busy, and a
refund reserves its amount and ID. Updates also exposed two timing gaps that a single signal loop
could never hit: a refund arriving before settlement rewards had posted, and the refund window
closing mid-refund. The test environment can't produce either, since activities there take no
time, so a drill with a slow ledger forces both.

## Failure drills

These run the real worker against a real Temporal dev server (the SDK downloads and starts it), on the
in-memory ledger or on MySQL. Each drill checks exact balances afterwards, then replays the recorded
history:

| Drill | What happens | Result |
|---|---|---|
| Worker killed mid-hold | Stop the only worker, signal capture while nothing is running, start a fresh worker | Capture lands once; hold cleared; rewards accrued |
| Duplicate signals | 3× the same capture, 3× the same refund ID | One capture, one refund, points 250 |
| Activity times out after writing | The ledger commits each write, then stalls past a 1s activity timeout, so Temporal retries | Every step posts exactly once |
| Update-with-Start, sent twice | The caller starts the auth and waits on the `authorize` update; a retry reuses the auth ID | `true` both times, one hold |
| Update-with-Start, declined | An over-limit auth | `false`, then the workflow closes as declined |
| Increments and split capture | +$200 increment approved, +$500 declined by the limit, $300 partial capture, $250 final capture | $550 captured, the last $50 released, 550 points |
| Statement cycles | 1s cycles of ten 100ms days: pay $10 in the first (sent twice, one update ID), then pay nothing | One payment; $25 fee on day 4; $3.47 interest on the daily balances; next statement $518.47; both statements kept in the history; the closed run replays |
| Autopay | A card on full autopay owes $500 at its first close | Paid in full on day 4: no fee, no interest; statement 2 owes nothing; the closed run replays |
| Disputes | Seconds-long deadlines: one dispute contested and won, one the merchant never answers, one contested and lost | $250 charged back, $50 rebilled, 150 points kept; the history replays |
| Worker process | `run` as `main` calls it: ops port taken, then started, probed, cancelled | Refuses to start without its ops port; `/healthz` ok with the version; SDK metrics served; stops on cancel and closes the port |
| Audit | A live hold and a failing workflow; a stray hold; a credit with no statement beside a billed card and a paid-off one; the audit command; the schedule created twice and triggered, then triggered again with no worker | Both named; the stray hold orphaned; only the credit unbilled; the command exits naming both; one schedule; `/healthz` degraded by its findings, and still degraded while the next audit runs |
| Card lifecycle (MySQL) | `set-limit` a new card, then raise its limit | One running statement cycle, same run both times |
| Updates mid-step | Every write stalls 1.5s; a refund update is sent the moment its capture returns, twice with one update ID, and the 1s window closes while it posts | One refund; points clawed back; a new update ID for the same refund is rejected |
| MySQL outage | `/healthz` while the database refuses connections | `degraded: mysql: connection refused` |
| Card replacement (MySQL) | Hold $300 on a card, `replace` it, then auth on both numbers | The old number declines `Replaced`; the new one shares the limit ($400 approved, the next $400 declined `OverLimit`); both captures post to one account, 700 points; all 4 auths carry the account's `CardID` |
| Subscriptions (MySQL) | A 3s cycle: the card replaced, frozen past a charge, unfrozen, closed; then one charge attempt sent twice, approved and declined | Charges follow the new number; `past-due` while frozen, active after; `ended` on close; every charge settled with its points; each retried attempt charges once |
| Decision deadline | Every hold stalls 1.5s after posting. A reversal arrives mid-hold; a 300ms network times out on an approval and on a decline; a reversal arrives before its own request | Every late hold released, nothing placed after a reversal, each auth ran once, nothing held |
| Decision in time | An approval inside the deadline, then a reversal | The $400 hold stands, then is released |
| Points redemption | Redeem 2,000 of 3,000 points, then 1,500 of the 1,000 left | A $20 statement credit; the second redemption refused |
| Clearing | A file of eight presentments: a stranger on an open hold's auth ID, an exact match, a tip over the hold, one after expiry, one never authorized, one past the limit, a resend, a zero. Then the file again, and four records in a new file | Each posts once: $1,490 against a $1,000 limit, 1,490 points; the stranger returned; both resends `duplicate`; a forced post refunds like any auth |
| Clearing after the last statement | A closed card's statements end; a $50 presentment clears afterwards, and $10 on a card that never had statements | Billing resumes at statement 1; the other card gets no statements |
| Authorized users (MySQL) | A user added, subscribed on a 2s cycle; the user's card replaced, then the primary's; the user removed | The subscription follows the user's own chain and charges twice; `numbers` lists both chains; on removal the subscription ends (`Removed`), the user's card declines `Removed`, the primary's new card still authorizes |
| User limits (MySQL) | A user with a $15 monthly limit authorizes $10, then $10 more; the first is reversed, then $10 again; their card is replaced and $10 tried on the new one; the $10 is captured and $4 charged back | Approved, declined `OverLimit`, approved: the released hold gave the room back; the new card declined `OverLimit` (the month carried over); `numbers` shows the limit and $6 spent this month on the new card; the history replays |
| Subscription controls (MySQL) | Subscriptions signed up on the old and new numbers; a merchant blocked mid-subscription, then unblocked | Both listed under the account; the blocked merchant's subscription `ended` (`MerchantBlocked`) at its next charge; its auths decline until unblocked |

M8 changed which activities a capture runs, so it is the first change those recordings had to
survive. `workflow.GetVersion` tags new runs. Runs without the tag stay on the old `CaptureHold`
and `ReleaseHold` and reject partial captures and increments. Removing the gate makes 5 of the 6
older recordings fail to replay.

The recorded histories are committed under `testdata/`. On every commit, `TestReplayGoldenHistories`
replays them against the current workflow code. As a check, I added one extra activity call at the start
of the workflow: all three replays failed with Temporal's nondeterminism error (`TMPRL1100`).

## Every guard is mutation-tested

Each safeguard was removed on purpose to confirm a test notices:

| Removed | Caught by |
|---|---|
| Idempotency on posting keys | retry tests; the timeout drill posts the capture twice (60,000 vs 30,000) |
| Row locks in `PostWithin` | concurrent-hold contract test against MySQL |
| Release when a capture fails | `TestFailedCaptureReleasesHold` |
| Refund-ID dedupe | *resent refund ID posts once* |
| Per-request hold duration | *hold expires before capture* |
| Remaining-spend clawback | *odd refunds claw back every point* |
| Rate fixed at settlement | `TestRewardRateFixedAtSettlement` |
| Workflow determinism | golden history replay |
| Capture/release claims the hold before posting | *concurrent captures post once*, *capture during reverse rejected* |
| Refunds reserve their amount before posting | *concurrent refunds can't over-refund* |
| Workflow waits for in-flight refunds | mid-step drill: the refund posts, its points are never clawed back |
| Capture returns only after settlement rewards | mid-step drill: the refund is rejected as too early |
| Old runs keep the single-capture activities (`GetVersion`) | 5 of the 6 pre-M8 golden histories fail to replay |
| A partial capture leaves the rest of the hold open | *split shipment*, *partials can't exceed the hold* |
| Release takes only what's still held | *expiry/reverse after a partial releases the rest* |
| Payments still posting finish before the statement closes | *in-flight payment*: interest charged on $500, not $490 |
| A statement's paid total comes from the ledger | `TestStatementPaymentResentNextCycle`: a payment resent in the next cycle waives its late fee |
| Old statement runs keep counting Paid themselves (`GetVersion`) | the pre-change statement recording fails to replay (`TMPRL1100`) |
| Payments arriving mid-close are rejected | *mid-close payment* accepted while interest posts |
| Velocity: more than 5 attempts in 60s declines | `TestVelocityCheck`: the 6th attempt is approved |
| A retried attempt counts from its first recorded time | `TestRecordAttempt`: a retry sees the attempts that arrived since |
| Migrations run under an advisory lock | 8 concurrent boots: duplicate version rows without it |
| A boot that can't get the lock refuses to migrate | *migrate waits for the lock*: tables created unguarded |
| The lock is released, not left on a pooled session | *a running worker doesn't block the next boot* |
| Every migration is re-runnable | re-applying all migrations on a migrated database; adopting pre-versioning schemas |
| A database newer than the binary is refused | *refuses newer database* |
| `CHECK` constraints on limits and rates | negative limit or rate accepted |
| A config read error fails the auth, never declines it | *config outage is not a decline*: every card declined as unknown |
| A failed rate read is retried, not defaulted | *reward rate outage retries*: settlement fixes the default rate for good |
| Statement ledger steps retry until the ledger answers | *rides out ledger outage*: 8 failures end the card's billing |
| The late fee posts before that day's sample | *nothing paid: fee and interest* |
| Interest waived when the last statement was paid in full | *paid in full*, *overpaid* |
| Credit days count as zero | *credit days count as zero*: a refund's credit offsets interest owed |
| APR read from the card's config | *statement APR from config* |
| Refunds and disputes share one cap | *dispute over what refunds left*, *refund over what disputes left* |
| The auth stays open until its disputes resolve | *contested, no ruling*: the auth ends with the dispute unsettled |
| Missed deadlines go to the cardholder | *no merchant response*, *contested, no ruling* |
| A lost dispute is rebilled | *contested, merchant wins* |
| A won dispute claims its place in the points chain when it's won | *two chargebacks won together*, *chargeback then refund*: a point clawed twice |
| Disputes open only once the charge settles | *dispute waits for settlement*: a quick win would claw back at rate 0 |
| The dispute update returns after its credit posts | *dispute returns after credit* |
| A credit the ledger refuses fails the update | *dispute credit failure is reported* |
| Accepting ends a dispute at once, not at the review deadline | *disputes query*: an accepted dispute still open |
| `/healthz` checks Temporal, then MySQL | *worker health, Temporal down*; operate drill: a MySQL outage reads "ok" |
| The worker listens before starting work | worker drill: starts without its ops port, invisible to the prober |
| The SDK reports into the served metrics | worker drill: `/debug/vars` has no Temporal series |
| Metrics series: sorted tags, gauges set, timers totalled | `TestExpvarMetrics` |
| Each audit invariant (card money, holds, points, memos, points net, total) | `TestAuditLedger`, one row per break |
| Stuck auths and failed workflows are found | audit drill: either one missed |
| Health follows the latest finished audit | audit drill: health ok while an audit has findings, or while the next one runs |
| Frozen and closed cards decline new auths | *card status*: frozen and closed both approved |
| Holds placed before a freeze still settle, but can't grow | *frozen after the hold*: an increment granted |
| A closed card's statements end only once nothing is posted or held | *statement ends for closed card*: ends with a balance, a hold or a credit |
| Closed is final, and a closed card's limit can't change | *card status transitions*: a closed card reopened or re-limited |
| Clearing: a record captures an auth once | `TestCaptureRecordOnce`; clearing drill: a resent record forced as late, $300 posted twice |
| Clearing: a forced auth's existence marks its record posted | clearing drill: a resent unmatched record posted again |
| Clearing: the auth must be on the presentment's card | clearing drill: a stranger's $10 captured from another card's hold |
| Clearing: an auth that isn't holding makes the record late | clearing drill: an expired auth's presentment reported `over` |
| Forced posts skip the limit, status, block and velocity checks, and post on a replaced number | `TestForcedPresentment`: money the network paid, declined |
| A forced post restarts a closed card's ended statements | drill: $50 posted, no statement running |
| Restarted statements carry on the numbering | drill: billing restarts at statement 0, whose ledger keys are spent |
| A card that never had statements gets none | drill: the never-billed card starts billing |
| Each close keeps its statement once, with close and due dates; history lists oldest first with paid read live | `TestStatementHistoryKept`, `TestLedgerStatements` (memory and MySQL): history not kept, a wrong due date, a retry overwriting, paid not read, newest first |
| A dispute names a known reason; fraud and duplicate claims cover all that refunds and disputes left | `TestDisputeReasons`: no reason, an unknown one, or a partial fraud or duplicate claim accepted |
| Replacements form a chain per card; the account updater follows the number's own | `TestCurrentNumber`, `TestAuthorizedUsers`, `TestMigrateBackfillsSuccessors`: one hop only, no successor recorded, no backfill |
| Only a live authorized user's number can be removed, and it declines `Removed` with no attempt | `TestAuthorizedUsers`, `TestCardReplacement`: the primary or a replaced number removed, a removed number replaced, removal not reported or declining `Replaced` |
| A user's replacement stays a user's | `TestAuthorizedUsers`: the replacement can't be removed |
| A user's monthly limit is checked with the account's, in one step; releases give room back, other months and the primary don't count | `TestUserLimit`, `TestLedgerPostWithinCaps` (memory and MySQL): only the first cap checked, the user cap skipped, a release not credited, the wrong month, a forced post not counted, memos for the primary |
| An unreadable user limit fails the auth | `TestUserLimitUnreadable`: approved uncapped |
| Refunds and won chargebacks give the month's room back; a rebill keeps it | `TestUserLimit`: the refund or chargeback not credited, credited at half, or a non-user dispute running `ReturnSpend` |
| A user's spend and limit follow them to a replacement card | `TestUserLimit`, `TestAuthorizedUsers`, `TestMigrateBackfillsUserIDs`: keyed by the number, the limit set on one number only, the backfill stopping at the first number or starting mid-chain |
| Only a live user's number takes a limit; a replacement keeps it | `TestAuthorizedUsers`: the primary or a removed number limited, a negative limit, the limit dropped on replacement |
| A removed user's subscription ends | `TestSubscriptionCycle`: it retries as past-due |
| Autopay pays before the late fee, net of what's been paid, minimum or full | `TestStatementAutopay`: the fee charged, autopay skipped, paid twice, or full paid as min |
| A cardholder's payment can't take autopay's ID | `TestStatementAutopay`: autopay posts nothing and the fee lands |
| Every auth tags itself with its card | *auth tags CardID*; audit drill: an orphan reported for a card whose auth is running |
| Orphaned holds are found, but not while untagged auths run | audit drill: a stray hold missed, or reported despite an untagged auth |
| A balance, owed or a credit, with no statement running is unbilled | audit drill: the credit missed, or a billed or paid-off card reported; the audit command doesn't name it |
| A suspect is a finding only if both passes find it | `TestConfirmedTakesBothPasses`: a settled card reported |
| A closed card's statements wait for its last running auth | audit drill: statements end with an auth still open |
| A card's velocity attempts are serialized, with strictly increasing times | *record attempt concurrent* on MySQL: repeated counts; *record attempt*: a late attempt undercounted |
| An increment claims the hold | *capture during increment rejected*: otherwise a final capture strands the increment |

Two experiments removed code instead. Cancelling the hold timer after capture survived mutation,
because a finished workflow cleans up its own timers, so it was deleted. Likewise, waiting for all
update handlers to finish before a decline closes the workflow: without it, the update still answered
in the test environment and on a real server, because a waiting handler runs in the same workflow
task that sets the decision. That wait was deleted too.

One mutation survives on purpose. The merchant-response handler re-checks the dispute's stage
after its validator. On a real server, a deadline timer and the response can arrive in the same
workflow task, and the dispute's goroutine can run between the validator and the handler; without
the re-check, the update would report success for a response that was ignored. The test environment
always runs the handler first, so it can't produce that order.

A note on the test environment: it caps "retry forever" at 10 attempts so a unit test can't hang,
so the outage test fails 8 times. That's past the saga's limit of 5, and under the test cap.

The first version of the orphaned-hold check queried visibility once per card holding money, with
a 2-second recheck each. It passed on the in-memory ledger and timed out against the shared MySQL
database, which held every test's cards. Now it lists running auths once, compares that set with every
card holding money, and rechecks the suspects together.

The auditor's first real run checked the 778 accounts that every test and drill had written to the
shared MySQL database during development, and found nothing.

## Under load

`CAS_LOAD=1 go test -run TestLoad` drives the real worker against a Temporal dev server and MySQL 8.4,
at 50-way concurrency. Each approved auth is also captured. Typical numbers from three runs on an
Apple M5 Pro:

| Scenario | Throughput | Decision p50 / p99 | Approved |
|---|---|---|---|
| Spread: 400 auths over 100 cards | ~140 auths/s, each also captured | ~130 / ~570–770 ms | all 400 |
| Hot card: 400 at once on one card | ~300–470 auths/s | ~85 / ~240–340 ms | exactly 5 |
| Limit contention: 100 auths over 20 cards, limits cover 3 each | ~200 auths/s | ~110 / ~320 ms | exactly 60 |

The counts are the point. The velocity check admits exactly 5 of 400 simultaneous attempts on one card,
the ledger's row locks admit exactly the 3 that each limit covers, and the auditor finds nothing
afterwards. The velocity count used to be exact only by luck: 20 attempts racing on one card got counts
like 10, 12, 20, 20. Now each card's attempts are recorded one at a time under a lock row, with strictly
increasing times, so arrival order is time order and racing attempts get counts of exactly 1 through 20.

Two changes took decisions from ~150–180ms to these numbers:

- **`PlaceHold` as a local activity** (`GetVersion("local-place-hold")`). It's the only step a
  decision waits on, and it now runs inside the workflow task instead of a round trip through the
  activity task queue. With everything else equal, median decision latency fell by 30–45%: spread
  ~180 → ~130ms, hot card ~160 → ~85ms, contention ~150 → ~110ms. p99 was the same or better.
- **A real connection pool.** `database/sql` keeps only 2 idle connections by default, so under load
  most queries opened and authenticated a new MySQL connection. Keeping 64 idle raised hot-card
  throughput from ~350 to ~470 auths/s and cut its p99 tail.

The rest of the decision time is mostly the dev server's SQLite persistence. A production Temporal
cluster is the next lever.

## On Fly

The laptop numbers above don't carry over. `deploy/fly/load-drill.sh` (ADR 0008) ran the same test
against a throwaway copy of the Fly stack: same recipes, sizes and region, with a ~20ms round trip
from the load generator. Every row kept the counts exact and the audit clean. Only the speed changed:

| Fly stack | Spread (400) | Hot card (400) | Contention (100) |
|---|---|---|---|
| As first deployed: shared CPUs, SDK default pollers, SQLite rollback journal | 3/s, p50 9.6s | 2/s, p50 7.7s | 3/s, p50 12.1s |
| + Temporal's SQLite in WAL mode | 6/s, p50 6.3s | 5/s, p50 5.6s | 7/s, p50 6.0s |
| + 16 workflow / 8 activity pollers | 6/s, p50 3.2s | 5/s, p50 4.4s | 8/s, p50 3.1s |
| + dedicated CPUs (`FLY_VM_SIZE=performance-1x`) | 18/s, p50 0.8s | 31/s, p50 1.2s | 27/s, p50 0.7s |

The worker's own timers (which the drill prints) found each limit in turn:

- **Pollers.** MySQL work stayed fast throughout: ~30ms to place a hold, ~25ms to settle. Each
  workflow task, though, waited 2.4s in Temporal's queue. The SDK's 2 pollers each spend a network
  round trip per task, about 14 tasks/s, and each auth takes ~7 tasks. On a laptop that round trip is
  under a millisecond, so 2 pollers never showed up as a limit. The worker now runs 16 and 8.
- **SQLite's journal.** The CLI's server uses SQLite's rollback journal, which costs several syncs
  per commit on a Fly volume. WAL with `synchronous=full` is just as durable and doubled throughput.
- **Shared CPUs.** With those fixed, polls themselves took ~1.1s: the server was throttled. On
  dedicated CPUs the same stack ran 3–6x faster, and decisions landed under a second at the median.

Production runs on shared CPUs, so it gets the first two rows' fixes but not the third. Dedicated
CPUs cost about $90/month for the three machines, against about $10/month now. At a few auths per
second, a decision on shared CPUs takes seconds, longer than a card network waits. Move to dedicated
CPUs before taking real traffic. Two drill-only traps came up along the way. `deploy --vm-size`
loses to the config's `[[vm]]`. And resizing a machine just after it's created restarts MySQL in the
middle of its first boot, which leaves its new datadir unbootable. `deploy.sh` therefore writes the
size into the config.

## In production

A `v*` tag deploys to Fly.io (ADR 0007): MySQL, a single-process Temporal persisted to SQLite on a
volume, and the worker, with only `/healthz` public. The first deploy, `v0.1.0`, created the MySQL app and
then failed on `flyctl deploy --region`, a flag flyctl doesn't have. The deploy script's unit test stubs
flyctl and accepts any flag, so it couldn't notice. `v0.1.1` fixed the flag and added a test that checks
every flag the script uses against the real flyctl's `--help`.

A deploy that fails its smoke test now rolls back: the script records the running worker's image
digest before deploying, and redeploys it if the new version never reports `ok`. Deploying by digest was
proved on production by redeploying the running image. A schema migration is the one thing it can't
undo, because the old worker refuses the newer schema, so for that case it says to fix forward.

`v0.1.1` came up healthy. Before switching on the Operate probe, I ran a real transaction against it:
a card created with the worker's own `set-limit`, an auth approved and captured through a `fly proxy`
tunnel to the private Temporal, the card's statement cycle running, and the production audit clean.

Releases after that could be rehearsed first. The upgrade drill (ADR 0011) restores production's latest
volume snapshots into throwaway apps and runs the candidate worker on them, against real data and
in-flight workflows. Production ran through `v0.1.5`. In November 2026 it was taken down to stop
its cost, and the prober and restore drill were switched off with it. A `v*` tag brings it back.

## How it was built

Each milestone in SPEC.md went through the agentic flywheel: a tracked issue, a branch, a fast pre-commit
gate (fmt, vet, `go test -short` in about a second), a local AI review before every push, and a CI gate
(lint, plus `-race` tests against a MySQL service container) before a human merge.

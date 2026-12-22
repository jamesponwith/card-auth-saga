// Command card-auth-saga runs the Temporal worker for the card authorization
// saga against a local server (`temporal server start-dev`, or TEMPORAL_ADDRESS).
// Set CAS_MYSQL_DSN to keep the ledger and card config in MySQL; otherwise both
// live in memory. The worker serves /healthz on CAS_HTTP_ADDR (default :8080)
// for the Operate stage (ADR 0006), and /debug/vars there too unless
// CAS_DEBUG_ADDR gives the metrics a port of their own.
//
//	card-auth-saga                                run the worker
//	card-auth-saga set-limit <card> <cents>       create or update a card, and start its statements (MySQL)
//	card-auth-saga set-apr <card> <basis-points>  set a card's APR, from its next statement (MySQL)
//	card-auth-saga set-autopay <card> off|min|full   pay each statement's minimum or balance on its due date (MySQL)
//	card-auth-saga set-rate <merchant> <points>   set a partner's points per $1 (MySQL)
//	card-auth-saga freeze|unfreeze|close <card>   decline new auths; closing is final (MySQL)
//	card-auth-saga replace <card> <new-number>    a new number on the same account; the old one declines (MySQL)
//	card-auth-saga add-user <card> <user-number>  an authorized user's own number on the account (MySQL)
//	card-auth-saga remove-user <user-number>      the user's number declines Removed from now on (MySQL)
//	card-auth-saga set-user-limit <user-number> <cents>|none   cap what the user spends each calendar month (MySQL)
//	card-auth-saga numbers <card>                 list the account's numbers, and each user's limit and spend this month (MySQL)
//	card-auth-saga block|unblock <card> <merchant>   decline the merchant's new auths, ending its subscriptions (MySQL)
//	card-auth-saga audit                          run the ledger audit now; exits non-zero on findings
//	card-auth-saga authorize <auth-id> <card> <merchant> <cents>   play the network: decide in 2s, or reverse
//	card-auth-saga subscribe <id> <card> <merchant> <cents>   charge the card every 30 days, from now
//	card-auth-saga unsubscribe <id>               stop a subscription's future charges
//	card-auth-saga statements <card>              list the card's closed statements and what each has been paid (MySQL)
//	card-auth-saga subscriptions <card>           list the card's live subscriptions and blocked merchants (MySQL)
//	card-auth-saga clear <file-id> <records.csv>  post the network's presentments: id,auth-id,card,merchant,cents
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	ossignal "os/signal" // "signal" is a test helper type in this package
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func main() {
	ctx, stop := ossignal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Getenv); err != nil {
		log.Fatalln(err)
	}
}

func run(ctx context.Context, args []string, env func(string) string) error {
	dsn := env("CAS_MYSQL_DSN")
	temporalOptions := client.Options{HostPort: env("TEMPORAL_ADDRESS")} // empty: localhost:7233
	if len(args) == 1 && args[0] == "audit" {
		return audit(ctx, temporalOptions)
	}
	if len(args) > 0 && (args[0] == "subscribe" || args[0] == "unsubscribe") {
		return subscriptionCmd(ctx, args, temporalOptions)
	}
	if len(args) > 0 && args[0] == "authorize" {
		return authorizeCmd(ctx, args, temporalOptions)
	}
	if len(args) > 0 && args[0] == "clear" {
		return clearCmd(ctx, args, temporalOptions)
	}
	var cmd adminCmd
	if len(args) > 0 {
		var err error
		if cmd, err = admin(args); err != nil {
			return err
		}
		if dsn == "" {
			return errors.New("set CAS_MYSQL_DSN: card config lives in MySQL")
		}
	}

	var ping func(context.Context) error // the ledger's database, for /healthz
	acts := &Activities{
		Ledger: NewMemLedger(),
		// The in-memory worker is a demo, so its config is too.
		Config: StaticConfig{Limits: map[string]int64{"card-1": 100_000}, Rates: map[string]int64{"shell": 3, "booking": 5}},
	}
	if dsn != "" {
		l, err := OpenMySQL(ctx, dsn)
		if err != nil {
			return fmt.Errorf("open ledger: %w", err)
		}
		defer func() { _ = l.Close() }()
		if cmd != nil {
			if err := cmd(ctx, l, temporalOptions); err != nil {
				return err
			}
			if !slices.Contains([]string{"subscriptions", "statements", "numbers"}, args[0]) { // a listing is its own answer
				fmt.Println("ok:", strings.Join(args, " ")) // a silent success reads as nothing happened
			}
			return nil
		}
		acts = &Activities{Ledger: l, Config: l}
		ping = l.Ping
	}

	temporalOptions.MetricsHandler = expvarMetrics{m: temporalMetrics}
	c, err := client.Dial(temporalOptions)
	if err != nil {
		return fmt.Errorf("dial temporal: %w", err)
	}
	defer c.Close()
	// Listen before starting work: a worker that can't serve /healthz looks
	// down to the prober, so a taken port should stop it here, loudly.
	ln, err := net.Listen("tcp", cmp.Or(env("CAS_HTTP_ADDR"), ":8080"))
	if err != nil {
		return fmt.Errorf("ops endpoint: %w", err)
	}
	// CAS_DEBUG_ADDR gives the metrics a port of their own, so a deployment can
	// publish /healthz without publishing its internals (deploy/fly/worker.toml).
	debugAddr := env("CAS_DEBUG_ADDR")
	ops := &http.Server{Handler: opsHandler(time.Now(), workerHealth(c, ping), debugAddr == ""), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = ops.Serve(ln) }()  // returns ErrServerClosed on Close
	defer func() { _ = ops.Close() }() // nothing on a health and metrics port needs draining
	if debugAddr != "" {
		dln, err := net.Listen("tcp", debugAddr)
		if err != nil {
			return fmt.Errorf("debug endpoint: %w", err)
		}
		debug := &http.Server{Handler: debugHandler(), ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = debug.Serve(dln) }()
		defer func() { _ = debug.Close() }()
	}
	// The SDK's 2 workflow-task pollers each wait a network round trip per task.
	// Over Fly's private network that capped the worker near 14 tasks/s, about 2
	// auths/s, with decisions queued for seconds (docs/writeup.md, "On Fly").
	// ponytail: fixed counts; NewPollerBehaviorAutoscaling if one worker size stops fitting all loads.
	w := worker.New(c, TaskQueue, worker.Options{MaxConcurrentWorkflowTaskPollers: 16, MaxConcurrentActivityTaskPollers: 8})
	w.RegisterWorkflow(AuthorizeWorkflow)
	w.RegisterWorkflow(StatementWorkflow)
	w.RegisterWorkflow(AuditWorkflow)
	w.RegisterWorkflow(SubscriptionWorkflow)
	w.RegisterWorkflow(ClearingWorkflow)
	acts.Temporal = c
	w.RegisterActivity(acts)
	if err := ensureCardIDAttribute(ctx, c, temporalOptions.Namespace); err != nil {
		return fmt.Errorf("search attribute: %w", err)
	}
	if err := ensureAuditSchedule(ctx, c); err != nil {
		return fmt.Errorf("audit schedule: %w", err)
	}
	stopped := make(chan any)
	go func() { <-ctx.Done(); close(stopped) }()
	return w.Run(stopped) // until ctx is cancelled: SIGINT or SIGTERM in main
}

var errUsage = errors.New("usage: card-auth-saga [set-limit <card> <cents> | set-apr <card> <basis-points> | set-autopay <card> off|min|full | set-rate <merchant> <points-per-dollar> | freeze|unfreeze|close <card> | replace <card> <new-number> | add-user <card> <user-number> | remove-user <user-number> | set-user-limit <user-number> <cents>|none | numbers <card> | block|unblock <card> <merchant> | authorize <auth-id> <card> <merchant> <cents> | subscribe <id> <card> <merchant> <cents> | unsubscribe <id> | subscriptions <card> | statements <card> | clear <file-id> <records.csv> | audit]")

// adminCmd applies a parsed admin command. Temporal options reach set-limit,
// which also starts the card's statements.
type adminCmd func(context.Context, *MySQLLedger, client.Options) error

// admin parses an admin command. Bad values such as a negative limit are left
// to the tables' CHECK constraints. A card may be named by any of its numbers:
// the command acts on its account (SPEC M18).
func admin(args []string) (adminCmd, error) {
	if args[0] == "subscriptions" && len(args) == 2 && args[1] != "" {
		return onAccount(args[1], listSubscriptions), nil
	}
	if args[0] == "numbers" && len(args) == 2 && args[1] != "" {
		return onAccount(args[1], func(ctx context.Context, l *MySQLLedger, _ client.Options, account string) error {
			return printNumbers(ctx, l, account)
		}), nil
	}
	if args[0] == "remove-user" && len(args) == 2 && args[1] != "" {
		return func(ctx context.Context, l *MySQLLedger, _ client.Options) error { return l.RemoveUser(ctx, args[1]) }, nil
	}
	if args[0] == "set-user-limit" && len(args) == 3 && args[1] != "" {
		var limit *int64 // none lifts it
		if args[2] != "none" {
			n, err := strconv.ParseInt(args[2], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("set-user-limit: %q is not a whole number or none", args[2])
			}
			limit = &n
		}
		return func(ctx context.Context, l *MySQLLedger, _ client.Options) error {
			return l.SetUserLimit(ctx, args[1], limit)
		}, nil
	}
	if args[0] == "statements" && len(args) == 2 && args[1] != "" {
		return onAccount(args[1], func(ctx context.Context, l *MySQLLedger, _ client.Options, account string) error {
			return printStatements(ctx, l, account)
		}), nil
	}
	statuses := map[string]string{"freeze": CardFrozen, "unfreeze": CardActive, "close": CardClosed}
	if status, ok := statuses[args[0]]; ok && len(args) == 2 && args[1] != "" {
		id := args[1]
		return onAccount(id, func(ctx context.Context, l *MySQLLedger, _ client.Options, account string) error {
			return l.SetCardStatus(ctx, account, status)
		}), nil
	}
	if len(args) != 3 || args[1] == "" || args[2] == "" || !slices.Contains([]string{"set-limit", "set-apr", "set-autopay", "set-rate", "replace", "add-user", "block", "unblock"}, args[0]) {
		return nil, errUsage
	}
	id := args[1]
	cardIDs := args[1:2]
	switch args[0] {
	case "set-rate": // merchants aren't card IDs
		cardIDs = nil
	case "replace", "add-user":
		cardIDs = args[1:]
	}
	for _, c := range cardIDs {
		if err := checkCardID(args[0], c); err != nil {
			return nil, err
		}
	}
	switch args[0] {
	case "replace":
		return func(ctx context.Context, l *MySQLLedger, _ client.Options) error {
			return l.ReplaceCard(ctx, id, args[2])
		}, nil
	case "add-user":
		return func(ctx context.Context, l *MySQLLedger, _ client.Options) error {
			return l.AddUser(ctx, id, args[2])
		}, nil
	case "block", "unblock": // the merchant isn't a card ID
		return onAccount(id, func(ctx context.Context, l *MySQLLedger, _ client.Options, account string) error {
			return l.SetMerchantBlocked(ctx, account, args[2], args[0] == "block")
		}), nil
	case "set-autopay": // anything but off, min or full fails the column's CHECK
		return onAccount(id, func(ctx context.Context, l *MySQLLedger, _ client.Options, account string) error {
			return l.SetAutopay(ctx, account, args[2])
		}), nil
	}
	n, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("%s: %q is not a whole number", args[0], args[2])
	}
	switch args[0] {
	case "set-limit":
		return onAccount(id, func(ctx context.Context, l *MySQLLedger, opts client.Options, account string) error {
			if err := l.SetCreditLimit(ctx, account, n); err != nil {
				return err
			}
			return startStatement(ctx, opts, account)
		}), nil
	case "set-apr":
		return onAccount(id, func(ctx context.Context, l *MySQLLedger, _ client.Options, account string) error {
			return l.SetAPR(ctx, account, n)
		}), nil
	case "set-rate":
		return func(ctx context.Context, l *MySQLLedger, _ client.Options) error { return l.SetRewardRate(ctx, id, n) }, nil
	}
	return nil, errUsage
}

// checkCardID refuses what a card ID can't hold: account IDs are
// card:<id>:<kind>, and the audit quotes card IDs in visibility queries.
func checkCardID(cmd, id string) error {
	if strings.ContainsAny(id, `:'"\`) {
		return fmt.Errorf("%s: card ID %q can't contain : ' \" or \\", cmd, id)
	}
	return nil
}

// onAccount runs f on the account a card number belongs to. A new ID is its
// own account, so set-limit can create it.
func onAccount(number string, f func(context.Context, *MySQLLedger, client.Options, string) error) adminCmd {
	return func(ctx context.Context, l *MySQLLedger, opts client.Options) error {
		resolved, err := l.CardAccount(ctx, number)
		account := resolved.Account
		if err != nil {
			return err
		}
		return f(ctx, l, opts, account)
	}
}

// startStatement starts the card's statement cycle, or leaves the running one
// alone: one StatementWorkflow per card, for the card's life. It is idempotent,
// so a set-limit that saved the card but failed here is fixed by running it again.
func startStatement(ctx context.Context, opts client.Options, card string) error {
	c, err := client.Dial(opts)
	if err == nil {
		defer c.Close()
		_, err = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID:                       StatementWorkflowID(card),
			TaskQueue:                TaskQueue,
			WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		}, StatementWorkflow, StatementTerms{CardID: card}, Statement{})
	}
	if err != nil {
		return fmt.Errorf("card saved; its statements did not start (run set-limit again): %w", err)
	}
	return nil
}

// audit runs the ledger audit now and prints what it finds. It needs a running
// worker; the error on findings makes the command exit non-zero.
func audit(ctx context.Context, opts client.Options) error {
	c, err := client.Dial(opts)
	if err != nil {
		return fmt.Errorf("dial temporal: %w", err)
	}
	defer c.Close()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: AuditScheduleID + "-manual", TaskQueue: TaskQueue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING, // one at a time
	}, AuditWorkflow, AuditOptions{})
	if err != nil {
		return err
	}
	var report AuditReport
	if err := run.Get(ctx, &report); err != nil {
		return fmt.Errorf("audit: %w", err)
	}
	if len(report.Findings) == 0 {
		fmt.Println("audit: clean")
		return nil
	}
	lines := make([]string, len(report.Findings))
	for i, f := range report.Findings {
		lines[i] = fmt.Sprintf("  %s %s: %s", f.Check, f.Subject, f.Detail)
	}
	return fmt.Errorf("audit: %d findings\n%s", len(report.Findings), strings.Join(lines, "\n"))
}

// authorizeCmd sends one auth as a network would, with its deadline: the
// decision, or Timeout and a reversal if none comes in DecisionDeadline.
func authorizeCmd(ctx context.Context, args []string, opts client.Options) error {
	if len(args) != 5 || slices.Contains(args[1:], "") {
		return errUsage
	}
	req := AuthRequest{CardID: args[2], Merchant: args[3]}
	var err error
	if req.Amount, err = strconv.ParseInt(args[4], 10, 64); err != nil || req.Amount <= 0 {
		return fmt.Errorf("authorize: %q is not a positive number of cents", args[4])
	}
	c, err := client.Dial(opts)
	if err != nil {
		return fmt.Errorf("dial temporal: %w", err)
	}
	defer c.Close()
	dec, err := authorizeWithin(ctx, c, args[1], req, DecisionDeadline)
	switch {
	case err != nil:
		return fmt.Errorf("authorize %s: %w", args[1], err)
	case dec.Approved:
		fmt.Println("approved:", args[1])
	default:
		fmt.Printf("declined: %s (%s)\n", args[1], dec.Reason)
	}
	return nil
}

// clearCmd posts a clearing file and prints its report. A file ID runs once:
// running it again prints the first report.
func clearCmd(ctx context.Context, args []string, opts client.Options) error {
	if len(args) != 3 || slices.Contains(args[1:], "") {
		return errUsage
	}
	f, err := os.Open(args[2])
	if err != nil {
		return err
	}
	records, err := parseClearingFile(f)
	_ = f.Close()
	if err != nil {
		return fmt.Errorf("clear %s: %w", args[2], err)
	}
	c, err := client.Dial(opts)
	if err != nil {
		return fmt.Errorf("dial temporal: %w", err)
	}
	defer c.Close()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: ClearingWorkflowID(args[1]), TaskQueue: TaskQueue,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE}, ClearingWorkflow, ClearingFile{ID: args[1], Records: records})
	var rep ClearingReport
	if err == nil {
		err = run.Get(ctx, &rep)
	}
	if err != nil {
		return fmt.Errorf("clear %s: %w", args[1], err)
	}
	fmt.Printf("clearing %s: %d records, %s posted\n", rep.File, rep.Records, dollars(rep.Posted))
	var counts []string
	for _, o := range clearOutcomes {
		counts = append(counts, fmt.Sprintf("%s %d", o, rep.Counts[o]))
	}
	fmt.Println(" ", strings.Join(counts, ", "))
	for _, e := range rep.Exceptions {
		fmt.Printf("  %s\t%s\tcaptured %s, forced %s\n", e.Record, e.Outcome, dollars(e.Captured), dollars(e.Forced))
	}
	return nil
}

func dollars(cents int64) string {
	sign := ""
	if cents < 0 { // a credit
		sign, cents = "-", -cents
	}
	return fmt.Sprintf("%s$%d.%02d", sign, cents/100, cents%100)
}

// printStatements lists the card's closed statements, oldest first, with what
// each has been paid so far.
func printStatements(ctx context.Context, l Ledger, card string) error {
	rs, err := l.Statements(ctx, card)
	if err != nil {
		return err
	}
	if len(rs) == 0 {
		fmt.Println("no statements")
	}
	day := func(t time.Time) string { return t.UTC().Format(time.DateOnly) }
	for _, r := range rs {
		fmt.Printf("s%d\tclosed %s\tdue %s\tbalance %s\tminimum %s\tfees %s\tinterest %s\tpaid %s\n", r.N, day(r.ClosedAt), day(r.DueAt),
			dollars(r.Balance), dollars(r.MinDue), dollars(r.Fees), dollars(r.Interest), dollars(r.Paid))
	}
	return nil
}

// printNumbers lists the account's numbers and what became of each, and each
// user's limit and spend this month on their latest number (SPEC M28).
func printNumbers(ctx context.Context, l *MySQLLedger, account string) error {
	rows, err := l.Numbers(ctx, account)
	if err != nil {
		return err
	}
	month := time.Now().UTC().Format("2006-01")
	for _, r := range rows {
		spend := ""
		if r.User && r.ReplacedBy == "" {
			spent, err := l.Balance(ctx, userSpendAccount(account, r.UserID, month))
			if err != nil {
				return err
			}
			limit := "no limit"
			if r.Limit.Valid {
				limit = "limit " + dollars(r.Limit.Int64)
			}
			spend = fmt.Sprintf("\t%s\tspent %s in %s", limit, dollars(spent), month)
		}
		role, state := "primary", "live"
		if r.User {
			role = "user"
		}
		switch {
		case r.Removed:
			state = "removed"
		case r.ReplacedBy != "":
			state = "replaced by " + r.ReplacedBy
		}
		fmt.Printf("%s\t%s\t%s%s\n", r.Number, role, state, spend)
	}
	return nil
}

// subscriptionCmd starts a subscription, which charges at once and then every
// cycle, or cancels one. A subscription ID is used once, ever.
func subscriptionCmd(ctx context.Context, args []string, opts client.Options) error {
	n := map[string]int{"subscribe": 5, "unsubscribe": 2}[args[0]]
	if len(args) != n || slices.Contains(args[1:], "") {
		return errUsage
	}
	subscribe := n == 5
	var terms SubscriptionTerms
	if subscribe {
		terms = SubscriptionTerms{ID: args[1], CardID: args[2], Merchant: args[3]}
		var err error
		if terms.Amount, err = strconv.ParseInt(args[4], 10, 64); err != nil || terms.Amount <= 0 {
			return fmt.Errorf("subscribe: %q is not a positive number of cents", args[4])
		}
		if err := checkCardID(args[0], terms.CardID); err != nil {
			return err
		}
	}
	c, err := client.Dial(opts)
	if err != nil {
		return fmt.Errorf("dial temporal: %w", err)
	}
	defer c.Close()
	id := SubscriptionWorkflowID(args[1])
	if subscribe {
		// Without ErrorWhenAlreadyStarted the client hands back the existing run, and a reused ID looks like success.
		_, err = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: TaskQueue,
			WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, WorkflowExecutionErrorWhenAlreadyStarted: true},
			SubscriptionWorkflow, terms, Subscription{})
	} else {
		var h client.WorkflowUpdateHandle
		h, err = c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{WorkflowID: id, UpdateName: CancelUpdate, WaitForStage: client.WorkflowUpdateStageCompleted})
		if err == nil {
			err = h.Get(ctx, nil)
		}
	}
	if err != nil {
		return fmt.Errorf("%s %s: %w", args[0], args[1], err)
	}
	fmt.Println("ok:", strings.Join(args, " "))
	return nil
}

// listSubscriptions prints an account's running subscriptions, whichever of
// its numbers each was signed up on, and the merchants it has blocked.
// ponytail: one page of visibility results (1,000); page on when a card has more.
func listSubscriptions(ctx context.Context, l *MySQLLedger, opts client.Options, account string) error {
	c, err := client.Dial(opts)
	if err != nil {
		return fmt.Errorf("dial temporal: %w", err)
	}
	defer c.Close()
	res, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Query: fmt.Sprintf(
		"WorkflowType = 'SubscriptionWorkflow' AND ExecutionStatus = 'Running' AND %s = '%s'", CardIDAttribute.GetName(), account)})
	if err != nil {
		return err
	}
	var lines []string
	for _, w := range res.GetExecutions() {
		var v SubscriptionView
		q, err := c.QueryWorkflow(ctx, w.GetExecution().GetWorkflowId(), "", SubscriptionQuery)
		if err == nil {
			err = q.Get(&v)
		}
		if err != nil {
			return fmt.Errorf("query %s: %w", w.GetExecution().GetWorkflowId(), err)
		}
		lines = append(lines, fmt.Sprintf("%s\t%s\t%s\t%s", v.Terms.ID, v.Terms.Merchant, dollars(v.Terms.Amount), v.Status))
	}
	slices.Sort(lines)
	if len(lines) == 0 {
		lines = []string{"no subscriptions"}
	}
	fmt.Println(strings.Join(lines, "\n"))
	if blocked, err := l.BlockedMerchants(ctx, account); err != nil {
		return err
	} else if len(blocked) > 0 {
		fmt.Println("blocked:", strings.Join(blocked, ", "))
	}
	return nil
}

// ensureCardIDAttribute registers the CardID search attribute, which every
// new auth sets on itself: without it, their first workflow task would fail.
func ensureCardIDAttribute(ctx context.Context, c client.Client, namespace string) error {
	_, err := c.OperatorService().AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{
		Namespace:        cmp.Or(namespace, client.DefaultNamespace),
		SearchAttributes: map[string]enumspb.IndexedValueType{CardIDAttribute.GetName(): enumspb.INDEXED_VALUE_TYPE_KEYWORD},
	})
	var exists *serviceerror.AlreadyExists
	if errors.As(err, &exists) {
		return nil
	}
	return err
}

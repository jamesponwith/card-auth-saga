package main

// Clearing (SPEC M23, ADR 0012): the network's daily file of presentments,
// each posted exactly once, against its auth's hold or forced.

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// Clearing outcomes, one per presentment.
const (
	ClearMatched   = "matched"   // captured the auth's hold
	ClearOver      = "over"      // captured the whole hold; the rest forced
	ClearLate      = "late"      // the auth wasn't holding; forced
	ClearUnmatched = "unmatched" // no auth, or one on another card; forced
	ClearDuplicate = "duplicate" // already posted; nothing posts
	ClearReturned  = "returned"  // unknown card or no positive amount; nothing posts
)

// clearOutcomes is the order a report lists them in.
var clearOutcomes = []string{ClearMatched, ClearOver, ClearLate, ClearUnmatched, ClearDuplicate, ClearReturned}

// Presentment is one clearing record: the network has paid the merchant Amount.
type Presentment struct {
	ID       string // the network's record ID, unique across files
	AuthID   string // the auth it settles; empty when there was none
	CardID   string // the number on the card
	Merchant string
	Amount   int64 // cents
}

// ClearingFile is one file of presentments.
type ClearingFile struct {
	ID      string
	Records []Presentment // ponytail: one workflow input, 2MB (~15k records); chunk with ContinueAsNew past that
}

// Cleared is what a presentment came to: planned, then applied.
type Cleared struct {
	Record   string
	Outcome  string
	Captured int64 // cents captured from the auth's hold
	Forced   int64 // cents forced
}

// ClearingReport is a file's result: every outcome counted, every record that
// didn't simply match listed.
type ClearingReport struct {
	File       string
	Records    int
	Posted     int64 // cents
	Counts     map[string]int
	Exceptions []Cleared
}

func ClearingWorkflowID(file string) string { return "clearing-file:" + file }

// ForcedAuthID is the auth a presentment forces. It's also the update ID of its
// capture on a matched auth, so both are unique to the record.
func ForcedAuthID(record string) string { return "clearing:" + record }

// ClearingWorkflow posts a file's presentments one at a time, in order, so a
// record resent within the file finds the first one posted.
// ponytail: sequential, ~9 history events a record; run records concurrently,
// one auth at a time, when files take too long.
func ClearingWorkflow(ctx workflow.Context, file ClearingFile) (ClearingReport, error) {
	var a *Activities
	// The network has already paid: there's nothing to compensate, so each step retries until it answers.
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute, RetryPolicy: &temporal.RetryPolicy{}})
	rep := ClearingReport{File: file.ID, Records: len(file.Records), Counts: map[string]int{}}
	for _, r := range file.Records {
		var c Cleared
		if err := workflow.ExecuteActivity(ctx, a.PlanClearing, r).Get(ctx, &c); err != nil {
			return rep, err
		}
		// The plan is in history now, so a retried apply never plans again
		// after its own capture changed the auth.
		if c.Outcome != ClearDuplicate && c.Outcome != ClearReturned {
			if err := workflow.ExecuteActivity(ctx, a.ApplyClearing, r, c).Get(ctx, &c); err != nil {
				return rep, err
			}
		}
		rep.Counts[c.Outcome]++
		rep.Posted += c.Captured + c.Forced
		if c.Outcome != ClearMatched {
			rep.Exceptions = append(rep.Exceptions, c)
		}
	}
	return rep, nil
}

// PlanClearing decides what a presentment comes to, from its auth's state.
// Captured is the planned capture; the rest of the amount will be forced.
func (a *Activities) PlanClearing(ctx context.Context, r Presentment) (Cleared, error) {
	plan := Cleared{Record: r.ID}
	if r.Amount <= 0 {
		plan.Outcome = ClearReturned
		return plan, nil
	}
	if a.Temporal == nil {
		return plan, temporal.NewNonRetryableApplicationError("clearing needs a Temporal client", "NoClient", nil)
	}
	var missing *serviceerror.NotFound
	switch _, err := a.Temporal.DescribeWorkflowExecution(ctx, ForcedAuthID(r.ID), ""); {
	case err == nil:
		plan.Outcome = ClearDuplicate
		return plan, nil
	case !errors.As(err, &missing):
		return plan, err
	}
	plan.Outcome = ClearUnmatched
	if r.AuthID == "" {
		return plan, nil
	}
	var v AuthView
	q, err := a.Temporal.QueryWorkflow(ctx, r.AuthID, "", AuthQuery)
	if err == nil {
		err = q.Get(&v)
	}
	var notAuth *serviceerror.QueryFailed // an ID that names some other workflow
	switch {
	case errors.As(err, &missing) || errors.As(err, &notAuth):
		return plan, nil
	case err != nil:
		return plan, err
	}
	number, err := a.Config.CardAccount(ctx, r.CardID)
	account := number.Account
	switch {
	case err != nil:
		return plan, err
	case slices.Contains(v.Cleared, r.ID):
		plan.Outcome = ClearDuplicate
	case account != v.CardID:
		// unmatched: the auth ID names another card's auth
	case v.Phase != phaseHolding:
		plan.Outcome = ClearLate
	case r.Amount <= v.Held:
		plan.Outcome, plan.Captured = ClearMatched, r.Amount
	default:
		plan.Outcome, plan.Captured = ClearOver, v.Held
	}
	return plan, nil
}

// ApplyClearing posts a plan: the capture, then whatever is left, forced. Each
// step is idempotent, so a retry posts nothing twice. PlanClearing has already
// checked for a client.
func (a *Activities) ApplyClearing(ctx context.Context, r Presentment, plan Cleared) (Cleared, error) {
	out := plan
	if plan.Captured > 0 {
		h, err := a.Temporal.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
			WorkflowID: r.AuthID, UpdateID: ForcedAuthID(r.ID), UpdateName: CaptureSignal,
			Args: []any{Capture{Amount: plan.Captured, Record: r.ID}}, WaitForStage: client.WorkflowUpdateStageCompleted,
		})
		if err == nil {
			err = h.Get(ctx, nil)
		}
		var rejected *temporal.ApplicationError // the hold went since the plan, or the capture failed and released it
		var finished *serviceerror.NotFound
		switch {
		case errors.As(err, &rejected) || errors.As(err, &finished):
			out.Outcome, out.Captured = ClearLate, 0
		case err != nil:
			return out, err
		}
	}
	rest := r.Amount - out.Captured
	if rest == 0 {
		return out, nil
	}
	dec, err := chargeOnce(ctx, a.Temporal, ForcedAuthID(r.ID), AuthRequest{CardID: r.CardID, Merchant: r.Merchant, Amount: rest, Forced: true})
	if err != nil {
		return out, err
	}
	if !dec.Approved { // only an unknown card refuses a forced post
		out.Outcome = ClearReturned
		return out, nil
	}
	out.Forced = rest
	return out, a.resumeBilling(ctx, r.CardID)
}

// resumeBilling restarts a closed card's statements if they ended before a
// forced post landed, so the new balance is billed. Numbering carries on
// from the last statement: ledger keys and paid memos are per statement
// number, and restarting at 1 would collide with them. Statements that never
// started (the in-memory demo) or were terminated stay as they are.
// ponytail: a post landing in the last workflow task of the statement's final
// close sees it running and restarts nothing; the audit's unbilled check names
// the card (SPEC M15).
func (a *Activities) resumeBilling(ctx context.Context, number string) error {
	resolved, err := a.Config.CardAccount(ctx, number)
	account := resolved.Account
	if err != nil {
		return err
	}
	id := StatementWorkflowID(account)
	d, err := a.Temporal.DescribeWorkflowExecution(ctx, id, "")
	var missing *serviceerror.NotFound
	switch {
	case errors.As(err, &missing):
		return nil
	case err != nil:
		return err
	case d.GetWorkflowExecutionInfo().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		return nil
	}
	var last Statement // the ended run's input: it closed statement N+1 with nothing owed
	q, err := a.Temporal.QueryWorkflow(ctx, id, "", StatementQuery)
	if err == nil {
		err = q.Get(&last)
	}
	if err != nil {
		return err
	}
	_, err = a.Temporal.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: TaskQueue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING}, // a concurrent restart attaches
		StatementWorkflow, StatementTerms{CardID: account}, Statement{N: last.N + 1})
	return err
}

// parseClearingFile reads presentments, one per CSV line:
// id,auth-id,card,merchant,cents. Amounts that aren't positive are left for
// the workflow to return, so the report accounts for every line.
func parseClearingFile(in io.Reader) ([]Presentment, error) {
	cr := csv.NewReader(in)
	cr.FieldsPerRecord = 5
	var out []Presentment
	for line := 1; ; line++ {
		f, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err // csv names the line
		}
		amount, err := strconv.ParseInt(f[4], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("line %d: %q is not a whole number of cents", line, f[4])
		}
		if f[0] == "" {
			return nil, fmt.Errorf("line %d: no record ID", line)
		}
		out = append(out, Presentment{f[0], f[1], f[2], f[3], amount})
	}
	if len(out) == 0 {
		return nil, errors.New("no records")
	}
	return out, nil
}

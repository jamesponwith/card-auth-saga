package main

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
)

// A forced post is money the network already moved: it posts past every
// check an auth makes, except that the card must exist (SPEC M23).
func TestForcedPresentment(t *testing.T) {
	tests := []struct {
		name   string
		number string
		amount int64
		cfg    func(*StaticConfig)
		want   AuthResult
	}{
		{"over the limit", "card-1", 150_000, func(*StaticConfig) {}, AuthResult{Status: StatusCaptured, Captured: 150_000, Points: 1_500}},
		{"frozen card", "card-1", 40_000, func(c *StaticConfig) { c.Statuses = map[string]string{"card-1": CardFrozen} },
			AuthResult{Status: StatusCaptured, Captured: 40_000, Points: 400}},
		{"closed card", "card-1", 40_000, func(c *StaticConfig) { c.Statuses = map[string]string{"card-1": CardClosed} },
			AuthResult{Status: StatusCaptured, Captured: 40_000, Points: 400}},
		{"blocked merchant", "card-1", 40_000, func(c *StaticConfig) { c.Blocked = map[[2]string]bool{{"card-1", "shop"}: true} },
			AuthResult{Status: StatusCaptured, Captured: 40_000, Points: 400}},
		{"replaced number posts to its account", "card-1", 40_000,
			func(c *StaticConfig) {
				c.Numbers, c.Next = map[string]string{"card-9": "card-1"}, map[string]string{"card-1": "card-9"}
			},
			AuthResult{Status: StatusCaptured, Captured: 40_000, Points: 400}},
		{"removed user's number posts to its account", "u1", 40_000,
			func(c *StaticConfig) {
				c.Numbers, c.Removed = map[string]string{"u1": "card-1"}, map[string]bool{"u1": true}
			},
			AuthResult{Status: StatusCaptured, Captured: 40_000, Points: 400}},
		{"unknown card is returned", "card-x", 40_000, func(*StaticConfig) {}, AuthResult{Status: StatusDeclined, Reason: DeclineUnknownCard}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var s testsuite.WorkflowTestSuite
			env := s.NewTestWorkflowEnvironment()
			cfg := card1()
			tt.cfg(&cfg)
			l := NewMemLedger()
			for i := range VelocityMax { // a card at its velocity cap: a presentment isn't an attempt
				if _, err := l.RecordAttempt(context.Background(), "card-1", string(rune('a'+i)), time.Now(), VelocityWindow); err != nil {
					t.Fatal(err)
				}
			}
			env.RegisterActivity(&Activities{Ledger: l, Config: cfg})
			steps := []step{upd(capture(hr, tt.amount), "ok")}
			if tt.want.Status == StatusDeclined {
				steps = nil
			}
			got := sendSteps(env, steps)

			env.ExecuteWorkflow(AuthorizeWorkflow, AuthRequest{CardID: tt.number, Amount: tt.amount, Merchant: "shop", Forced: true})

			checkSteps(t, steps, got)
			var res AuthResult
			if err := env.GetWorkflowResult(&res); err != nil {
				t.Fatal(err)
			}
			if res != tt.want {
				t.Errorf("result = %+v, want %+v", res, tt.want)
			}
			if p := balance(t, l, postedAccount("card-1")); p != tt.want.Captured {
				t.Errorf("card-1 posted = %d, want %d", p, tt.want.Captured)
			}
			if n, err := l.RecordAttempt(context.Background(), "card-1", "probe", time.Now(), VelocityWindow); err != nil || n != VelocityMax+1 {
				t.Errorf("attempts = %d (%v), want the seeded %d and the probe", n, err, VelocityMax)
			}
		})
	}
}

// A presentment's record ID captures once, and the auth query names it, even
// after the auth has finished: that's how a resent record is found (SPEC M23).
func TestCaptureRecordOnce(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.RegisterActivity(&Activities{Ledger: NewMemLedger(), Config: card1()})
	steps := []step{
		upd(signal{hr, CaptureSignal, Capture{Amount: 10_000, Partial: true, Record: "r1"}}, "ok"),
		upd(signal{2 * hr, CaptureSignal, Capture{Amount: 10_000, Partial: true, Record: "r1"}}, "rejected"),
		upd(signal{3 * hr, CaptureSignal, Capture{Amount: 5_000, Partial: true}}, "ok"), // no record: online completions as before
	}
	got := sendSteps(env, steps)
	var mid AuthView
	env.RegisterDelayedCallback(func() {
		v, err := env.QueryWorkflow(AuthQuery)
		if err == nil {
			err = v.Get(&mid)
		}
		if err != nil {
			t.Error(err)
		}
	}, 4*hr)

	env.ExecuteWorkflow(AuthorizeWorkflow, auth("card-1", 40_000))

	checkSteps(t, steps, got)
	if mid.Phase != phaseHolding || mid.Held != 25_000 || mid.CardID != "card-1" || !slices.Equal(mid.Cleared, []string{"r1"}) {
		t.Errorf("auth query while holding = %+v, want holding 25000 on card-1, cleared [r1]", mid)
	}
	var after AuthView
	if v, err := env.QueryWorkflow(AuthQuery); err != nil || v.Get(&after) != nil {
		t.Fatalf("auth query after the auth finished: %v", err)
	}
	if after.Phase != StatusCaptured || !slices.Equal(after.Cleared, []string{"r1"}) {
		t.Errorf("auth query after expiry = %+v, want captured, cleared [r1]", after)
	}
}

func TestParseClearingFile(t *testing.T) {
	tests := []struct {
		name    string
		csv     string
		want    []Presentment
		wantErr string
	}{
		{"records", "p1,a1,card-1,shop,4000\np2,,card-1,cafe,250\n",
			[]Presentment{{"p1", "a1", "card-1", "shop", 4000}, {"p2", "", "card-1", "cafe", 250}}, ""},
		{"a zero amount is left for the workflow to return", "p1,,card-1,shop,0\n", []Presentment{{"p1", "", "card-1", "shop", 0}}, ""},
		{"not a number", "p1,a1,card-1,shop,4.00\n", nil, "line 1"},
		{"missing column", "p1,a1,card-1,4000\n", nil, "line 1"},
		{"no record ID", ",a1,card-1,shop,4000\n", nil, "line 1"},
		{"empty", "", nil, "no records"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseClearingFile(strings.NewReader(tt.csv))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want one naming %q", err, tt.wantErr)
				}
				return
			}
			if err != nil || !slices.Equal(got, tt.want) {
				t.Errorf("= %v, %v; want %v", got, err, tt.want)
			}
		})
	}
}

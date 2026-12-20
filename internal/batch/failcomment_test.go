package batch_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/Mic92/gitea-mq/internal/forge"
)

// ejectComment fails a one-PR batch on quality-gate with the forge reporting
// checks, and returns the comment on #10.
func ejectComment(t *testing.T, checks []forge.FailedCheck) string {
	t.Helper()
	e, f, _, ctx := setup(t, 10)
	e.EjectHint = "Reproduce: `mise ci:status {pr}`"
	f.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) {
		return []string{"quality-gate"}, nil
	}
	f.FailedChecksFn = func(_ context.Context, _, _, sha string) ([]forge.FailedCheck, error) {
		if !strings.Contains(sha, "sha10") {
			t.Errorf("FailedChecks(%q)", sha)
		}
		return checks, nil
	}
	b, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := e.HandleFail(ctx, b, "quality-gate", "https://ci/gate"); err != nil {
		t.Fatal(err)
	}
	cs := commentsTo(f, 10)
	if len(cs) != 1 {
		t.Fatalf("comments = %q", cs)
	}
	return cs[0]
}

// Production, GAIA #2332: "Check failed: [quality-gate](...)" named only the
// gate, not the job that failed or why.
func TestEjectComment_NamesFailedJobsAndTheirFindings(t *testing.T) {
	c := ejectComment(t, []forge.FailedCheck{
		{Name: "lint-python", URL: "https://ci/1", Findings: []string{"apps/api/x.py:12: F821 undefined name 'y'"}},
		{Name: "test-python (integration)", URL: "https://ci/2", Title: "Timed out", Summary: "The job exceeded 40 minutes.\nMore detail."},
	})
	for _, want := range []string{
		"[lint-python](https://ci/1)", "`apps/api/x.py:12: F821 undefined name 'y'`",
		"[test-python (integration)](https://ci/2)", "Timed out: The job exceeded 40 minutes.",
		"Reproduce: `mise ci:status 10`",
	} {
		if !strings.Contains(c, want) {
			t.Fatalf("comment lacks %q:\n%s", want, c)
		}
	}
	if strings.Contains(c, "More detail") || strings.Contains(c, "[quality-gate]") {
		t.Fatalf("comment not short or names the gate:\n%s", c)
	}
}

func TestEjectComment_CapsFindings(t *testing.T) {
	var findings []string
	for i := range 8 {
		findings = append(findings, fmt.Sprintf("a.py:%d: boom", i))
	}
	c := ejectComment(t, []forge.FailedCheck{{Name: "lint-python", URL: "https://ci/1", Findings: findings}})
	if strings.Count(c, "a.py:") != 5 || !strings.Contains(c, "+3 more") {
		t.Fatalf("comment:\n%s", c)
	}
}

func TestEjectComment_FallsBackToTheFailedCheck(t *testing.T) {
	c := ejectComment(t, nil)
	if !strings.Contains(c, "Check failed: [quality-gate](https://ci/gate)") || !strings.Contains(c, "Reproduce: `mise ci:status 10`") {
		t.Fatalf("comment:\n%s", c)
	}
}

// A job with neither annotations nor output is still named.
func TestEjectComment_NamesAJobWithoutFindings(t *testing.T) {
	c := ejectComment(t, []forge.FailedCheck{{Name: "selfhost-e2e", URL: "https://ci/3"}})
	if !strings.Contains(c, "[selfhost-e2e](https://ci/3)") {
		t.Fatalf("comment:\n%s", c)
	}
}

// Production (GAIA, after 7db2abd): quality-gate repeats its lanes'
// findings. A finding appears once, under the job that produced it, and the
// gate comes last.
func TestEjectComment_DedupesFindingsAndListsTheGateLast(t *testing.T) {
	e2e := "apps/api/tests/e2e/test_late_answer_to_an_approval_e2e.py:30: cannot run on base — ImportError: cannot import name 'x'"
	browser := "apps/api/tests/integration/real/browser/transcript.py:105: FAILED tests.integration.real.browser.test_transcript"
	c := ejectComment(t, []forge.FailedCheck{
		{Name: "quality-gate", URL: "https://ci/gate", Findings: []string{e2e, browser}},
		{Name: "regression-proof", URL: "https://ci/rp", Findings: []string{e2e}},
		{Name: "test-python (browser)", URL: "https://ci/br", Findings: []string{browser}},
	})
	if strings.Count(c, "test_late_answer_to_an_approval_e2e.py:30") != 1 || strings.Count(c, "transcript.py:105") != 1 {
		t.Fatalf("findings repeated:\n%s", c)
	}
	gate, rp, br := strings.Index(c, "[quality-gate]"), strings.Index(c, "[regression-proof]"), strings.Index(c, "[test-python (browser)]")
	if rp < 0 || br < 0 || gate < rp || gate < br {
		t.Fatalf("gate not last:\n%s", c)
	}
	if strings.Index(c, "test_late_answer") < rp || strings.Index(c, "test_late_answer") > br {
		t.Fatalf("the e2e finding is not under regression-proof:\n%s", c)
	}
}

func TestEjectComment_GateAloneKeepsItsFindings(t *testing.T) {
	c := ejectComment(t, []forge.FailedCheck{{Name: "quality-gate", URL: "https://ci/gate", Findings: []string{"a.py:1: boom"}}})
	if !strings.Contains(c, "[quality-gate](https://ci/gate)") || !strings.Contains(c, "`a.py:1: boom`") {
		t.Fatalf("comment:\n%s", c)
	}
}

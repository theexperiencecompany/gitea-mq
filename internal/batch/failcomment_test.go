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
	f.FailedChecksFn = func(_ context.Context, _, _, sha string, max int) ([]forge.FailedCheck, error) {
		if !strings.Contains(sha, "sha10") || max != 5 {
			t.Errorf("FailedChecks(%q, %d)", sha, max)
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
	for i := range 5 {
		findings = append(findings, fmt.Sprintf("a.py:%d: boom", i))
	}
	c := ejectComment(t, []forge.FailedCheck{{Name: "lint-python", URL: "https://ci/1", Findings: findings, MoreFindings: 3}})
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

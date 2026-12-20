package batch_test

import (
	"context"
	"testing"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/queue"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// failFastSetup builds a batch of #10 and #20 whose only required check is
// quality-gate, which GAIA's CI reports only after its last job.
func failFastSetup(t *testing.T, on bool, ignore ...string) (*batch.Engine, *fakeForge, *queue.Service, context.Context, *pg.Batch) {
	t.Helper()
	e, f, svc, ctx := setup(t, 10, 20)
	e.FailFast, e.FailFastIgnore = on, ignore
	f.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) {
		return []string{"quality-gate"}, nil
	}
	b, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	return e, f, svc, ctx, b
}

// actionsRun is a completed GitHub Actions check run.
func actionsRun(conclusion string) forge.Check {
	state := pg.CheckStateFailure
	switch conclusion {
	case "success":
		state = pg.CheckStateSuccess
	case "cancelled", "startup_failure":
		state = pg.CheckStateError
	}
	return forge.Check{State: state, App: forge.GithubActionsApp, Conclusion: conclusion, TargetURL: "https://ci/run/1"}
}

func report(t *testing.T, e *batch.Engine, svc *queue.Service, ctx context.Context, name string, c forge.Check) {
	t.Helper()
	ent, err := svc.GetEntry(ctx, e.RepoID, 10)
	if err != nil || ent == nil {
		t.Fatalf("entry #10: %v", err)
	}
	if err := e.HandleCheck(ctx, ent, name, c); err != nil {
		t.Fatal(err)
	}
}

func failFasts(t *testing.T, name string) float64 {
	t.Helper()
	return scrapeCounter(t, `gitea_mq_batch_fail_fast_total{check="`+name+`",forge="gitea",owner="org",repo="app"} `)
}

// Production, GAIA batch 32: one job failed at once, but the batch waited
// ~40 more minutes for the required quality-gate while 4 PRs queued behind.
func TestFailFast_FailedActionsRunFailsTheBatch(t *testing.T) {
	for _, conclusion := range []string{"failure", "timed_out", "startup_failure"} {
		t.Run(conclusion, func(t *testing.T) {
			e, f, svc, ctx, b := failFastSetup(t, true)
			tested := b.BranchSha.String
			before := failFasts(t, "test-python (integration)")

			report(t, e, svc, ctx, "test-python (integration)", actionsRun(conclusion))

			b = mustLive(t, svc, ctx, e.RepoID)
			if b.Builds != 2 || len(b.CurrentIds) != 1 || b.BranchSha.String == tested {
				t.Fatalf("batch not bisected on the first failure: %+v", b)
			}
			if got := failFasts(t, "test-python (integration)") - before; got != 1 {
				t.Fatalf("fail-fast count = %v, want 1", got)
			}
			cancels := f.CallsTo("CancelRuns")
			if len(cancels) != 1 || cancels[0].Args[2] != "gitea-mq/batch/1" || cancels[0].Args[3] != tested {
				t.Fatalf("CancelRuns calls = %+v, want the failed build's runs", cancels)
			}
		})
	}
}

func TestFailFast_LeavesTheBatchAlone(t *testing.T) {
	sonar := forge.Check{State: pg.CheckStateFailure, App: "sonarqubecloud", Conclusion: "failure"}
	status := forge.Check{State: pg.CheckStateFailure}
	for _, tc := range []struct {
		name   string
		on     bool
		ignore []string
		check  string
		c      forge.Check
	}{
		{"failed check from another app", true, nil, "SonarCloud Code Analysis", sonar},
		{"failed commit status", true, nil, "ci / tests / integration", status},
		{"cancelled Actions run", true, nil, "test-python (integration)", actionsRun("cancelled")},
		{"successful Actions run", true, nil, "lint-python", actionsRun("success")},
		{"ignored Actions run", true, []string{"react-doctor", "selfhost-e2e"}, "selfhost-e2e", actionsRun("failure")},
		{"feature off", false, nil, "test-python (integration)", actionsRun("failure")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, f, svc, ctx, b := failFastSetup(t, tc.on, tc.ignore...)
			tested := b.BranchSha.String
			report(t, e, svc, ctx, tc.check, tc.c)
			b = mustLive(t, svc, ctx, e.RepoID)
			if b.Builds != 1 || len(b.CurrentIds) != 2 || b.BranchSha.String != tested || b.State != pg.BatchStateTesting {
				t.Fatalf("batch changed: %+v", b)
			}
			if n := len(f.CallsTo("CancelRuns")); n != 0 {
				t.Fatalf("CancelRuns called %d times", n)
			}
		})
	}
}

// The rebuilt half starts with an empty ledger, and a late failure for the
// old build's SHA (forge results are keyed by SHA) cannot fail it.
func TestFailFast_RebuildDoesNotInheritOldResults(t *testing.T) {
	e, _, svc, ctx, b := failFastSetup(t, true)
	old := b.BranchSha.String
	report(t, e, svc, ctx, "lint-python", actionsRun("success"))
	report(t, e, svc, ctx, "test-python (integration)", actionsRun("failure"))

	b = mustLive(t, svc, ctx, e.RepoID)
	ent, _ := svc.GetEntry(ctx, e.RepoID, 10)
	if ent.MergeBranchSha.String == old || ent.MergeBranchSha.String != b.BranchSha.String {
		t.Fatalf("#10 still routed to the old build: %+v", ent)
	}
	if st, _ := svc.GetCheckStatuses(ctx, ent.ID); len(st) != 0 {
		t.Fatalf("rebuilt batch inherited results %+v", st)
	}

	// A late event of the old build, as the webhook would deliver it.
	stale := *ent
	stale.MergeBranchSha.String = old
	if err := e.HandleCheck(ctx, &stale, "test-python (unit-a)", actionsRun("failure")); err != nil {
		t.Fatal(err)
	}
	if after := mustLive(t, svc, ctx, e.RepoID); after.Builds != b.Builds || after.BranchSha != b.BranchSha {
		t.Fatalf("stale failure changed the rebuilt batch: %+v", after)
	}
}

// Without the actions permission runs cannot be cancelled; the batch still
// fails fast.
func TestFailFast_CancelWithoutPermissionStillFails(t *testing.T) {
	e, f, svc, ctx, _ := failFastSetup(t, true)
	f.CancelRunsFn = func(context.Context, string, string, string, string) (int, error) {
		return 0, &forge.MissingPermissionError{Permission: "actions", Message: "Resource not accessible by integration"}
	}
	report(t, e, svc, ctx, "test-python (integration)", actionsRun("failure"))
	if b := mustLive(t, svc, ctx, e.RepoID); b.Builds != 2 {
		t.Fatalf("batch = %+v", b)
	}
}

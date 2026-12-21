package monitor_test

import (
	"context"
	"testing"

	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/monitor"
	"github.com/Mic92/gitea-mq/internal/store/pg"
	"github.com/Mic92/gitea-mq/internal/testutil"
)

const actionsAppID = 15368

func pinnedForge() *forge.MockForge {
	return &forge.MockForge{
		GetRequiredChecksFn: func(context.Context, string, string, string) ([]string, error) {
			return []string{"quality-gate"}, nil
		},
		RequiredCheckAppsFn: func(context.Context, string, string, string) (map[string]int64, error) {
			return map[string]int64{"quality-gate": actionsAppID}, nil
		},
	}
}

// Anyone with write access can post a green commit status under a required
// check's name; the rules only accept it from the app they name.
func TestProcessCheckStatus_PinnedCheckCountsOnlyFromItsApp(t *testing.T) {
	deps, _, svc, ctx, repoID := setupMonitorTest(t)
	deps.Forge = pinnedForge()
	entry := testutil.EnqueueTesting(t, svc, repoID, 42, "sha42", "mergesha")

	for _, c := range []forge.Check{
		{State: pg.CheckStateSuccess},
		{State: pg.CheckStateSuccess, App: "other", AppID: 7},
	} {
		if err := monitor.ProcessCheckStatus(ctx, deps, entry, "quality-gate", c); err != nil {
			t.Fatal(err)
		}
		if got, _ := svc.GetEntry(ctx, repoID, 42); got.State != pg.EntryStateTesting {
			t.Fatalf("entry = %s after a green check from %+v, want it still testing", got.State, c)
		}
	}
	if err := monitor.ProcessCheckStatus(ctx, deps, entry, "quality-gate",
		forge.Check{State: pg.CheckStateSuccess, App: forge.GithubActionsApp, AppID: actionsAppID}); err != nil {
		t.Fatal(err)
	}
	if got, _ := svc.GetEntry(ctx, repoID, 42); got.State != pg.EntryStateSuccess {
		t.Fatalf("entry = %s, want success", got.State)
	}
}

func TestRequirements_HeadIgnoresAPinnedCheckFromAnotherApp(t *testing.T) {
	f := pinnedForge()
	ctx := context.Background()
	reqs, err := monitor.ResolveRequirements(ctx, f, "org", "app", "main", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		app  int64
		want monitor.CheckResult
	}{{0, monitor.CheckWaiting}, {7, monitor.CheckWaiting}, {actionsAppID, monitor.CheckSuccess}} {
		f.GetCheckStatesFn = func(context.Context, string, string, string) (map[string]forge.Check, error) {
			return map[string]forge.Check{"quality-gate": {State: pg.CheckStateSuccess, AppID: tc.app}}, nil
		}
		hc, err := reqs.Head(ctx, f, "org", "app", "sha")
		if err != nil || hc.Result != tc.want {
			t.Errorf("app %d: %+v, %v, want %v", tc.app, hc, err, tc.want)
		}
	}
}

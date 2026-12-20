package poller_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/poller"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

func mqStatuses(mock *forge.MockForge, sha string) []string {
	var out []string
	for _, c := range mock.CallsTo("SetMQStatus") {
		if c.Args[2] == sha {
			out = append(out, c.Args[3].(forge.MQStatus).Description)
		}
	}
	return out
}

// Production, GAIA #2423: a labelled PR sat 30 minutes while its owner
// thought it was being tested; the queue held it without a word.
func TestHeldLabelledPRSaysWhy(t *testing.T) {
	deps, mock, svc, ctx, repoID := setupLabelTest(t)
	deps.Holds = poller.NewHoldBoard()
	deps.Batch = &batch.Engine{Forge: mock, Queue: svc, Owner: "org", Repo: "app", RepoID: repoID}
	mock.ListOpenPRsFn = func(context.Context, string, string) ([]forge.PR, error) {
		return []forge.PR{{Number: 7, State: "open", HeadSHA: "h7", BaseBranch: "main", Labels: []string{"merge-queue"}}}, nil
	}
	mock.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) {
		return []string{"quality-gate", "Validate PR Title"}, nil
	}
	checks := map[string]forge.Check{"Validate PR Title": {State: pg.CheckStateSuccess}}
	mock.GetCheckStatesFn = func(_ context.Context, _, _, sha string) (map[string]forge.Check, error) {
		if sha != "h7" {
			return map[string]forge.Check{"quality-gate": {State: pg.CheckStatePending}}, nil
		}
		return checks, nil
	}
	mock.CreateMergeBranchFn = func(context.Context, string, string, string, string, string) (string, bool, error) {
		return "m7", false, nil
	}
	poll := func() {
		t.Helper()
		if res, err := poller.PollOnce(ctx, deps); err != nil || len(res.Errors) > 0 {
			t.Fatalf("PollOnce: %v %v", err, res.Errors)
		}
	}
	key := forge.RepoRef{Forge: forge.KindGitea, Owner: "org", Name: "app"}.String()

	poll()
	poll()
	if got := mqStatuses(mock, "h7"); len(got) != 1 || got[0] != "Waiting for this PR's checks" {
		t.Fatalf("statuses = %q, want one waiting status", got)
	}
	if h, ok := deps.Holds.Get(key, 7); !ok || h.Reason != "Waiting for this PR's checks" {
		t.Fatalf("dashboard hold = %+v, %v", h, ok)
	}

	checks["quality-gate"] = forge.Check{State: pg.CheckStateFailure}
	poll()
	poll()
	want := "Not queued: this PR's checks failed (quality-gate)"
	if got := mqStatuses(mock, "h7"); len(got) != 2 || got[1] != want {
		t.Fatalf("statuses = %q, want the reason updated once", got)
	}

	checks["quality-gate"] = forge.Check{State: pg.CheckStateSuccess}
	poll()
	got := mqStatuses(mock, "h7")
	if len(got) < 3 || got[2] != "Queued (position #1)" {
		t.Fatalf("statuses = %q, want Queued to replace the hold", got)
	}
	if _, ok := deps.Holds.Get(key, 7); ok {
		t.Fatal("dashboard still shows a hold for a queued PR")
	}
}

func TestHeldStackSaysWhichMember(t *testing.T) {
	deps, mock, _, ctx, _ := setupLabelTest(t)
	deps.Holds = poller.NewHoldBoard()
	mock.ListOpenPRsFn = func(context.Context, string, string) ([]forge.PR, error) {
		return []forge.PR{
			{Number: 1, State: "open", HeadBranch: "b1", HeadSHA: "sha1", BaseBranch: "main"},
			{Number: 2, State: "open", HeadBranch: "b2", HeadSHA: "sha2", BaseBranch: "b1", Labels: []string{"merge-queue"}},
		}, nil
	}
	mock.ResolveStackFn = func(context.Context, string, string, int64) (*forge.Stack, error) {
		return &forge.Stack{BaseBranch: "main", PRs: []forge.StackPR{{Number: 1, HeadSHA: "sha1"}, {Number: 2, HeadSHA: "sha2"}}}, nil
	}
	mock.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) {
		return []string{"ci"}, nil
	}
	member := pg.CheckStatePending
	mock.GetCheckStatesFn = func(_ context.Context, _, _, sha string) (map[string]forge.Check, error) {
		if sha == "sha1" {
			return map[string]forge.Check{"ci": {State: member}}, nil
		}
		return map[string]forge.Check{"ci": {State: pg.CheckStateSuccess}}, nil
	}
	for _, step := range []struct {
		state pg.CheckState
		want  string
	}{
		{pg.CheckStatePending, "Not queued: stack member #1's checks are running"},
		{pg.CheckStateFailure, "Not queued: stack member #1's checks failed"},
	} {
		member = step.state
		for range 2 {
			if _, err := poller.PollOnce(ctx, deps); err != nil {
				t.Fatal(err)
			}
		}
		got := mqStatuses(mock, "sha2")
		if got[len(got)-1] != step.want || countOf(got, step.want) != 1 {
			t.Fatalf("statuses = %q, want %q once", got, step.want)
		}
	}
}

func countOf(xs []string, x string) int {
	n := 0
	for _, v := range xs {
		if v == x {
			n++
		}
	}
	return n
}

// Production, GAIA #2423: the stack said its member's checks were running,
// but the bottom conflicted with master and GitHub started no CI at all.
func TestHoldReasonsForConflictsAndMissingChecks(t *testing.T) {
	no := false
	for _, tc := range []struct {
		name      string
		stack     bool
		mergeable *bool
		state     string
		age       time.Duration
		want      string
	}{
		{"PR conflicts", false, &no, "", 0, "Not queued: #7 conflicts with main: merge main into it"},
		{"PR dirty", false, nil, "dirty", 0, "Not queued: #7 conflicts with main: merge main into it"},
		{"stack member conflicts", true, &no, "", 0, "Not queued: #1 conflicts with main: merge main into it"},
		{"PR without checks", false, nil, "", 6 * time.Minute, "Not queued: GitHub has started no checks on #7 (often a conflict)"},
		{"stack member without checks", true, nil, "", 6 * time.Minute, "Not queued: GitHub has started no checks on #1 (often a conflict)"},
		{"PR without checks, young", false, nil, "", 4 * time.Minute, "Waiting for this PR's checks"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deps, mock, _, ctx, _ := setupLabelTest(t)
			mock.KindVal = forge.KindGithub
			now := time.Unix(1_800_000_000, 0)
			deps.Now = func() time.Time { return now }
			held := int64(7)
			prs := []forge.PR{{Number: 7, State: "open", HeadSHA: "h7", BaseBranch: "main", Labels: []string{"merge-queue"}}}
			if tc.stack {
				held = 1
				prs = []forge.PR{
					{Number: 1, State: "open", HeadBranch: "b1", HeadSHA: "h1", BaseBranch: "main"},
					{Number: 7, State: "open", HeadBranch: "b7", HeadSHA: "h7", BaseBranch: "b1", Labels: []string{"merge-queue"}},
				}
				mock.ResolveStackFn = func(context.Context, string, string, int64) (*forge.Stack, error) {
					return &forge.Stack{BaseBranch: "main", PRs: []forge.StackPR{{Number: 1, HeadSHA: "h1"}, {Number: 7, HeadSHA: "h7"}}}, nil
				}
			}
			mock.ListOpenPRsFn = func(context.Context, string, string) ([]forge.PR, error) { return prs, nil }
			mock.GetPRFn = func(_ context.Context, _, _ string, n int64) (*forge.PR, error) {
				pr := forge.PR{Number: n, State: "open", BaseBranch: "main"}
				if n == held {
					pr.Mergeable, pr.MergeableState = tc.mergeable, tc.state
				}
				return &pr, nil
			}
			mock.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) {
				return []string{"ci"}, nil
			}
			// No runs on the held head; the others are green.
			mock.GetCheckStatesFn = func(_ context.Context, _, _, sha string) (map[string]forge.Check, error) {
				if sha == fmt.Sprintf("h%d", held) {
					return map[string]forge.Check{}, nil
				}
				return map[string]forge.Check{"ci": {State: pg.CheckStateSuccess}}, nil
			}
			if _, err := poller.PollOnce(ctx, deps); err != nil {
				t.Fatal(err)
			}
			now = now.Add(tc.age)
			if _, err := poller.PollOnce(ctx, deps); err != nil {
				t.Fatal(err)
			}
			if got := mqStatuses(mock, "h7"); len(got) == 0 || got[len(got)-1] != tc.want {
				t.Fatalf("statuses on h7 = %q, want last %q", got, tc.want)
			}
		})
	}
}

// GAIA #2423 again: the bottom member's checks were green from before it
// started to conflict, so the reason named a higher member's checks. A
// conflict anywhere below wins over every member's checks.
func TestHeldStackReportsALowerConflictFirst(t *testing.T) {
	deps, mock, _, ctx, _ := setupLabelTest(t)
	mock.KindVal = forge.KindGithub
	no := false
	mock.ListOpenPRsFn = func(context.Context, string, string) ([]forge.PR, error) {
		return []forge.PR{
			{Number: 1, State: "open", HeadBranch: "b1", HeadSHA: "h1", BaseBranch: "main"},
			{Number: 2, State: "open", HeadBranch: "b2", HeadSHA: "h2", BaseBranch: "b1"},
			{Number: 7, State: "open", HeadBranch: "b7", HeadSHA: "h7", BaseBranch: "b2", Labels: []string{"merge-queue"}},
		}, nil
	}
	mock.ResolveStackFn = func(context.Context, string, string, int64) (*forge.Stack, error) {
		return &forge.Stack{BaseBranch: "main", PRs: []forge.StackPR{{Number: 1, HeadSHA: "h1"}, {Number: 2, HeadSHA: "h2"}, {Number: 7, HeadSHA: "h7"}}}, nil
	}
	mock.GetPRFn = func(_ context.Context, _, _ string, n int64) (*forge.PR, error) {
		pr := forge.PR{Number: n, State: "open", BaseBranch: map[int64]string{1: "main", 2: "b1", 7: "b2"}[n]}
		if n == 1 {
			pr.Mergeable, pr.MergeableState = &no, "dirty"
		}
		return &pr, nil
	}
	mock.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) {
		return []string{"ci"}, nil
	}
	mock.GetCheckStatesFn = func(_ context.Context, _, _, sha string) (map[string]forge.Check, error) {
		if sha == "h2" {
			return map[string]forge.Check{"ci": {State: pg.CheckStatePending}}, nil
		}
		return map[string]forge.Check{"ci": {State: pg.CheckStateSuccess}}, nil
	}
	if _, err := poller.PollOnce(ctx, deps); err != nil {
		t.Fatal(err)
	}
	want := "Not queued: #1 conflicts with main: merge main into it"
	if got := mqStatuses(mock, "h7"); len(got) != 1 || got[0] != want {
		t.Fatalf("statuses on h7 = %q, want %q", got, want)
	}
}

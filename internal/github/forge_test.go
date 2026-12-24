package github_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/Mic92/gitea-mq/internal/forge"
	githubpkg "github.com/Mic92/gitea-mq/internal/github"
	"github.com/Mic92/gitea-mq/internal/github/ghfake"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

func newTestForge(t *testing.T) (*ghfake.Server, forge.Forge) {
	t.Helper()
	srv := ghfake.New()
	t.Cleanup(srv.Close)
	srv.AddRepo("org", "app")
	srv.AddInstallation(100, "org/app")
	// htmlURL irrelevant for API tests; use github.com so URL helpers are
	// asserted against the production shape.
	return srv, githubpkg.NewForge(newTestApp(t, srv), "")
}

func TestForge_URLHelpers(t *testing.T) {
	_, f := newTestForge(t)
	if got := f.RepoHTMLURL("o", "r"); got != "https://github.com/o/r" {
		t.Errorf("RepoHTMLURL = %q", got)
	}
	if got := f.BranchHTMLURL("o", "r", "gitea-mq/7"); got != "https://github.com/o/r/tree/gitea-mq/7" {
		t.Errorf("BranchHTMLURL = %q", got)
	}
}

func TestForge_ListAndGetPR(t *testing.T) {
	srv, f := newTestForge(t)
	srv.AddPR("org", "app", ghfake.PR{
		Number: 1, Title: "feat", User: "alice",
		HeadRef: "feature", HeadSHA: "sha1", BaseRef: "main",
		AutoMerge: true,
	})
	srv.AddPR("org", "app", ghfake.PR{
		Number: 2, Title: "wip", HeadSHA: "sha2", BaseRef: "main",
	})

	ctx := context.Background()

	prs, err := f.ListOpenPRs(ctx, "org", "app")
	if err != nil {
		t.Fatalf("ListOpenPRs: %v", err)
	}
	if len(prs) != 2 {
		t.Fatalf("len = %d, want 2", len(prs))
	}

	pr, err := f.GetPR(ctx, "org", "app", 1)
	if err != nil {
		t.Fatalf("GetPR: %v", err)
	}
	if !pr.AutoMergeEnabled || pr.HeadSHA != "sha1" || pr.AuthorLogin != "alice" {
		t.Errorf("GetPR mapping = %+v", pr)
	}
}

// Repeated SetMQStatus calls on the same SHA must result in exactly one
// check run server-side, both with a warm cache (PATCH via cached ID) and
// after a process restart (cold cache forces lookup-by-name then PATCH).
func TestForge_SetMQStatus_Upsert(t *testing.T) {
	srv, f := newTestForge(t)
	ctx := context.Background()

	if err := f.SetMQStatus(ctx, "org", "app", "abc", forge.MQStatus{State: pg.CheckStatePending, Description: "queued"}); err != nil {
		t.Fatalf("first: %v", err)
	}
	if err := f.SetMQStatus(ctx, "org", "app", "abc", forge.MQStatus{State: pg.CheckStateSuccess, Description: "merged"}); err != nil {
		t.Fatalf("second: %v", err)
	}
	runs := srv.Repo("org", "app").CheckRuns["abc"]
	if len(runs) != 1 || runs[0].Name != forge.MQContext || runs[0].Status != "completed" || runs[0].Conclusion != "success" {
		t.Fatalf("warm cache: want 1 success run, got %+v", runs)
	}

	// Fresh forge instance, same server state: cold cache must find existing.
	f2 := githubpkg.NewForge(newTestApp(t, srv), "")
	if err := f2.SetMQStatus(ctx, "org", "app", "abc", forge.MQStatus{State: pg.CheckStateFailure}); err != nil {
		t.Fatalf("restart: %v", err)
	}
	runs = srv.Repo("org", "app").CheckRuns["abc"]
	if len(runs) != 1 || runs[0].Conclusion != "failure" {
		t.Fatalf("cold cache: want 1 failure run, got %+v", runs)
	}
}

func TestForge_GetRequiredChecks_ExcludesSelf(t *testing.T) {
	srv, f := newTestForge(t)
	srv.Repo("org", "app").RequiredChecks["main"] = []string{"ci/build", forge.MQContext, "ci/test"}

	got, err := f.GetRequiredChecks(context.Background(), "org", "app", "main")
	if err != nil {
		t.Fatalf("GetRequiredChecks: %v", err)
	}
	if !slices.Equal(got, []string{"ci/build", "ci/test"}) {
		t.Errorf("got %v", got)
	}
}

// Required checks may live in classic branch protection instead of rulesets.
func TestForge_GetRequiredChecks_MergesClassicProtection(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	repo.RequiredChecks["main"] = []string{forge.MQContext, "ci/build"}
	repo.ProtectionChecks["main"] = []string{"buildbot/nix-build", "ci/build", forge.MQContext}

	got, err := f.GetRequiredChecks(context.Background(), "org", "app", "main")
	if err != nil {
		t.Fatalf("GetRequiredChecks: %v", err)
	}
	if !slices.Equal(got, []string{"ci/build", "buildbot/nix-build"}) {
		t.Errorf("got %v", got)
	}
}

// The ruleset names the app a required check must come from; -1 and none
// mean any app.
func TestForge_RequiredCheckApps(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	repo.RequiredChecks["main"] = []string{"quality-gate", "any", "legacy"}
	repo.CheckApps = map[string]int64{"quality-gate": 15368, "any": -1}
	repo.CheckRuns["abc"] = []*ghfake.CheckRun{{ID: 1, Name: "quality-gate", Status: "completed", Conclusion: "success", App: "github-actions", AppID: 15368}}
	ctx := context.Background()

	got, err := forge.RequiredCheckApps(ctx, f, "org", "app", "main")
	if err != nil || len(got) != 1 || got["quality-gate"] != 15368 {
		t.Fatalf("apps = %v, %v", got, err)
	}
	checks, err := f.GetCheckStates(ctx, "org", "app", "abc")
	if err != nil || checks["quality-gate"].AppID != 15368 {
		t.Fatalf("checks = %+v, %v", checks, err)
	}
}

func TestForge_GetCheckStates_MapsRunsAndExcludesSelf(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	repo.CheckRuns["abc"] = []*ghfake.CheckRun{
		{ID: 1, Name: "ci/build", Status: "completed", Conclusion: "success", DetailsURL: "https://ci/1"},
		{ID: 2, Name: "ci/test", Status: "in_progress"},
		{ID: 3, Name: forge.MQContext, Status: "completed", Conclusion: "success"},
	}

	got, err := f.GetCheckStates(context.Background(), "org", "app", "abc")
	if err != nil {
		t.Fatalf("GetCheckStates: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 contexts (self excluded), got %v", got)
	}
	if got["ci/build"].State != pg.CheckStateSuccess || got["ci/build"].TargetURL != "https://ci/1" {
		t.Errorf("ci/build = %+v", got["ci/build"])
	}
	if got["ci/test"].State != pg.CheckStatePending {
		t.Errorf("ci/test = %+v", got["ci/test"])
	}
}

func TestForge_GetCheckStates_PrefersLatestRunForContext(t *testing.T) {
	srv, f := newTestForge(t)
	srv.Repo("org", "app").CheckRuns["abc"] = []*ghfake.CheckRun{
		{ID: 2, Name: "ci/build", Status: "completed", Conclusion: "success", DetailsURL: "https://ci/latest"},
		{ID: 1, Name: "ci/build", Status: "completed", Conclusion: "cancelled", DetailsURL: "https://ci/old"},
	}

	got, err := f.GetCheckStates(context.Background(), "org", "app", "abc")
	if err != nil {
		t.Fatalf("GetCheckStates: %v", err)
	}
	if got["ci/build"].State != pg.CheckStateSuccess || got["ci/build"].TargetURL != "https://ci/latest" {
		t.Errorf("ci/build = %+v, want latest successful run", got["ci/build"])
	}
}

func TestForge_IsUpToDate(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	repo.BehindBy["main...sha-behind"] = 2

	ctx := context.Background()
	if ok, err := f.IsUpToDate(ctx, "org", "app", "main", "sha-rebased"); err != nil || !ok {
		t.Fatalf("rebased: ok=%v err=%v, want true,nil", ok, err)
	}
	if ok, err := f.IsUpToDate(ctx, "org", "app", "main", "sha-behind"); err != nil || ok {
		t.Fatalf("behind: ok=%v err=%v, want false,nil", ok, err)
	}
}

func TestForge_MergeInto(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	repo.Refs["gitea-mq/batch/1"] = "base"
	repo.ConflictOn["sha-conflict"] = true
	ctx := context.Background()

	sha, conflict, err := f.MergeInto(ctx, "org", "app", "gitea-mq/batch/1", "sha-a")
	if err != nil || conflict || sha != "merge(base,sha-a)" {
		t.Fatalf("clean: sha=%q conflict=%v err=%v", sha, conflict, err)
	}
	if repo.Refs["gitea-mq/batch/1"] != sha {
		t.Fatalf("branch not advanced to %q", sha)
	}

	_, conflict, err = f.MergeInto(ctx, "org", "app", "gitea-mq/batch/1", "sha-conflict")
	if err != nil || !conflict {
		t.Fatalf("conflict: conflict=%v err=%v", conflict, err)
	}
}

func TestForge_FastForward(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	repo.Refs["main"] = "base"
	repo.Parents["merge(base,sha)"] = []string{"base", "sha"}
	ctx := context.Background()

	if err := f.FastForward(ctx, "org", "app", "main", "merge(base,sha)"); err != nil {
		t.Fatalf("descendant: %v", err)
	}
	if repo.Refs["main"] != "merge(base,sha)" {
		t.Fatalf("main not updated, got %q", repo.Refs["main"])
	}

	if err := f.FastForward(ctx, "org", "app", "main", "unrelated"); !errors.Is(err, forge.ErrNotFastForward) {
		t.Fatalf("non-ff: err=%v, want ErrNotFastForward", err)
	}

	repo.ProtectedRefs["main"] = true
	err := f.FastForward(ctx, "org", "app", "main", "merge(merge(base,sha),sha2)")
	var denied *forge.PushDeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("protected: err=%v, want PushDeniedError", err)
	}
}

func TestForge_ClosePR(t *testing.T) {
	srv, f := newTestForge(t)
	srv.AddPR("org", "app", ghfake.PR{Number: 5, BaseRef: "main"})
	if err := f.ClosePR(context.Background(), "org", "app", 5); err != nil {
		t.Fatal(err)
	}
	if srv.Repo("org", "app").PRs[5].State != "closed" {
		t.Fatalf("state = %q, want closed", srv.Repo("org", "app").PRs[5].State)
	}
}

// 409 from the merge endpoint must surface as (conflict=true, err=nil).
func TestForge_CreateMergeBranch_Conflict(t *testing.T) {
	srv, f := newTestForge(t)
	srv.Repo("org", "app").ConflictOn["sha-conflict"] = true
	_, conflict, err := f.CreateMergeBranch(context.Background(), "org", "app", "main", "sha-conflict", "gitea-mq/2")
	if err != nil {
		t.Fatalf("conflict path err: %v", err)
	}
	if !conflict {
		t.Error("expected conflict=true on 409")
	}
}

// A leftover merge branch from a crashed attempt must be reset to the current
// base tip before merging, otherwise the result misses newer base commits.
func TestForge_CreateMergeBranch_ResetsStaleRef(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	repo.Refs["gitea-mq/5"] = "stale-base"
	repo.Refs["main"] = "fresh-base"

	sha, conflict, err := f.CreateMergeBranch(context.Background(), "org", "app", "main", "sha-head", "gitea-mq/5")
	if err != nil || conflict {
		t.Fatalf("err=%v conflict=%v", err, conflict)
	}
	if sha != "merge(fresh-base,sha-head)" {
		t.Errorf("sha=%q, want merge from fresh-base (stale ref not reset)", sha)
	}
}

// CreateRef 422s for more than just "already exists" (ruleset rejection, D/F
// ref conflict). The UpdateRef fallback must not run for those or it masks the
// real cause behind a secondary "does not exist" error.
func TestForge_CreateMergeBranch_SurfacesNonExistsCreateError(t *testing.T) {
	srv, f := newTestForge(t)
	srv.Repo("org", "app").Refs["gitea-mq"] = "x" // D/F conflict with gitea-mq/1

	_, _, err := f.CreateMergeBranch(context.Background(), "org", "app", "main", "sha", "gitea-mq/1")
	if err == nil || !strings.Contains(err.Error(), "Reference update failed") {
		t.Fatalf("err=%v, want original CreateRef 422 surfaced", err)
	}
}

func TestForge_DeleteAndListBranches(t *testing.T) {
	srv, f := newTestForge(t)
	srv.Repo("org", "app").Refs["gitea-mq/9"] = "x"
	ctx := context.Background()

	if err := f.DeleteBranch(ctx, "org", "app", "gitea-mq/9"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, ok := srv.Repo("org", "app").Refs["gitea-mq/9"]; ok {
		t.Error("branch still present")
	}
	// Idempotent.
	if err := f.DeleteBranch(ctx, "org", "app", "gitea-mq/9"); err != nil {
		t.Fatalf("second delete: %v", err)
	}

	bs, err := f.ListBranches(ctx, "org", "app")
	if err != nil || !slices.Contains(bs, "main") {
		t.Fatalf("ListBranches = %v, %v", bs, err)
	}
}

func TestForge_CancelAutoMerge(t *testing.T) {
	srv, f := newTestForge(t)
	p := srv.AddPR("org", "app", ghfake.PR{Number: 1, AutoMerge: true, BaseRef: "main"})
	ctx := context.Background()

	if err := f.CancelAutoMerge(ctx, "org", "app", 1); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if p.AutoMerge {
		t.Error("AutoMerge still set")
	}

	// Second call hits "not enabled" — must be a no-op success.
	if err := f.CancelAutoMerge(ctx, "org", "app", 1); err != nil {
		t.Fatalf("second cancel: %v", err)
	}
}

func TestForge_MergeLabelAdder(t *testing.T) {
	srv, f := newTestForge(t)
	rp := srv.Repo("org", "app")
	rp.Permissions = map[string]string{"maint": "write", "triager": "read"}
	rp.LabelEvents = map[int64][]ghfake.LabelEvent{
		1: {{Actor: "maint", Label: "merge-queue"}},
		2: {
			{Actor: "maint", Label: "merge-queue"},
			{Actor: "maint", Label: "merge-queue", Removed: true},
			{Actor: "triager", Label: "Merge-Queue"},
			{Actor: "maint", Label: "bug"},
		},
		3: {{Actor: "stranger", Label: "merge-queue"}},
	}
	for _, tc := range []struct {
		number    int64
		wantLogin string
		wantOK    bool
	}{
		{1, "maint", true},
		{2, "triager", false},
		{3, "stranger", false},
		{4, "", false},
	} {
		login, ok, err := f.MergeLabelAdder(context.Background(), "org", "app", tc.number, "merge-queue")
		if err != nil {
			t.Fatalf("#%d: %v", tc.number, err)
		}
		if login != tc.wantLogin || ok != tc.wantOK {
			t.Errorf("#%d: got (%q, %v), want (%q, %v)", tc.number, login, ok, tc.wantLogin, tc.wantOK)
		}
	}
}

func TestForge_BranchSHAAndMergeableState(t *testing.T) {
	srv, f := newTestForge(t)
	srv.Repo("org", "app").Refs["main"] = "tip1"
	srv.AddPR("org", "app", ghfake.PR{Number: 1, HeadSHA: "sha1", BaseRef: "main", MergeableState: "blocked"})
	ctx := context.Background()

	if sha, err := f.BranchSHA(ctx, "org", "app", "main"); err != nil || sha != "tip1" {
		t.Fatalf("BranchSHA = %q, %v", sha, err)
	}
	if _, err := f.BranchSHA(ctx, "org", "app", "gone"); err == nil {
		t.Fatal("BranchSHA of a missing branch must fail")
	}
	pr, err := f.GetPR(ctx, "org", "app", 1)
	if err != nil || pr.MergeableState != "blocked" {
		t.Fatalf("GetPR = %+v, %v", pr, err)
	}
}

// The blockers mirror why a stack merge failed in production: unresolved
// threads count only where the base's rules require them resolved.
func TestForge_MergeBlockers(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	repo.ThreadResolution = map[string]bool{"main": true}
	// 150 threads spans two GraphQL pages.
	srv.AddPR("org", "app", ghfake.PR{Number: 1, BaseRef: "main", ResolvedThreads: 60, UnresolvedThreads: 90})
	srv.AddPR("org", "app", ghfake.PR{Number: 2, BaseRef: "main", Draft: true, Mergeable: "CONFLICTING", ReviewDecision: "CHANGES_REQUESTED"})
	srv.AddPR("org", "app", ghfake.PR{Number: 3, BaseRef: "main", ResolvedThreads: 4, ReviewDecision: "APPROVED"})
	srv.AddPR("org", "app", ghfake.PR{Number: 4, BaseRef: "main", UnresolvedThreads: 1, ReviewDecision: "REVIEW_REQUIRED"})
	// Merged by a landing that was not recorded: nothing is left to block.
	srv.AddPR("org", "app", ghfake.PR{Number: 5, BaseRef: "main", Merged: true, UnresolvedThreads: 1})
	mb, ok := f.(forge.MergeBlockerFinder)
	if !ok {
		t.Fatal("github forge does not report merge blockers")
	}
	ctx := context.Background()

	got, err := mb.MergeBlockers(ctx, "org", "app", "main", []int64{1, 2, 3, 4, 5})
	if err != nil {
		t.Fatal(err)
	}
	want := map[int64][]string{
		1: {"90 unresolved review threads"},
		2: {"is a draft", "has merge conflicts", "has changes requested"},
		4: {"needs an approving review", "1 unresolved review thread"},
	}
	if len(got) != len(want) {
		t.Fatalf("blockers = %v, want %v", got, want)
	}
	for n, w := range want {
		if !slices.Equal(got[n], w) {
			t.Fatalf("PR #%d blockers = %q, want %q", n, got[n], w)
		}
	}

	// Without the rule, open threads do not block.
	got, err = mb.MergeBlockers(ctx, "org", "app", "release", []int64{1})
	if err != nil || len(got) != 0 {
		t.Fatalf("blockers without thread rule = %v, %v", got, err)
	}
}

// Production, batch 14: after one real conflict, GitHub answered 409 for PRs
// that merge cleanly. Only a 409 that says "Merge conflict" is a conflict;
// anything else is an error, so the batch is retried instead of ejecting.
func TestForge_MergeInto_Non409ConflictMessageIsAnError(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	repo.Refs["gitea-mq/batch/1"] = "base"
	repo.MergeRefusal = map[string]string{"sha-flaky": "Base branch was modified. Review and try the merge again."}
	ctx := context.Background()

	_, conflict, err := f.MergeInto(ctx, "org", "app", "gitea-mq/batch/1", "sha-flaky")
	if conflict || err == nil || !strings.Contains(err.Error(), "Base branch was modified") {
		t.Fatalf("conflict=%v err=%v, want an error quoting GitHub", conflict, err)
	}
	_, conflict, err = f.CreateMergeBranch(ctx, "org", "app", "main", "sha-flaky", "gitea-mq/batch/2")
	if conflict || err == nil {
		t.Fatalf("CreateMergeBranch conflict=%v err=%v, want an error", conflict, err)
	}
}

func TestForge_SquashMerge(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	srv.AddPR("org", "app", ghfake.PR{Number: 1, HeadSHA: "sha1", BaseRef: "main"})
	srv.AddPR("org", "app", ghfake.PR{Number: 2, HeadSHA: "sha2", BaseRef: "main"})
	srv.AddPR("org", "app", ghfake.PR{Number: 3, HeadSHA: "sha3", BaseRef: "main"})
	repo.SquashRefusal = map[int64]ghfake.Refusal{
		2: {Status: 403, Message: "refusing to allow a GitHub App to create or update workflow `.github/workflows/ci.yml` without `workflows` permission"},
		3: {Status: 405, Message: "Repository rule violations found\n\nA conversation must be resolved before this pull request can be merged."},
	}
	sl, ok := f.(forge.SquashLander)
	if !ok {
		t.Fatal("github forge cannot squash-merge")
	}
	ctx := context.Background()

	sha, err := sl.SquashMerge(ctx, "org", "app", 1, "sha1")
	if err != nil || sha == "" || repo.Refs["main"] != sha || !repo.PRs[1].Merged {
		t.Fatalf("SquashMerge = %q, %v; main=%q merged=%v", sha, err, repo.Refs["main"], repo.PRs[1].Merged)
	}
	if got := repo.SquashMerges; len(got) != 1 || got[0].Method != "squash" || got[0].SHA != "sha1" {
		t.Fatalf("merge requests = %+v, want squash pinned to the head", got)
	}
	if tree, err := sl.CommitTree(ctx, "org", "app", sha); err != nil || tree == "" {
		t.Fatalf("CommitTree = %q, %v", tree, err)
	}

	// The head moved since it was tested.
	if _, err := sl.SquashMerge(ctx, "org", "app", 1, "stale"); err == nil {
		t.Fatal("merging a stale head must fail")
	}

	var refused *forge.MergeRefusedError
	_, err = sl.SquashMerge(ctx, "org", "app", 2, "sha2")
	if !errors.As(err, &refused) || refused.Permission != "workflows" || !strings.Contains(refused.Message, "workflows") {
		t.Fatalf("workflow PR: err = %v (%+v), want a refusal naming the workflows permission", err, refused)
	}
	_, err = sl.SquashMerge(ctx, "org", "app", 3, "sha3")
	if !errors.As(err, &refused) || refused.Permission != "" || !strings.Contains(refused.Message, "conversation must be resolved") {
		t.Fatalf("rule violation: err = %v (%+v)", err, refused)
	}
}

// Production, batch 14, reproduced with the App's token: POST /merges for a
// PR that changes .github/workflows/* answers 409 with this body.
const workflowsRefusal = "refusing to allow a GitHub App to create or update workflow `.github/workflows/ci.yml` without `workflows` permission"

func TestForge_MergeAPIWorkflowsRefusalIsAMissingPermission(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	repo.Refs["gitea-mq/batch/1"] = "base"
	repo.MergeRefusal = map[string]string{"sha-wf": workflowsRefusal}
	ctx := context.Background()

	for name, merge := range map[string]func() (string, bool, error){
		"MergeInto": func() (string, bool, error) { return f.MergeInto(ctx, "org", "app", "gitea-mq/batch/1", "sha-wf") },
		"CreateMergeBranch": func() (string, bool, error) {
			return f.CreateMergeBranch(ctx, "org", "app", "main", "sha-wf", "gitea-mq/batch/2")
		},
	} {
		_, conflict, err := merge()
		var refused *forge.MergeRefusedError
		if conflict || !errors.As(err, &refused) || refused.Permission != "workflows" || refused.Status != 409 || refused.Message != workflowsRefusal {
			t.Fatalf("%s: conflict=%v err=%v refused=%+v", name, conflict, err, refused)
		}
	}
}

func TestForge_SquashMergeWorkflowsRefusal409(t *testing.T) {
	srv, f := newTestForge(t)
	srv.AddPR("org", "app", ghfake.PR{Number: 4, HeadSHA: "sha4", BaseRef: "main"})
	srv.Repo("org", "app").SquashRefusal = map[int64]ghfake.Refusal{4: {Status: 409, Message: workflowsRefusal}}
	_, err := f.(forge.SquashLander).SquashMerge(context.Background(), "org", "app", 4, "sha4")
	var refused *forge.MergeRefusedError
	if !errors.As(err, &refused) || refused.Permission != "workflows" || refused.Message != workflowsRefusal {
		t.Fatalf("err = %v (%+v)", err, refused)
	}
}

func TestForge_GetCheckStatesKeepsAppAndConclusion(t *testing.T) {
	srv, f := newTestForge(t)
	srv.Repo("org", "app").CheckRuns["sha1"] = []*ghfake.CheckRun{
		{ID: 1, Name: "test-python (integration)", Status: "completed", Conclusion: "timed_out", App: "github-actions"},
		{ID: 2, Name: "SonarCloud Code Analysis", Status: "completed", Conclusion: "failure", App: "sonarqubecloud"},
	}
	got, err := f.GetCheckStates(context.Background(), "org", "app", "sha1")
	if err != nil {
		t.Fatal(err)
	}
	if c := got["test-python (integration)"]; c.App != forge.GithubActionsApp || c.Conclusion != "timed_out" {
		t.Fatalf("actions run = %+v", c)
	}
	if c := got["SonarCloud Code Analysis"]; c.App != "sonarqubecloud" || c.Conclusion != "failure" {
		t.Fatalf("sonar run = %+v", c)
	}
}

func TestForge_CancelRuns(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	repo.Runs = []*ghfake.WorkflowRun{
		{ID: 1, HeadBranch: "gitea-mq/batch/1", HeadSHA: "old", Status: "in_progress"},
		{ID: 2, HeadBranch: "gitea-mq/batch/1", HeadSHA: "old", Status: "queued"},
		{ID: 3, HeadBranch: "gitea-mq/batch/1", HeadSHA: "old", Status: "completed"},
		{ID: 4, HeadBranch: "gitea-mq/batch/1", HeadSHA: "new", Status: "in_progress"},
		{ID: 5, HeadBranch: "main", HeadSHA: "old", Status: "in_progress"},
	}
	rc, ok := f.(forge.RunCanceller)
	if !ok {
		t.Fatal("github forge cannot cancel runs")
	}
	n, err := rc.CancelRuns(context.Background(), "org", "app", "gitea-mq/batch/1", "old")
	if err != nil || n != 2 {
		t.Fatalf("CancelRuns = %d, %v", n, err)
	}
	if got := repo.CancelledRuns; !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("cancelled %v, want the unfinished runs of the old build only", got)
	}

	repo.ActionsForbidden = true
	_, err = rc.CancelRuns(context.Background(), "org", "app", "gitea-mq/batch/1", "old")
	var perm *forge.MissingPermissionError
	if !errors.As(err, &perm) || perm.Permission != "actions" {
		t.Fatalf("err = %v, want a missing actions permission", err)
	}
}

func TestForge_StartRunAndReadItsOutcome(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	rs, ok := f.(forge.RunStarter)
	if !ok {
		t.Fatal("github forge cannot start runs")
	}
	ctx := context.Background()
	id, err := rs.StartRun(ctx, "org", "app", "ci.yml", "gitea-mq-alone/1-1/10-1", map[string]string{"base": "main"})
	if err != nil {
		t.Fatal(err)
	}
	if d := repo.Dispatches; len(d) != 1 || d[0].Workflow != "ci.yml" || d[0].Ref != "gitea-mq-alone/1-1/10-1" || d[0].Inputs["base"] != "main" {
		t.Fatalf("dispatched %+v", d)
	}
	if out, err := rs.RunOutcome(ctx, "org", "app", id); err != nil || out.Done {
		t.Fatalf("a queued run is done: %+v, %v", out, err)
	}

	run := repo.Runs[0]
	run.Status, run.Conclusion = "completed", "failure"
	run.Jobs = []*ghfake.CheckRun{
		{ID: 71, Name: "detect", Conclusion: "success"},
		{ID: 72, Name: "test-python (unit-a)", Conclusion: "failure", DetailsURL: "https://ci/72", Annotations: []ghfake.Annotation{
			{Path: ".github", StartLine: 1, Level: "failure", Message: "Process completed with exit code 1."},
			{Path: "tests/test_a.py", StartLine: 3, Level: "failure", Message: "FAILED test_a"},
		}},
	}
	out, err := rs.RunOutcome(ctx, "org", "app", id)
	want := []forge.FailedCheck{{Name: "test-python (unit-a)", URL: "https://ci/72", Findings: []string{"tests/test_a.py:3: FAILED test_a"}}}
	if err != nil || !out.Done || out.Conclusion != "failure" || !reflect.DeepEqual(out.Failed, want) {
		t.Fatalf("outcome = %+v, %v; want %+v", out, err, want)
	}

	repo.ActionsForbidden = true
	_, err = rs.StartRun(ctx, "org", "app", "ci.yml", "b", nil)
	var perm *forge.MissingPermissionError
	if !errors.As(err, &perm) || perm.Permission != "actions" {
		t.Fatalf("err = %v, want a missing actions permission", err)
	}
}

func TestForge_FailedChecks(t *testing.T) {
	srv, f := newTestForge(t)
	ann := func(n int) []ghfake.Annotation {
		var out []ghfake.Annotation
		for i := range n {
			out = append(out, ghfake.Annotation{Path: "apps/api/x.py", StartLine: i + 1, Level: "failure", Message: fmt.Sprintf("assert %d", i)})
		}
		return out
	}
	srv.Repo("org", "app").CheckRuns["sha1"] = []*ghfake.CheckRun{
		{
			ID: 1, Name: "lint-python", Status: "completed", Conclusion: "failure", App: "github-actions", DetailsURL: "https://ci/1",
			Annotations: append([]ghfake.Annotation{
				{Path: "a.py", StartLine: 3, Level: "warning", Message: "style"},
				{Path: ".github", StartLine: 1, Level: "failure", Message: "Process completed with exit code 1."},
				{Path: ".github", StartLine: 1, Level: "failure", Message: "Process completed with exit code 137"},
			}, ann(7)...),
		},
		{
			ID: 2, Name: "test-python (integration)", Status: "completed", Conclusion: "timed_out", App: "github-actions", DetailsURL: "https://ci/2",
			Output: struct{ Title, Summary string }{"Timed out", "The job exceeded 40 minutes."},
		},
		{ID: 3, Name: "unit-a", Status: "completed", Conclusion: "success", App: "github-actions"},
		{ID: 4, Name: "SonarCloud", Status: "completed", Conclusion: "failure", App: "sonarqubecloud"},
		{ID: 5, Name: "quality-gate", Status: "completed", Conclusion: "cancelled", App: "github-actions"},
	}
	fr, ok := f.(forge.FailureReporter)
	if !ok {
		t.Fatal("github forge does not report failed checks")
	}
	got, err := fr.FailedChecks(context.Background(), "org", "app", "sha1")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Name != "lint-python" || got[1].Name != "test-python (integration)" {
		t.Fatalf("failed checks = %+v, want the two failed Actions jobs", got)
	}
	lint := got[0]
	if lint.URL != "https://ci/1" || len(lint.Findings) != 7 || lint.Findings[0] != "apps/api/x.py:1: assert 0" {
		t.Fatalf("lint = %+v, want its 7 failure annotations without the runner's exit-code line", lint)
	}
	if it := got[1]; len(it.Findings) != 0 || it.Title != "Timed out" || it.Summary != "The job exceeded 40 minutes." {
		t.Fatalf("integration = %+v, want its output", it)
	}
}

// The request gh stack merge makes, pinned to the tested head; the classic
// endpoint refuses stacked PRs with this exact message (live, GAIA batch 49).
func TestForge_SquashMergeStack(t *testing.T) {
	srv, f := newTestForge(t)
	repo := srv.Repo("org", "app")
	srv.AddPR("org", "app", ghfake.PR{Number: 2, HeadSHA: "sha2", BaseRef: "b1"})
	repo.StackedPRs = map[int64]bool{2: true}
	sl := f.(forge.SquashLander)
	ctx := context.Background()

	_, err := sl.SquashMerge(ctx, "org", "app", 2, "sha2")
	var refused *forge.MergeRefusedError
	if !errors.As(err, &refused) || refused.Status != 403 || !strings.Contains(refused.Message, "asynchronous merge endpoint") {
		t.Fatalf("sync merge of a stacked PR: %v", err)
	}
	if err := sl.SquashMergeStack(ctx, "org", "app", 2, "sha2"); err != nil {
		t.Fatal(err)
	}
	if got := repo.AsyncMergeBodies; len(got) != 1 || got[0]["merge_method"] != "squash" ||
		got[0]["merge_action"] != "direct_merge" || got[0]["sha"] != "sha2" {
		t.Fatalf("merge-async bodies = %v", got)
	}
	if res, err := f.(forge.MergeResulter).LastMergeResult(ctx, "org", "app", 2); err != nil || res == nil {
		t.Fatalf("result of the stack merge not readable: %+v, %v", res, err)
	}
}

// Like GitHub, the PR list carries no mergeability; only GET /pulls/{n} does,
// and a conflict reads mergeable false, mergeable_state dirty (seen live).
func TestForge_MergeabilityOnlyFromGetPR(t *testing.T) {
	srv, f := newTestForge(t)
	srv.AddPR("org", "app", ghfake.PR{Number: 1, HeadSHA: "sha1", BaseRef: "main", Mergeable: "CONFLICTING", MergeableState: "dirty"})
	ctx := context.Background()
	prs, err := f.ListOpenPRs(ctx, "org", "app")
	if err != nil || len(prs) != 1 || prs[0].Mergeable != nil || prs[0].MergeableState != "" {
		t.Fatalf("listed PR = %+v, %v: the list must not carry mergeability", prs, err)
	}
	pr, err := f.GetPR(ctx, "org", "app", 1)
	if err != nil || pr.Mergeable == nil || *pr.Mergeable || pr.MergeableState != "dirty" {
		t.Fatalf("GetPR = %+v, %v", pr, err)
	}
}

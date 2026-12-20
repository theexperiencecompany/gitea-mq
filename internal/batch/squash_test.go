package batch_test

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/metrics"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

var prInCommit = regexp.MustCompile(`sha(\d+)|#(\d+)|(push)`)

// fakeTree is the tree of a fake commit: the PRs (and foreign pushes) it
// contains, in order. A linear build "l(l(main0,sha10),sha20)" and squash
// merges "s(s(main0,#10),#20)" of the same PRs have the same tree.
func fakeTree(sha string) string {
	var parts []string
	for _, m := range prInCommit.FindAllStringSubmatch(sha, -1) {
		parts = append(parts, m[1]+m[2]+m[3])
	}
	return "tree:" + strings.Join(parts, ",")
}

type squashFake struct {
	*fakeForge
	merged []int64 // PRs squash-merged, in order
	refuse map[int64]error
}

func squashSetup(t *testing.T, prs ...int64) (*batch.Engine, *squashFake, *[][]forge.Pick, context.Context) {
	t.Helper()
	e, f, builds, ctx := linearSetup(t, prs...)
	e.Linear, e.SquashEach = false, true
	s := &squashFake{fakeForge: f, refuse: map[int64]error{}}
	f.IsUpToDateFn = func(_ context.Context, _, _, base, head string) (bool, error) {
		if base == "main" {
			return strings.Contains(head, f.target), nil
		}
		return strings.Contains(head, base), nil
	}
	f.SquashMergeFn = func(_ context.Context, _, _ string, n int64, head string) (string, error) {
		if err := s.refuse[n]; err != nil {
			return "", err
		}
		if head != fmt.Sprintf("sha%d", n) {
			return "", fmt.Errorf("head %s", head)
		}
		f.merged[n] = true
		s.merged = append(s.merged, n)
		f.target = fmt.Sprintf("s(%s,#%d)", f.target, n)
		return f.target, nil
	}
	f.CommitTreeFn = func(_ context.Context, _, _, sha string) (string, error) { return fakeTree(sha), nil }
	return e, s, builds, ctx
}

func TestSquashEach_LandsEachPRThroughTheForgeSquashMerge(t *testing.T) {
	e, f, builds, ctx := squashSetup(t, 10, 20, 30)

	b, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if len(*builds) != 1 || len(f.CallsTo("CreateMergeBranch")) != 0 {
		t.Fatalf("squash-each must test a local linear build: builds=%d merge-api=%d", len(*builds), len(f.CallsTo("CreateMergeBranch")))
	}
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}

	if !slices.Equal(f.merged, []int64{10, 20, 30}) {
		t.Fatalf("squash merges = %v, want queue order", f.merged)
	}
	if n := len(f.CallsTo("FastForward")); n != 0 {
		t.Fatalf("FastForward called %d times in squash-each mode", n)
	}
	// The required gitea-mq check is green on each head before its merge.
	for _, n := range []int64{10, 20, 30} {
		mergeAt := callIndex(f.fakeForge, func(c forge.MockCall) bool { return c.Method == "SquashMerge" && c.Args[2] == n })
		if i := callIndex(f.fakeForge, isMQSuccess(fmt.Sprintf("sha%d", n))); i < 0 || i > mergeAt {
			t.Fatalf("#%d: success status at call %d, merge at %d", n, i, mergeAt)
		}
	}
	if b.State != pg.BatchStateDone || len(b.LandedIds) != 3 || len(b.EjectedIds) != 0 {
		t.Fatalf("batch = %+v", b)
	}
	if n := len(f.CallsTo("ClosePR")) + len(f.CallsTo("Comment")); n != 0 {
		t.Fatalf("ClosePR/Comment called %d times; the forge marks squash merges merged", n)
	}
}

func TestSquashEach_RefusedMergeStopsEjectsAndRetestsTheRest(t *testing.T) {
	e, f, builds, ctx := squashSetup(t, 10, 20, 30)
	f.refuse[20] = &forge.MergeRefusedError{Number: 20, Status: 405, Message: "Repository rule violations found\n\nA conversation must be resolved."}
	advanced := countAdvance(e)
	before := dequeued(t, metrics.ReasonMergeRefused)

	b, _ := e.FormAndBuild(ctx, "main")
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}

	if !slices.Equal(f.merged, []int64{10}) {
		t.Fatalf("squash merges = %v, want only #10", f.merged)
	}
	cs := commentsTo(f.fakeForge, 20)
	if len(cs) != 1 || !strings.Contains(cs[0], "A conversation must be resolved.") || !strings.Contains(cs[0], "#10") {
		t.Fatalf("comments on #20 = %q, want GitHub's message and what landed", cs)
	}
	// #30 was tested on top of #20; it is retested on the new target.
	want := "l(s(main0,#10),sha30)"
	if b.State != pg.BatchStateTesting || b.BranchSha.String != want || len(b.CurrentIds) != 1 {
		t.Fatalf("batch = %+v, want #30 rebuilt as %q", b, want)
	}
	if last := (*builds)[len(*builds)-1]; !slices.Equal(pickNumbers(last), []int64{30}) {
		t.Fatalf("rebuild picks = %v", pickNumbers(last))
	}
	if got := dequeued(t, metrics.ReasonMergeRefused) - before; got != 1 {
		t.Fatalf("merge_refused ejections = %v, want 1", got)
	}
	if *advanced != 0 {
		t.Fatal("queue advanced although #30 is still being retested")
	}
}

func TestSquashEach_MissingWorkflowsPermissionIsNamed(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10)
	f.refuse[10] = &forge.MergeRefusedError{
		Number: 10, Status: 403, Permission: "workflows",
		Message: "refusing to allow a GitHub App to create or update workflow `.github/workflows/ci.yml` without `workflows` permission",
	}

	before := dequeued(t, metrics.ReasonMissingPermission)
	b, _ := e.FormAndBuild(ctx, "main")
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if got := dequeued(t, metrics.ReasonMissingPermission) - before; got != 1 {
		t.Fatalf("missing_permission ejections = %v, want 1", got)
	}
	cs := commentsTo(f.fakeForge, 10)
	if len(cs) != 1 || !strings.Contains(cs[0], "Workflows: Read and write") || !strings.Contains(cs[0], "without `workflows` permission") {
		t.Fatalf("comments = %q", cs)
	}
	if b.State != pg.BatchStateDone || len(b.LandedIds) != 0 {
		t.Fatalf("batch = %+v", b)
	}
}

// Someone pushed to the target between two squash merges: every PR merged,
// but the target's tree is not the one CI tested. That must be loud.
func TestSquashEach_TreeMismatchIsReported(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10, 20)
	squash := f.SquashMergeFn
	f.SquashMergeFn = func(ctx context.Context, o, r string, n int64, head string) (string, error) {
		if n == 20 {
			f.target = fmt.Sprintf("p(%s,push)", f.target)
		}
		return squash(ctx, o, r, n, head)
	}
	before := mismatches(t)

	b, _ := e.FormAndBuild(ctx, "main")
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if b.State != pg.BatchStateDone || len(b.LandedIds) != 2 {
		t.Fatalf("batch = %+v", b)
	}
	for _, n := range []int64{10, 20} {
		if cs := commentsTo(f.fakeForge, n); len(cs) != 1 || !strings.Contains(cs[0], "differs from the tested") {
			t.Fatalf("comments on #%d = %q", n, cs)
		}
	}
	if got := mismatches(t) - before; got != 1 {
		t.Fatalf("tree mismatches = %v, want 1", got)
	}
}

func TestSquashEach_TargetMovedBeforeLandingRebuilds(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10)
	b, _ := e.FormAndBuild(ctx, "main")
	f.target = "main1"
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if len(f.merged) != 0 {
		t.Fatalf("merged %v onto a target that moved after the test", f.merged)
	}
	if b.State != pg.BatchStateTesting || b.FfRetries != 1 || b.BranchSha.String != "l(main1,sha10)" {
		t.Fatalf("batch = %+v", b)
	}
}

// A transient error after #10 merged keeps #10 landed; the retry never merges
// it twice and retests the rest on the new target.
func TestSquashEach_TransientErrorKeepsTheLandedPrefix(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10, 20)
	f.refuse[20] = errors.New("502 bad gateway")

	b, _ := e.FormAndBuild(ctx, "main")
	if err := e.HandlePass(ctx, b); err == nil {
		t.Fatal("HandlePass must report the transient error")
	}
	b = mustLive(t, e.Queue, ctx, e.RepoID)
	if len(b.LandedIds) != 1 || len(b.CurrentIds) != 1 {
		t.Fatalf("after the error: %+v", b)
	}

	delete(f.refuse, 20)
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.merged, []int64{10}) {
		t.Fatalf("merges = %v, #10 merged twice or #20 landed untested", f.merged)
	}
	if b.State != pg.BatchStateTesting || b.BranchSha.String != "l(s(main0,#10),sha20)" {
		t.Fatalf("#20 not retested on the new target: %+v", b)
	}
}

func TestSquashEach_BisectedHalfLandsTheSameWay(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10, 20, 30, 40)
	b, _ := e.FormAndBuild(ctx, "main")
	if err := e.HandleFail(ctx, b, "ci", ""); err != nil {
		t.Fatal(err)
	}
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.merged, []int64{10, 20}) {
		t.Fatalf("merges after the left half passed = %v", f.merged)
	}
}

func TestSquashEach_ForgeWithoutSquashMergeFailsLoudly(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10)
	b, _ := e.FormAndBuild(ctx, "main")
	e.Forge = struct {
		forge.Forge
		forge.LinearBuilder
	}{f.MockForge, f.MockForge}
	err := e.HandlePass(ctx, b)
	if !errors.Is(err, batch.ErrNoSquashLander) {
		t.Fatalf("err = %v, want ErrNoSquashLander", err)
	}
}

// A merge-API error that is not a conflict (GitHub's spurious 409s) must not
// eject anybody: the build is retried.
func TestBuild_MergeAPIErrorRetriesInsteadOfEjecting(t *testing.T) {
	e, f, svc, ctx := setup(t, 10, 20)
	merge := f.MergeIntoFn
	f.MergeIntoFn = func(ctx context.Context, o, r, br, head string) (string, bool, error) {
		if head == "sha20" {
			return "", false, errors.New("merge sha20 into gitea-mq/batch/1: 409 Base branch was modified")
		}
		return merge(ctx, o, r, br, head)
	}
	before := buildErrors(t)

	if _, err := e.FormAndBuild(ctx, "main"); err == nil {
		t.Fatal("FormAndBuild must report the failed build")
	}
	if n := len(f.CallsTo("Comment")); n != 0 {
		t.Fatalf("Comment called %d times for a retried build", n)
	}
	for _, n := range []int64{10, 20} {
		if ent, _ := svc.GetEntry(ctx, e.RepoID, n); ent == nil {
			t.Fatalf("PR #%d dropped on a transient merge error", n)
		}
	}
	if got := buildErrors(t) - before; got != 1 {
		t.Fatalf("batch build errors = %v, want 1", got)
	}
}

func mismatches(t *testing.T) float64 {
	t.Helper()
	return scrapeCounter(t, `gitea_mq_land_tree_mismatches_total{forge="gitea",owner="org",repo="app"} `)
}

// A merge that succeeded on the forge but was not recorded (a crash between
// the two) is never merged a second time.
func TestSquashEach_PRAlreadyMergedOnTheForgeIsNotMergedAgain(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10, 20)
	b, _ := e.FormAndBuild(ctx, "main")
	f.fakeForge.merged[10] = true
	f.target = "s(main0,#10)"
	f.IsUpToDateFn = func(context.Context, string, string, string, string) (bool, error) { return true, nil }
	f.CommitTreeFn = func(context.Context, string, string, string) (string, error) { return "same", nil }

	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.merged, []int64{20}) {
		t.Fatalf("squash merges = %v, want only #20", f.merged)
	}
	if b.State != pg.BatchStateDone || len(b.LandedIds) != 2 {
		t.Fatalf("batch = %+v", b)
	}
}

// The merge API refuses a PR that changes workflows when the App lacks the
// workflows permission: that PR is ejected naming the permission, the rest
// is built.
func TestBuild_MissingWorkflowsPermissionEjectsThatPR(t *testing.T) {
	e, f, svc, ctx := setup(t, 10, 20, 30)
	merge := f.MergeIntoFn
	f.MergeIntoFn = func(ctx context.Context, o, r, br, head string) (string, bool, error) {
		if head == "sha20" {
			return "", false, &forge.MergeRefusedError{
				Number: 20, Status: 409, Permission: "workflows",
				Message: "refusing to allow a GitHub App to create or update workflow `.github/workflows/ci.yml` without `workflows` permission",
			}
		}
		return merge(ctx, o, r, br, head)
	}
	before := dequeued(t, metrics.ReasonMissingPermission)

	b, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if b.BranchSha.String != "m(m(main0,sha10),sha30)" {
		t.Fatalf("branch = %q", b.BranchSha.String)
	}
	cs := commentsTo(f, 20)
	if len(cs) != 1 || !strings.Contains(cs[0], "Workflows: Read and write") || !strings.Contains(cs[0], "without `workflows` permission") {
		t.Fatalf("comments on #20 = %q", cs)
	}
	if ent, _ := svc.GetEntry(ctx, e.RepoID, 20); ent != nil {
		t.Fatal("#20 still queued")
	}
	if got := dequeued(t, metrics.ReasonMissingPermission) - before; got != 1 {
		t.Fatalf("missing_permission ejections = %v, want 1", got)
	}
}

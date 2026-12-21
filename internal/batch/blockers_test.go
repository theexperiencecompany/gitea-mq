package batch_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/metrics"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// openThreads makes the forge report an unresolved review thread on every PR
// in the returned set. The fake's merges still go through, as GitHub's do for
// an App that bypasses the ruleset: only the queue can stop them.
func openThreads(f *fakeForge, prs ...int64) map[int64]bool {
	open := map[int64]bool{}
	for _, n := range prs {
		open[n] = true
	}
	f.MergeBlockersFn = func(_ context.Context, _, _, _ string, numbers []int64) (map[int64][]string, error) {
		out := map[int64][]string{}
		for _, n := range numbers {
			if open[n] {
				out[n] = []string{"1 unresolved review thread"}
			}
		}
		return out, nil
	}
	return open
}

// headCheckStates requires "title" on the target and reports its state per
// PR head (green unless set).
func headCheckStates(f *fakeForge) map[string]pg.CheckState {
	states := map[string]pg.CheckState{}
	f.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) { return []string{"title"}, nil }
	f.GetCheckStatesFn = func(_ context.Context, _, _, sha string) (map[string]forge.Check, error) {
		st := pg.CheckStateSuccess
		if s, ok := states[sha]; ok {
			st = s
		}
		return map[string]forge.Check{"title": {State: st}}, nil
	}
	return states
}

func wantEjectedOnce(t *testing.T, e *batch.Engine, f *fakeForge, ctx context.Context, pr int64, why string) {
	t.Helper()
	cs := commentsTo(f, pr)
	if len(cs) != 1 || !strings.Contains(cs[0], why) {
		t.Fatalf("comments on #%d = %q, want one saying %q", pr, cs, why)
	}
	if ent, _ := e.Queue.GetEntry(ctx, e.RepoID, pr); ent != nil {
		t.Fatalf("#%d still queued", pr)
	}
}

// gaia-mq-sandbox #78: a plain PR with an open review thread landed.
func TestBuild_PlainPRWithOpenThreadNeverLands(t *testing.T) {
	e, f, builds, ctx := squashSetup(t, 10)
	openThreads(f.fakeForge, 10)
	before := dequeued(t, metrics.ReasonNotMergeable)

	b, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if b.State == pg.BatchStateTesting {
		if err := e.HandlePass(ctx, b); err != nil {
			t.Fatal(err)
		}
	}

	if len(f.merged) != 0 {
		t.Fatalf("squash merges = %v, want none", f.merged)
	}
	if len(*builds) != 0 {
		t.Fatal("a CI run was spent on a PR that cannot be merged")
	}
	wantEjectedOnce(t, e, f.fakeForge, ctx, 10, "1 unresolved review thread")
	if b.State != pg.BatchStateDone {
		t.Fatalf("batch = %+v", b)
	}
	if got := dequeued(t, metrics.ReasonNotMergeable) - before; got != 1 {
		t.Fatalf("not_mergeable ejections = %v, want 1", got)
	}
}

func TestBuild_OnlyTheBlockedPRLeavesTheBatch(t *testing.T) {
	e, f, builds, ctx := squashSetup(t, 10, 20, 30)
	openThreads(f.fakeForge, 20)

	b, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if len(*builds) != 1 || !slices.Equal(pickNumbers((*builds)[0]), []int64{10, 30}) {
		t.Fatalf("builds = %v, want one of #10 and #30", *builds)
	}
	wantEjectedOnce(t, e, f.fakeForge, ctx, 20, "1 unresolved review thread")
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.merged, []int64{10, 30}) {
		t.Fatalf("squash merges = %v", f.merged)
	}
}

// The ejection is saved before the build, so a build that fails and is
// retried does not comment on the PR again.
func TestBuild_BlockedPRIsEjectedOnceAcrossBuildRetries(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10, 20)
	openThreads(f.fakeForge, 10)
	build := f.BuildLinearFn
	f.BuildLinearFn = func(context.Context, string, string, string, []forge.Pick, string) (string, []forge.MergeStep, error) {
		return "", nil, context.DeadlineExceeded
	}
	if _, err := e.FormAndBuild(ctx, "main"); err == nil {
		t.Fatal("want the build error")
	}
	if live := mustLive(t, e.Queue, ctx, e.RepoID); len(live.CurrentIds) != 1 {
		t.Fatalf("saved batch = %+v, want only #20 current", live)
	}
	f.BuildLinearFn = build
	b, err := e.FormAndBuild(ctx, "main")
	if err != nil || b == nil || b.State != pg.BatchStateTesting || len(b.CurrentIds) != 1 {
		t.Fatalf("batch = %+v, %v", b, err)
	}
	wantEjectedOnce(t, e, f.fakeForge, ctx, 10, "1 unresolved review thread")
}

// A thread opened while the batch tests stops only that PR, in both landing
// modes: the rest is retested without it.
func TestHandlePass_ThreadOpenedMidBatchStopsOnlyThatPR(t *testing.T) {
	for _, squash := range []bool{true, false} {
		e, f, builds, ctx := squashSetup(t, 10, 20, 30)
		e.SquashEach, e.Linear = squash, !squash
		open := openThreads(f.fakeForge)
		b, err := e.FormAndBuild(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		open[20] = true
		if err := e.HandlePass(ctx, b); err != nil {
			t.Fatal(err)
		}

		if len(f.merged) != 0 || f.target != "main0" {
			t.Fatalf("squash=%v: merged %v, target %q: landed a batch with a blocked PR", squash, f.merged, f.target)
		}
		wantEjectedOnce(t, e, f.fakeForge, ctx, 20, "1 unresolved review thread")
		if last := (*builds)[len(*builds)-1]; b.State != pg.BatchStateTesting || !slices.Equal(pickNumbers(last), []int64{10, 30}) {
			t.Fatalf("squash=%v: batch %+v, last build %v, want #10 and #30 retested", squash, b, pickNumbers(last))
		}
		if err := e.HandlePass(ctx, b); err != nil {
			t.Fatal(err)
		}
		if b.State != pg.BatchStateDone || len(b.LandedIds) != 2 {
			t.Fatalf("squash=%v: batch = %+v", squash, b)
		}
	}
}

func TestHandlePass_LoneBlockedPRFinishesTheBatch(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10)
	open := openThreads(f.fakeForge)
	advanced := countAdvance(e)
	b, _ := e.FormAndBuild(ctx, "main")
	open[10] = true
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	wantEjectedOnce(t, e, f.fakeForge, ctx, 10, "1 unresolved review thread")
	if len(f.merged) != 0 || b.State != pg.BatchStateDone || *advanced != 1 {
		t.Fatalf("merged %v, batch %+v, advanced %d", f.merged, b, *advanced)
	}
}

func TestHandlePass_ResolvedThreadLands(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10)
	open := openThreads(f.fakeForge)
	b, _ := e.FormAndBuild(ctx, "main")
	open[10] = true
	delete(open, 10)
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.merged, []int64{10}) {
		t.Fatalf("squash merges = %v", f.merged)
	}
	if n := len(f.CallsTo("MergeBlockers")); n != 2 {
		t.Fatalf("MergeBlockers called %d times, want once before CI and once before landing", n)
	}
}

// Not knowing is not permission to land.
func TestHandlePass_UnreadableBlockersLandNothing(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10)
	b, _ := e.FormAndBuild(ctx, "main")
	f.MergeBlockersFn = func(context.Context, string, string, string, []int64) (map[int64][]string, error) {
		return nil, context.DeadlineExceeded
	}
	if err := e.HandlePass(ctx, b); err == nil {
		t.Fatal("want an error")
	}
	if len(f.merged) != 0 || len(commentsTo(f.fakeForge, 10)) != 0 || b.State != pg.BatchStateTesting {
		t.Fatalf("merged %v, batch %+v", f.merged, b)
	}
}

// A required check can go red on the PR head while the batch tests: editing
// the title reruns the title check on the same commit.
func TestHandlePass_RequiredCheckRedOnTheHeadStopsOnlyThatPR(t *testing.T) {
	e, f, builds, ctx := squashSetup(t, 10, 20)
	states := headCheckStates(f.fakeForge)
	b, _ := e.FormAndBuild(ctx, "main")
	states["sha10"] = pg.CheckStateFailure
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if len(f.merged) != 0 {
		t.Fatalf("squash merges = %v", f.merged)
	}
	wantEjectedOnce(t, e, f.fakeForge, ctx, 10, "`title`")
	if last := (*builds)[len(*builds)-1]; !slices.Equal(pickNumbers(last), []int64{20}) {
		t.Fatalf("last build = %v", pickNumbers(last))
	}
}

// A required check rerunning on the head holds the landing, ejecting nobody.
func TestHandlePass_RequiredCheckRerunningOnTheHeadWaits(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10)
	states := headCheckStates(f.fakeForge)
	b, _ := e.FormAndBuild(ctx, "main")
	states["sha10"] = pg.CheckStatePending
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if len(f.merged) != 0 || len(commentsTo(f.fakeForge, 10)) != 0 || b.State != pg.BatchStateTesting {
		t.Fatalf("merged %v, batch %+v, want it to wait", f.merged, b)
	}
	states["sha10"] = pg.CheckStateSuccess
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.merged, []int64{10}) {
		t.Fatalf("squash merges = %v", f.merged)
	}
}

// Every member of a stack is held to its own head's required checks.
func TestHandlePass_RequiredCheckRedOnAStackMemberEjectsTheStack(t *testing.T) {
	e, f, svc, ctx := setup(t, 10)
	stackFor(f, 10)
	states := headCheckStates(f)
	b, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	states["sha8"] = pg.CheckStateFailure
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if n := len(f.CallsTo("MergePR")); n != 0 {
		t.Fatalf("MergePR called %d times", n)
	}
	cs := commentsTo(f, 10)
	if len(cs) != 1 || !strings.Contains(cs[0], "#8") || !strings.Contains(cs[0], "`title`") {
		t.Fatalf("comments on #10 = %q", cs)
	}
	if ent, _ := svc.GetEntry(ctx, e.RepoID, 10); ent != nil {
		t.Fatal("#10 still queued")
	}
}

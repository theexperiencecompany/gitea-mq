package batch_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// stackDuringBatch puts prs, bottom first, in one stack, as `gh stack link` does
// to PRs already in a batch. From then on the fake answers like GitHub: the
// plain merge refuses every one of them, and the stack merge of a PR lands it
// and all that is open below it. holds says which heads contain a lower one's.
func stackDuringBatch(f *squashFake, holds map[string]string, prs ...int64) {
	at := func(n int64) int { return slices.Index(prs, n) }
	f.ResolveStackFn = func(_ context.Context, _, _ string, n int64) (*forge.Stack, error) {
		if at(n) < 0 {
			return nil, nil
		}
		st := &forge.Stack{BaseBranch: "main"}
		for _, p := range prs {
			st.PRs = append(st.PRs, forge.StackPR{Number: p, HeadSHA: fmt.Sprintf("sha%d", p), Merged: f.fakeForge.merged[p]})
		}
		return st, nil
	}
	upToDate, merge := f.IsUpToDateFn, f.SquashMergeFn
	f.IsUpToDateFn = func(ctx context.Context, o, r, base, head string) (bool, error) {
		if strings.HasPrefix(base, "sha") && strings.HasPrefix(head, "sha") {
			return holds[head] == base, nil
		}
		return upToDate(ctx, o, r, base, head)
	}
	f.SquashMergeFn = func(ctx context.Context, o, r string, n int64, head string) (string, error) {
		if at(n) >= 0 {
			return "", &forge.MergeRefusedError{Number: n, Status: 403, Message: syncStackRefusal}
		}
		return merge(ctx, o, r, n, head)
	}
	f.SquashMergeStackFn = func(ctx context.Context, o, r string, top int64, _ string) error {
		for _, n := range prs[:at(top)+1] {
			if !f.fakeForge.merged[n] {
				if _, err := merge(ctx, o, r, n, fmt.Sprintf("sha%d", n)); err != nil {
					return err
				}
			}
		}
		return nil
	}
	f.LastMergeResultFn = func(context.Context, string, string, int64) (*forge.MergeResult, error) {
		return &forge.MergeResult{Status: forge.MergeMerged}, nil
	}
}

func pass(t *testing.T, e *batch.Engine, ctx context.Context, b *pg.Batch) {
	t.Helper()
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
}

func mergedReads(f *squashFake) {
	f.GetPRFn = func(_ context.Context, _, _ string, n int64) (*forge.PR, error) {
		return &forge.PR{Number: n, State: "open", Merged: f.fakeForge.merged[n], HeadSHA: fmt.Sprintf("sha%d", n)}, nil
	}
}

func stackedSetup(t *testing.T, prs ...int64) (*batch.Engine, *squashFake, context.Context, *pg.Batch) {
	t.Helper()
	e, f, _, ctx := squashSetup(t, prs...)
	e.StackMergedPollInterval, e.StackMergedPollAttempts = 1, 3
	mergedReads(f)
	b, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	return e, f, ctx, b
}

// GAIA batch 274: two of its PRs became the bottom of a stack while CI ran.
// GitHub refused each, and each refusal cost the others a build.
func TestStackedWhileQueued_TheBottomOfAStackLandsWithTheBatch(t *testing.T) {
	e, f, ctx, b := stackedSetup(t, 10, 20, 30)
	stackDuringBatch(f, nil, 20, 40)

	pass(t, e, ctx, b)

	if !slices.Equal(f.merged, []int64{10, 20, 30}) {
		t.Fatalf("merged %v, want the whole batch in order and not #40", f.merged)
	}
	if b.State != pg.BatchStateDone || b.Builds != 1 || len(b.EjectedIds) != 0 {
		t.Fatalf("batch = %+v, want it done on its first build", b)
	}
	for _, n := range []int64{10, 20, 30, 40} {
		if cs := commentsTo(f.fakeForge, n); len(cs) != 0 {
			t.Fatalf("comments on #%d = %q", n, cs)
		}
	}
}

// Its branch grew from the PR below, so the build held both: both land.
func TestStackedWhileQueued_APRBelowThatWasTestedLandsToo(t *testing.T) {
	e, f, ctx, b := stackedSetup(t, 10, 20)
	stackDuringBatch(f, map[string]string{"sha20": "sha5"}, 5, 20)

	pass(t, e, ctx, b)

	if !slices.Equal(f.merged, []int64{10, 5, 20}) || b.Builds != 1 || b.State != pg.BatchStateDone {
		t.Fatalf("merged %v, batch %+v", f.merged, b)
	}
}

func TestStackedWhileQueued_NothingUntestedLands(t *testing.T) {
	for name, prs := range map[string][]int64{"in a batch": {10, 20, 30}, "alone": {20}} {
		t.Run(name, func(t *testing.T) {
			e, f, ctx, b := stackedSetup(t, prs...)
			stackDuringBatch(f, nil, 5, 20)

			pass(t, e, ctx, b)

			if len(f.merged) != 0 {
				t.Fatalf("merged %v; #5 was never tested, and the rest only with #20", f.merged)
			}
			cs := commentsTo(f.fakeForge, 20)
			if len(cs) != 1 || !strings.Contains(cs[0], "on top of #5") || !strings.Contains(cs[0], "gh stack rebase") {
				t.Fatalf("comments on #20 = %q", cs)
			}
			if len(b.CurrentIds) != len(prs)-1 {
				t.Fatalf("batch = %+v, want the others tested again", b)
			}
		})
	}
}

// Restacked and pushed while queued: it keeps its merge intent.
func TestStackedWhileQueued_APushedPRReentersByItself(t *testing.T) {
	e, f, ctx, b := stackedSetup(t, 10, 20)
	e.RequeueOnPush = true
	stackDuringBatch(f, nil, 5, 20)
	f.GetPRFn = func(_ context.Context, _, _ string, n int64) (*forge.PR, error) {
		head := fmt.Sprintf("sha%d", n)
		if n == 20 {
			head = "sha20b"
		}
		return &forge.PR{Number: n, State: "open", HeadSHA: head}, nil
	}

	pass(t, e, ctx, b)

	if cs := commentsTo(f.fakeForge, 20); len(cs) != 1 || !strings.Contains(cs[0], "New commits pushed") {
		t.Fatalf("comments on #20 = %q", cs)
	}
	if n := len(f.CallsTo("CancelAutoMerge")) + len(f.CallsTo("RemoveLabel")); n != 0 {
		t.Fatal("#20 lost its merge intent")
	}
}

// GitHub may still be merging when the wait ends. Until it is done nothing
// else lands and nobody leaves; then what is open is tested on what landed.
func TestStackedWhileQueued_ASlowMergeHoldsTheBatch(t *testing.T) {
	e, f, ctx, b := stackedSetup(t, 10, 20)
	stackDuringBatch(f, nil, 10, 40)
	finish := f.SquashMergeStackFn
	asked := 0
	f.SquashMergeStackFn = func(context.Context, string, string, int64, string) error { asked++; return nil }
	status := forge.MergePending
	f.LastMergeResultFn = func(context.Context, string, string, int64) (*forge.MergeResult, error) {
		return &forge.MergeResult{Status: status}, nil
	}

	pass(t, e, ctx, b)
	pass(t, e, ctx, b)
	if err := e.OnMemberRemoved(ctx, "main", b.ID, b.CurrentIds[0]); err == nil {
		t.Fatal("a member left while GitHub was merging the batch")
	}
	if asked != 1 || len(f.merged) != 0 || b.Builds != 1 || b.State != pg.BatchStateTesting {
		t.Fatalf("asked %d times, merged %v, batch %+v", asked, f.merged, b)
	}

	if err := finish(ctx, "", "", 10, "sha10"); err != nil {
		t.Fatal(err)
	}
	status = forge.MergeMerged
	pass(t, e, ctx, b)
	if b.Builds != 2 || !strings.Contains(b.BranchSha.String, "s(main0,#10)") || !strings.Contains(b.BranchSha.String, "sha20") {
		t.Fatalf("batch = %+v, want #20 tested on top of #10", b)
	}
}

func TestStackedWhileQueued_AFailedStackMergeIsExplained(t *testing.T) {
	e, f, ctx, b := stackedSetup(t, 10, 20)
	stackDuringBatch(f, nil, 10, 40)
	f.SquashMergeStackFn = func(context.Context, string, string, int64, string) error { return nil }
	f.LastMergeResultFn = func(context.Context, string, string, int64) (*forge.MergeResult, error) {
		return &forge.MergeResult{Status: forge.MergeFailed, Message: "Stack needs to be rebased"}, nil
	}

	pass(t, e, ctx, b)

	cs := commentsTo(f.fakeForge, 10)
	if len(cs) != 1 || !strings.Contains(cs[0], "Stack needs to be rebased") || strings.Contains(cs[0], "HTTP") {
		t.Fatalf("comments on #10 = %q", cs)
	}
	if b.Builds != 2 || len(b.CurrentIds) != 1 {
		t.Fatalf("batch = %+v, want #20 tested again", b)
	}
}

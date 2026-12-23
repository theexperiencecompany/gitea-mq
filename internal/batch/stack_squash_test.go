package batch_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/metrics"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// syncStackRefusal is GitHub's answer to PUT /pulls/{n}/merge on a stacked PR
// (live, GAIA batch 49).
const syncStackRefusal = "Merging stacked PRs via this endpoint is not supported. Use the asynchronous merge endpoint instead."

// stackSquashSetup queues the top #30 of the stack #28 <- #29 <- #30 in
// squash-each mode. Like GitHub, the fake refuses the sync merge endpoint for
// stack members and lands the whole stack, one squash commit per member,
// through the async stack merge.
func stackSquashSetup(t *testing.T) (*batch.Engine, *squashFake, *[][]forge.Pick, context.Context) {
	t.Helper()
	e, f, builds, ctx := squashSetup(t, 30)
	stackFor(f.fakeForge, 30)
	e.StackMergedPollInterval, e.StackMergedPollAttempts = 1, 3
	f.GetPRFn = func(_ context.Context, _, _ string, n int64) (*forge.PR, error) {
		return &forge.PR{
			Number: n, Title: fmt.Sprintf("feat: pr %d", n), State: "open", Merged: f.fakeForge.merged[n],
			HeadSHA: fmt.Sprintf("sha%d", n),
		}, nil
	}
	f.SquashMergeFn = func(_ context.Context, _, _ string, n int64, _ string) (string, error) {
		return "", &forge.MergeRefusedError{Number: n, Status: 403, Message: syncStackRefusal}
	}
	f.SquashMergeStackFn = func(_ context.Context, _, _ string, top int64, head string) error {
		if top != 30 || head != "sha30" {
			return fmt.Errorf("stack merge of #%d at %s", top, head)
		}
		if f.refuse[top] != nil {
			return nil // accepted; the async result reports the failure
		}
		for _, n := range []int64{28, 29, 30} {
			f.fakeForge.merged[n] = true
			f.merged = append(f.merged, n)
			f.target = fmt.Sprintf("s(%s,#%d)", f.target, n)
		}
		return nil
	}
	f.LastMergeResultFn = func(context.Context, string, string, int64) (*forge.MergeResult, error) {
		if err := f.refuse[30]; err != nil {
			return &forge.MergeResult{Status: forge.MergeFailed, Message: err.Error()}, nil
		}
		return &forge.MergeResult{Status: forge.MergeMerged}, nil
	}
	return e, f, builds, ctx
}

// GitHub's stack merge with squash gives one commit per member and marks every
// member merged (seen live on #2312-#2319); the batch tests that same replay.
func TestSquashEach_StackLandsAsOneAsyncSquashMerge(t *testing.T) {
	e, f, builds, ctx := stackSquashSetup(t)

	b, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if len(*builds) != 1 {
		t.Fatalf("stack not built by the linear replay: %d builds", len(*builds))
	}
	picks := (*builds)[0]
	if !slices.Equal(pickNumbers(picks), []int64{28, 29, 30}) || picks[1].Since != "sha28" || picks[2].Since != "sha29" {
		t.Fatalf("stack picks = %+v, want one per member, each from the member below", picks)
	}
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}

	if n := len(f.CallsTo("SquashMergeStack")); n != 1 {
		t.Fatalf("async stack merges = %d, want one", n)
	}
	if n := len(f.CallsTo("SquashMerge")) + len(f.CallsTo("FastForward")) + len(f.CallsTo("MergePR")); n != 0 {
		t.Fatalf("sync merge, fast-forward or plain stack merge used %d times", n)
	}
	if !slices.Equal(f.merged, []int64{28, 29, 30}) {
		t.Fatalf("merged = %v", f.merged)
	}
	if n := len(f.CallsTo("Comment")); n != 0 {
		t.Fatalf("Comment called %d times: the tree check failed or something was ejected", n)
	}
	if b.State != pg.BatchStateDone || len(b.LandedIds) != 1 {
		t.Fatalf("batch = %+v", b)
	}
}

// A stack the forge will not merge is ejected with its message, and never
// fast-forwarded: that would land it as raw commits with the members closed.
func TestSquashEach_FailedStackMergeEjectsWithoutAFallback(t *testing.T) {
	e, f, _, ctx := stackSquashSetup(t)
	f.refuse[30] = fmt.Errorf("Repository rule violations found: A conversation must be resolved")
	before := dequeued(t, metrics.ReasonNotLanded)

	b, _ := e.FormAndBuild(ctx, "main")
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}

	if len(f.merged) != 0 || f.target != "main0" {
		t.Fatalf("merged %v, target %q: something landed", f.merged, f.target)
	}
	if n := len(f.CallsTo("FastForward")) + len(f.CallsTo("SquashMerge")); n != 0 {
		t.Fatalf("fell back to another landing %d times", n)
	}
	cs := commentsTo(f.fakeForge, 30)
	if len(cs) != 1 || !strings.Contains(cs[0], "A conversation must be resolved") {
		t.Fatalf("comments on #30 = %q", cs)
	}
	if b.State != pg.BatchStateDone {
		t.Fatalf("batch = %+v", b)
	}
	if got := dequeued(t, metrics.ReasonNotLanded) - before; got != 1 {
		t.Fatalf("not_landed = %v, want 1", got)
	}
}

// A push to the top of a stack is a push, not a refused merge: it keeps its
// merge intent, whether GitHub notices at the request or while merging.
func TestSquashEach_PushedStackRequeues(t *testing.T) {
	for _, when := range []string{"at the request", "while merging"} {
		t.Run(when, func(t *testing.T) {
			e, f, _, ctx := stackSquashSetup(t)
			e.RequeueOnPush = true
			if when == "while merging" {
				f.refuse[30] = fmt.Errorf("Head branch was modified")
			} else {
				f.SquashMergeStackFn = func(context.Context, string, string, int64, string) error {
					return &forge.MergeRefusedError{Number: 30, Status: 409, Message: "Head branch was modified"}
				}
			}
			b, _ := e.FormAndBuild(ctx, "main")
			getPR := f.GetPRFn
			f.GetPRFn = func(ctx context.Context, o, r string, n int64) (*forge.PR, error) {
				pr, err := getPR(ctx, o, r, n)
				if err == nil && n == 30 {
					pr.HeadSHA = "sha30b"
				}
				return pr, err
			}
			if err := e.HandlePass(ctx, b); err != nil {
				t.Fatal(err)
			}
			if n := len(f.CallsTo("CancelAutoMerge")) + len(f.CallsTo("RemoveLabel")); n != 0 {
				t.Fatal("the pushed stack lost its merge intent")
			}
			if cs := commentsTo(f.fakeForge, 30); len(cs) != 1 || !strings.Contains(cs[0], "New commits pushed") {
				t.Fatalf("comments on #30 = %q", cs)
			}
			if ent, _ := e.Queue.GetEntry(ctx, e.RepoID, 30); ent != nil {
				t.Fatal("the old commit is still queued")
			}
			if b.State != pg.BatchStateDone {
				t.Fatalf("batch = %+v", b)
			}
		})
	}
}

// Something else changed main while the stack merged: every member is told.
func TestSquashEach_StackTreeMismatchIsReported(t *testing.T) {
	e, f, _, ctx := stackSquashSetup(t)
	merge := f.SquashMergeStackFn
	f.SquashMergeStackFn = func(ctx context.Context, o, r string, top int64, head string) error {
		f.target = fmt.Sprintf("p(%s,push)", f.target)
		return merge(ctx, o, r, top, head)
	}
	before := mismatches(t)

	b, _ := e.FormAndBuild(ctx, "main")
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int64{28, 29, 30} {
		if cs := commentsTo(f.fakeForge, n); len(cs) != 1 || !strings.Contains(cs[0], "differs from the tested") {
			t.Fatalf("comments on #%d = %q", n, cs)
		}
	}
	if got := mismatches(t) - before; got != 1 {
		t.Fatalf("tree mismatches = %v, want 1", got)
	}
}

package batch_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/queue"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// hostageSetup reproduces GAIA batch 49 in squash-each mode with two batches
// in flight: the stack top #62 (stack #60 <- #61 <- #62) is queued first,
// then its lower member #61 and the plain #64; #65 and #66 arrive later.
func hostageSetup(t *testing.T) (*batch.Engine, *squashFake, *queue.Service, context.Context) {
	t.Helper()
	e, f, _, ctx := squashSetup(t, 62, 61, 64)
	svc := e.Queue
	e.BatchMax, e.Parallel = 3, 2
	stackFor(f.fakeForge, 62)
	e.StackMergedPollInterval, e.StackMergedPollAttempts = 1, 3
	f.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) {
		return []string{"ci"}, nil
	}
	// GitHub's async stack merge: one squash commit per member, bottom-up.
	f.SquashMergeStackFn = func(context.Context, string, string, int64, string) error {
		for _, n := range []int64{60, 61, 62} {
			f.fakeForge.merged[n] = true
			f.merged = append(f.merged, n)
			f.target = fmt.Sprintf("s(%s,#%d)", f.target, n)
		}
		return nil
	}
	f.LastMergeResultFn = func(context.Context, string, string, int64) (*forge.MergeResult, error) {
		return &forge.MergeResult{Status: forge.MergeMerged}, nil
	}
	return e, f, svc, ctx
}

func entry(t *testing.T, svc *queue.Service, ctx context.Context, repoID, n int64) *pg.QueueEntry {
	t.Helper()
	ent, err := svc.GetEntry(ctx, repoID, n)
	if err != nil {
		t.Fatal(err)
	}
	return ent
}

// Production, GAIA batch 49: the stack tested alone with #64 pended onto it,
// and #65/#66 waited 25 minutes with no batch on top.
func TestStackBatchHoldsNoPlainPRHostage(t *testing.T) {
	e, _, svc, ctx := hostageSetup(t)

	stack, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	ent62, ent61 := entry(t, svc, ctx, e.RepoID, 62), entry(t, svc, ctx, e.RepoID, 61)
	if !slices.Equal(stack.CurrentIds, []int64{ent62.ID}) {
		t.Fatalf("stack batch current = %v, want only the stack top", stack.CurrentIds)
	}
	if p := string(stack.Pending); p != "[["+itoa64(ent61.ID)+"]]" {
		t.Fatalf("pending = %s, want only the stack's own lower member #61", p)
	}
	ent64 := entry(t, svc, ctx, e.RepoID, 64)
	if ent64.State != pg.EntryStateQueued || ent64.ActiveBatchID.Valid || ent64.MergeBranchSha.Valid {
		t.Fatalf("#64 = %+v, want it back in the queue", ent64)
	}

	for _, n := range []int64{65, 66} {
		if _, err := svc.Enqueue(ctx, e.RepoID, n, "sha"+itoa64(n), "main", false, "dev", "feat: pr"); err != nil {
			t.Fatal(err)
		}
	}
	follower, err := e.FormAndBuild(ctx, "main")
	if err != nil || follower == nil {
		t.Fatalf("no follower formed on the stack batch: %+v, %v", follower, err)
	}
	var nums []int64
	for _, id := range follower.CurrentIds {
		ents, _ := svc.GetEntriesByIDs(ctx, []int64{id})
		nums = append(nums, ents[0].PrNumber)
	}
	if !slices.Equal(nums, []int64{64, 65, 66}) || follower.BaseBatchID.Int64 != stack.ID {
		t.Fatalf("follower = %v on %d, want #64, #65, #66 on the stack batch", nums, follower.BaseBatchID.Int64)
	}
}

// The stack's lower member pended on it lands with the stack and is never
// built again on its own.
func TestStackLandingTakesItsPendingLowerMember(t *testing.T) {
	e, f, svc, ctx := hostageSetup(t)
	stack, _ := e.FormAndBuild(ctx, "main")
	ent61 := entry(t, svc, ctx, e.RepoID, 61)

	if err := e.HandlePass(ctx, stack); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.merged, []int64{60, 61, 62}) {
		t.Fatalf("merges = %v", f.merged)
	}
	if got := entry(t, svc, ctx, e.RepoID, 61); got != nil {
		t.Fatalf("#61 still queued after the stack merged it: %+v", got)
	}
	b, _ := svc.GetBatch(ctx, stack.ID)
	if !slices.Contains(b.LandedIds, ent61.ID) || len(b.CurrentIds) != 0 {
		t.Fatalf("stack batch = %+v, want #61 landed with it", b)
	}
	if n := len(f.CallsTo("Comment")); n != 0 {
		t.Fatalf("Comment called %d times", n)
	}
}

// If the stack fails, its lower member is not stranded: it is tested next.
func TestStackFailureTestsItsPendingLowerMember(t *testing.T) {
	e, _, svc, ctx := hostageSetup(t)
	stack, _ := e.FormAndBuild(ctx, "main")
	ent61 := entry(t, svc, ctx, e.RepoID, 61)

	if err := e.HandleFail(ctx, stack, "ci", ""); err != nil {
		t.Fatal(err)
	}
	b, _ := svc.GetBatch(ctx, stack.ID)
	if b.State != pg.BatchStateTesting || !slices.Equal(b.CurrentIds, []int64{ent61.ID}) {
		t.Fatalf("stack batch after the failure = %+v, want #61 tested next", b)
	}
	if got := entry(t, svc, ctx, e.RepoID, 61); got == nil || got.MergeBranchSha.String != b.BranchSha.String {
		t.Fatalf("#61 = %+v, not routed to its build", got)
	}
}

func itoa64(n int64) string {
	return forge.Dependency{Number: n}.Ref("", "")[1:]
}

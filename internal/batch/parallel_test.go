package batch_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/queue"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// parallelSetup queues the PRs one per batch with two batches in flight and
// "ci" as the only required check.
func parallelSetup(t *testing.T, batchMax int, prs ...int64) (*batch.Engine, *fakeForge, *queue.Service, context.Context) {
	t.Helper()
	e, f, svc, ctx := setup(t, prs...)
	e.BatchMax, e.Parallel = batchMax, 2
	f.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) {
		return []string{"ci"}, nil
	}
	f.IsUpToDateFn = func(_ context.Context, _, _, base, head string) (bool, error) {
		return strings.Contains(head, f.tipOf(base)), nil
	}
	return e, f, svc, ctx
}

// ci reports the required check for PR n's batch build.
func ci(t *testing.T, e *batch.Engine, svc *queue.Service, ctx context.Context, n int64, state pg.CheckState) {
	t.Helper()
	ent, err := svc.GetEntry(ctx, e.RepoID, n)
	if err != nil || ent == nil {
		t.Fatalf("entry #%d: %v", n, err)
	}
	if err := e.HandleCheck(ctx, ent, "ci", forge.Check{State: state}); err != nil {
		t.Fatal(err)
	}
}

func liveBatches(t *testing.T, e *batch.Engine, svc *queue.Service, ctx context.Context) []pg.Batch {
	t.Helper()
	lives, err := svc.ListLiveBatchesForBranch(ctx, e.RepoID, "main")
	if err != nil {
		t.Fatal(err)
	}
	return lives
}

// formTwo forms batch N on main and batch N+1 on N's tested tip.
func formTwo(t *testing.T, e *batch.Engine, ctx context.Context) (*pg.Batch, *pg.Batch) {
	t.Helper()
	first, err := e.FormAndBuild(ctx, "main")
	if err != nil || first == nil {
		t.Fatalf("first batch: %+v, %v", first, err)
	}
	second, err := e.FormAndBuild(ctx, "main")
	if err != nil || second == nil {
		t.Fatalf("second batch: %+v, %v", second, err)
	}
	return first, second
}

func TestParallel_FollowerIsBuiltOnTheTestedTip(t *testing.T) {
	e, _, _, ctx := parallelSetup(t, 1, 10, 20)
	first, second := formTwo(t, e, ctx)
	if first.BranchSha.String != "m(main0,sha10)" {
		t.Fatalf("first = %q", first.BranchSha.String)
	}
	if second.BranchSha.String != "m(m(main0,sha10),sha20)" || second.BaseSha.String != first.BranchSha.String ||
		second.BaseBatchID.Int64 != first.ID || second.State != pg.BatchStateTesting {
		t.Fatalf("second = %+v, want it built on the first batch's tip", second)
	}
}

// A follower that turns green first waits; once the batch under it lands
// exactly as tested, it lands without being rebuilt.
func TestParallel_FollowerLandsAfterItsPredecessor(t *testing.T) {
	e, f, svc, ctx := parallelSetup(t, 1, 10, 20)
	f.merged[10], f.merged[20] = true, true
	_, second := formTwo(t, e, ctx)

	ci(t, e, svc, ctx, 20, pg.CheckStateSuccess)
	if f.target != "main0" {
		t.Fatalf("target = %q: the follower landed before the batch under it", f.target)
	}
	ci(t, e, svc, ctx, 10, pg.CheckStateSuccess)

	if f.target != second.BranchSha.String {
		t.Fatalf("target = %q, want the follower's tested tip %q", f.target, second.BranchSha.String)
	}
	if lives := liveBatches(t, e, svc, ctx); len(lives) != 0 {
		t.Fatalf("live batches left: %+v", lives)
	}
	if n := len(f.CallsTo("CancelRuns")); n != 0 {
		t.Fatalf("CancelRuns called %d times on a clean run", n)
	}
}

// The follower's own red result is not trusted while the batch under it is
// undecided: that batch's culprit is in the follower too.
func TestParallel_PredecessorFailsFollowerIsRebuiltOnMain(t *testing.T) {
	e, f, svc, ctx := parallelSetup(t, 1, 10, 20)
	_, second := formTwo(t, e, ctx)
	old := second.BranchSha.String

	ci(t, e, svc, ctx, 20, pg.CheckStateFailure)
	if cs := commentsTo(f, 20); len(cs) != 0 {
		t.Fatalf("#20 ejected for its predecessor's failure: %q", cs)
	}
	ci(t, e, svc, ctx, 10, pg.CheckStateFailure)

	lives := liveBatches(t, e, svc, ctx)
	if len(lives) != 1 || lives[0].ID != second.ID {
		t.Fatalf("live batches = %+v", lives)
	}
	b := lives[0]
	if b.BranchSha.String != "m(main0,sha20)" || b.BaseBatchID.Valid || b.State != pg.BatchStateTesting {
		t.Fatalf("follower = %+v, want it rebuilt on main without #10", b)
	}
	cancels := f.CallsTo("CancelRuns")
	if len(cancels) == 0 || cancels[len(cancels)-1].Args[3] != old {
		t.Fatalf("CancelRuns = %+v, want the follower's stale build cancelled", cancels)
	}
	if ent, _ := svc.GetEntry(ctx, e.RepoID, 20); ent.MergeBranchSha.String != b.BranchSha.String {
		t.Fatalf("#20 routed to %q", ent.MergeBranchSha.String)
	}
}

// Batch N bisects, lands its left half and ejects its culprit: the follower
// follows each rebuild of N and ends on what main really became.
func TestParallel_PartialLandingRebuildsTheFollower(t *testing.T) {
	e, f, svc, ctx := parallelSetup(t, 2, 10, 30, 20)
	f.merged[10], f.merged[20] = true, true
	first, second := formTwo(t, e, ctx)
	if len(first.CurrentIds) != 2 || len(second.CurrentIds) != 1 {
		t.Fatalf("batches = %+v / %+v", first, second)
	}

	ci(t, e, svc, ctx, 10, pg.CheckStateFailure) // [10,30] red -> [10]
	if s := liveBatches(t, e, svc, ctx)[1]; s.BranchSha.String != "m(m(main0,sha10),sha20)" {
		t.Fatalf("follower not rebuilt on the surviving half: %q", s.BranchSha.String)
	}
	ci(t, e, svc, ctx, 10, pg.CheckStateSuccess) // [10] lands, [30] rebuilt
	if s := liveBatches(t, e, svc, ctx)[1]; s.BranchSha.String != "m(m(m(main0,sha10),sha30),sha20)" {
		t.Fatalf("follower not rebuilt on #30: %q", s.BranchSha.String)
	}
	ci(t, e, svc, ctx, 30, pg.CheckStateFailure) // [30] ejected, N done

	lives := liveBatches(t, e, svc, ctx)
	if len(lives) != 1 || lives[0].BranchSha.String != "m(m(main0,sha10),sha20)" || lives[0].BaseBatchID.Valid {
		t.Fatalf("follower = %+v, want it rebuilt on main as landed", lives)
	}
	ci(t, e, svc, ctx, 20, pg.CheckStateSuccess)
	if f.target != "m(m(main0,sha10),sha20)" {
		t.Fatalf("target = %q", f.target)
	}
}

// A restart finds two live batches; one whose predecessor finished before the
// crash is promoted and lands on its recorded green result.
func TestParallel_RestartWithTwoLiveBatches(t *testing.T) {
	e, f, svc, ctx := parallelSetup(t, 1, 10, 20)
	f.merged[10], f.merged[20] = true, true
	first, second := formTwo(t, e, ctx)
	ci(t, e, svc, ctx, 20, pg.CheckStateSuccess)

	// A fresh engine over the same database and forge, as after a restart.
	restarted := &batch.Engine{
		Forge: e.Forge, Queue: e.Queue, Owner: e.Owner, Repo: e.Repo, RepoID: e.RepoID,
		BatchMax: e.BatchMax, Parallel: e.Parallel, MergedPollInterval: 1, MergedPollAttempts: 1,
	}
	if err := restarted.ReconcileLive(ctx); err != nil {
		t.Fatal(err)
	}
	if lives := liveBatches(t, e, svc, ctx); len(lives) != 2 {
		t.Fatalf("live batches after restart = %+v", lives)
	}
	for n, sha := range map[int64]string{10: first.BranchSha.String, 20: second.BranchSha.String} {
		if ent, _ := svc.GetEntry(ctx, e.RepoID, n); ent.MergeBranchSha.String != sha {
			t.Fatalf("#%d routed to %q, want %q", n, ent.MergeBranchSha.String, sha)
		}
	}

	// The first batch landed, then the process died before promoting.
	f.target = first.BranchSha.String
	first.State, first.CurrentIds, first.LandedIds = pg.BatchStateDone, nil, first.MemberIds
	if err := svc.SaveBatch(ctx, first, first.MemberIds...); err != nil {
		t.Fatal(err)
	}
	if err := restarted.ReconcileLive(ctx); err != nil {
		t.Fatal(err)
	}
	if f.target != second.BranchSha.String {
		t.Fatalf("target = %q, want the promoted follower landed", f.target)
	}
}

func TestParallel_OneMeansOneBatchAtATime(t *testing.T) {
	e, _, svc, ctx := parallelSetup(t, 1, 10, 20)
	e.Parallel = 1
	if b, err := e.FormAndBuild(ctx, "main"); err != nil || b == nil {
		t.Fatalf("first: %+v, %v", b, err)
	}
	if b, err := e.FormAndBuild(ctx, "main"); err != nil || b != nil {
		t.Fatalf("second batch formed with parallel=1: %+v, %v", b, err)
	}
	if lives := liveBatches(t, e, svc, ctx); len(lives) != 1 {
		t.Fatalf("live batches = %d", len(lives))
	}
}

func TestParallel_NoFollowerOnAStack(t *testing.T) {
	e, f, svc, ctx := parallelSetup(t, 1, 10, 20)
	stackFor(f, 10)
	formed, err := e.FormAndBuild(ctx, "main")
	if err != nil || formed == nil {
		t.Fatal(err)
	}
	if b, err := e.FormAndBuild(ctx, "main"); err != nil || b != nil {
		t.Fatalf("follower formed on a stack: %+v, %v", b, err)
	}
	if lives := liveBatches(t, e, svc, ctx); len(lives) != 1 {
		t.Fatalf("live batches = %d", len(lives))
	}
}

// Late joiners join the newest batch, never one that has a batch on top.
func TestParallel_LateJoinTargetsTheNewestBatch(t *testing.T) {
	e, _, svc, ctx := parallelSetup(t, 1, 10, 20)
	e.BatchMax, e.JoinWindow = 3, 1<<40
	first, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if len(first.CurrentIds) != 2 {
		t.Fatalf("first = %+v", first)
	}
	e.BatchMax = 1
	if _, err := svc.Enqueue(ctx, e.RepoID, 30, "sha30", "main", false, "", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Enqueue(ctx, e.RepoID, 40, "sha40", "main", false, "", ""); err != nil {
		t.Fatal(err)
	}
	second, err := e.FormAndBuild(ctx, "main")
	if err != nil || second == nil {
		t.Fatal(err)
	}
	e.BatchMax = 3
	if err := e.JoinLate(ctx, "main"); err != nil {
		t.Fatal(err)
	}
	lives := liveBatches(t, e, svc, ctx)
	if len(lives[0].MemberIds) != 2 || len(lives[1].MemberIds) != 2 {
		t.Fatalf("members = %v / %v, want #40 joined the newest batch", lives[0].MemberIds, lives[1].MemberIds)
	}
	if want := fmt.Sprintf("m(m(%s,sha30),sha40)", lives[0].BranchSha.String); lives[1].BranchSha.String != want {
		t.Fatalf("newest batch = %q, want %q", lives[1].BranchSha.String, want)
	}
}

// In squash-each mode main never equals the tested tip; the follower is
// valid when main's tree equals the tree it was built on.
func TestParallel_SquashEachPromotesOnEqualTrees(t *testing.T) {
	e, f, svc, ctx := parallelSetup(t, 1, 10, 20)
	e.SquashEach = true
	linearBuilds(f)
	sq := &squashFake{fakeForge: f, refuse: map[int64]error{}}
	f.SquashMergeFn = func(_ context.Context, _, _ string, n int64, _ string) (string, error) {
		f.merged[n] = true
		sq.merged = append(sq.merged, n)
		f.target = fmt.Sprintf("s(%s,#%d)", f.target, n)
		return f.target, nil
	}
	f.CommitTreeFn = func(_ context.Context, _, _, sha string) (string, error) { return fakeTree(sha), nil }
	_, second := formTwo(t, e, ctx)
	if second.BranchSha.String != "l(l(main0,sha10),sha20)" {
		t.Fatalf("follower = %q", second.BranchSha.String)
	}

	ci(t, e, svc, ctx, 20, pg.CheckStateSuccess)
	ci(t, e, svc, ctx, 10, pg.CheckStateSuccess)

	if f.target != "s(s(main0,#10),#20)" || len(sq.merged) != 2 {
		t.Fatalf("target = %q, merged %v", f.target, sq.merged)
	}
	if n := len(f.CallsTo("BuildLinear")); n != 2 {
		t.Fatalf("BuildLinear called %d times, want no rebuild", n)
	}
}

package batch_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/queue"
	"github.com/Mic92/gitea-mq/internal/store/pg"
	"github.com/Mic92/gitea-mq/internal/testutil"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// failQuery fails the next run of one named query, as a dropped connection
// would.
type failQuery struct{ name string }

func (f *failQuery) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if f.name != "" && strings.HasPrefix(q.SQL, "-- name: "+f.name+" ") {
		f.name = ""
		ctx, cancel := context.WithCancel(ctx)
		cancel()
		return ctx
	}
	return ctx
}

func (f *failQuery) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// failing replaces e's queue service by one whose queries can fail.
func failing(t *testing.T, e *batch.Engine, prs ...int64) (*queue.Service, *failQuery) {
	t.Helper()
	tr := &failQuery{}
	cfg := testutil.TestDB(t).Config().Copy()
	cfg.ConnConfig.Tracer = tr
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	svc := queue.NewService(pool)
	repo, err := svc.GetOrCreateRepo(t.Context(), "github", "org", "app")
	if err != nil {
		t.Fatal(err)
	}
	e.Queue, e.RepoID = svc, repo.ID
	enqueue(t, e, prs...)
	return svc, tr
}

func enqueue(t *testing.T, e *batch.Engine, prs ...int64) {
	t.Helper()
	for _, n := range prs {
		if _, err := e.Queue.Enqueue(t.Context(), e.RepoID, n, shaOf(n), "main", false, "dev", "feat"); err != nil {
			t.Fatal(err)
		}
	}
}

func shaOf(n int64) string { return "sha" + string(rune('0'+n/10)) + "0" }

func entryOf(t *testing.T, e *batch.Engine, n int64) *pg.QueueEntry {
	t.Helper()
	ent, err := e.Queue.GetEntry(t.Context(), e.RepoID, n)
	if err != nil || ent == nil {
		t.Fatalf("entry #%d: %v", n, err)
	}
	return ent
}

func TestRebuild_KeepsNoResultOfTheReplacedBuild(t *testing.T) {
	e, f, _, ctx := squashSetup(t)
	_, db := failing(t, e, 10, 20)
	f.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) { return []string{"ci", "title"}, nil }
	b, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	green := forge.Check{State: pg.CheckStateSuccess}
	if err := e.HandleCheck(ctx, entryOf(t, e, 10), "ci", green); err != nil {
		t.Fatal(err)
	}

	db.name = "ClearCheckStatuses"
	_ = e.OnMemberRemoved(ctx, "main", b.ID, entryOf(t, e, 20).ID)
	_ = e.HandleCheck(ctx, entryOf(t, e, 10), "title", green)

	if len(f.merged) != 0 {
		t.Fatalf("landed %v although \"ci\" never ran on the build without #20", f.merged)
	}
}

func TestJoinLate_CrashBeforeTheRebuildLandsNoUntestedPR(t *testing.T) {
	e, f, builds, ctx := squashSetup(t, 10)
	e.JoinWindow = time.Hour
	if _, err := e.FormAndBuild(ctx, "main"); err != nil {
		t.Fatal(err)
	}
	enqueue(t, e, 20)

	// The process dies while telling GitHub that #20 joined.
	f.SetMQStatusFn = func(context.Context, string, string, string, forge.MQStatus) error { panic("killed") }
	func() {
		defer func() { _ = recover() }()
		_ = e.JoinLate(ctx, "main")
	}()
	f.SetMQStatusFn = nil
	restarted := &batch.Engine{
		Forge: e.Forge, Queue: e.Queue, Owner: e.Owner, Repo: e.Repo, RepoID: e.RepoID, BatchMax: e.BatchMax, SquashEach: true,
	}
	tested := func(n int64) bool { return slices.Contains(pickNumbers((*builds)[len(*builds)-1]), n) }
	if err := restarted.ReconcileLive(ctx); err != nil {
		t.Fatal(err)
	}
	withJoiner := tested(20)
	if err := restarted.HandleCheck(ctx, entryOf(t, e, 10), "ci", forge.Check{State: pg.CheckStateSuccess}); err != nil {
		t.Fatal(err)
	}

	if slices.Contains(f.merged, 20) && !withJoiner {
		t.Fatalf("landed %v; no build ever held #20", f.merged)
	}
}

func TestSquashEach_FailedReadAfterLandingDoesNotStopTheQueue(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10)
	b, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	f.BranchSHAFn = func(context.Context, string, string, string) (string, error) {
		return "", errors.New("502 Bad Gateway")
	}
	_ = e.HandlePass(ctx, b)
	f.BranchSHAFn = func(context.Context, string, string, string) (string, error) { return f.target, nil }
	if !slices.Equal(f.merged, []int64{10}) {
		t.Fatalf("merged = %v", f.merged)
	}

	enqueue(t, e, 20)
	restarted := &batch.Engine{
		Forge: e.Forge, Queue: e.Queue, Owner: e.Owner, Repo: e.Repo, RepoID: e.RepoID, BatchMax: e.BatchMax, SquashEach: true, Parallel: 2,
	}
	if err := restarted.ReconcileLive(ctx); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := restarted.FormAndBuild(ctx, "main"); err != nil {
			t.Fatal(err)
		}
	}
	if ent := entryOf(t, e, 20); ent.State != pg.EntryStateTesting {
		t.Fatalf("#20 is still %q after three polls and a restart: the queue is stuck behind batch #%d", ent.State, b.ID)
	}
}

func TestParallel_FollowerOfAFailedBatchIsNotJudgedBeforeItIsPromoted(t *testing.T) {
	e, f, _, ctx := squashSetup(t)
	svc, db := failing(t, e, 10, 20)
	e.BatchMax, e.Parallel = 1, 2
	_, second := formTwo(t, e, ctx)
	red := forge.Check{State: pg.CheckStateFailure}

	// #10 breaks CI. Its batch ends, but promoting the one on top fails.
	db.name = "ListLiveBatchesForBranch"
	if err := e.HandleCheck(ctx, entryOf(t, e, 10), "ci", red); err != nil {
		t.Fatal(err)
	}
	if db.name != "" {
		t.Fatal("the promotion did not fail")
	}
	// #20 was tested on top of #10, so its build is red too.
	if err := e.HandleCheck(ctx, entryOf(t, e, 20), "ci", red); err != nil {
		t.Fatal(err)
	}

	if cs := commentsTo(f.fakeForge, 20); len(cs) != 0 {
		t.Fatalf("#20 was ejected for what #10 broke: %q", cs)
	}
	if _, err := e.FormAndBuild(ctx, "main"); err != nil {
		t.Fatal(err)
	}
	b, err := svc.GetBatch(ctx, second.ID)
	if err != nil || b.BaseBatchID.Valid || b.BranchSha.String != "l(main0,sha20)" {
		t.Fatalf("follower = %+v, %v; want it rebuilt on main without #10", b, err)
	}
}

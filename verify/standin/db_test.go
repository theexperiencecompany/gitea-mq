package standin_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/Mic92/gitea-mq/internal/queue"
	"github.com/Mic92/gitea-mq/internal/store/pg"
	"github.com/Mic92/gitea-mq/internal/testutil"
	"github.com/Mic92/gitea-mq/verify/standin"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestMain(m *testing.M) { os.Exit(testutil.RunWithPostgres(m)) }

const (
	branch  = "main"
	prs     = 4
	seeds   = 25
	opsEach = 40
)

// world is one database behind the queue's own service. Rows are named by the
// order they were created in, since Postgres skips ids on a failed insert.
type world struct {
	svc     *queue.Service
	repo    int64
	entries []int64
	batches []int64
}

func (w *world) entry(id int64) string { return fmt.Sprintf("e%d", slices.Index(w.entries, id)) }
func (w *world) batch(id int64) string { return fmt.Sprintf("b%d", slices.Index(w.batches, id)) }

func (w *world) showIDs(ids []int64) string {
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = w.entry(id)
	}
	return "[" + strings.Join(names, " ") + "]"
}

func (w *world) showEntries(es []pg.QueueEntry) string {
	var out []string
	for i := range es {
		e := &es[i]
		on := "-"
		if e.ActiveBatchID.Valid {
			on = w.batch(e.ActiveBatchID.Int64)
		}
		out = append(out, fmt.Sprintf("%s:#%d@%s %s prio=%v on=%s %v %v testing=%v", w.entry(e.ID), e.PrNumber, e.PrHeadSha, e.State,
			e.Priority, on, e.MergeBranchName, e.MergeBranchSha, e.TestingStartedAt.Valid))
	}
	return strings.Join(out, " | ")
}

func (w *world) showBatch(b *pg.Batch) string {
	// A finished batch and a missing one are the same to every caller.
	if b == nil || b.State != pg.BatchStateForming && b.State != pg.BatchStateTesting {
		return "none"
	}
	base := "-"
	if b.BaseBatchID.Valid {
		base = w.batch(b.BaseBatchID.Int64)
	}
	return fmt.Sprintf("%s %s members=%s current=%s pending=%s landed=%s ejected=%s %v %v builds=%d ff=%d base=%s", w.batch(b.ID), b.State,
		w.showIDs(b.MemberIds), w.showIDs(b.CurrentIds), b.Pending, w.showIDs(b.LandedIds), w.showIDs(b.EjectedIds), b.BranchName, b.BranchSha,
		b.Builds, b.FfRetries, base)
}

func (w *world) showBatches(bs []pg.Batch, err error) string {
	out := errText(err)
	for i := range bs {
		out += " / " + w.showBatch(&bs[i])
	}
	return out
}

func errText(err error) string {
	switch {
	case err == nil:
		return "ok"
	case strings.Contains(err.Error(), "ux_batches_live"):
		return "duplicate live batch"
	}
	return err.Error()
}

// step performs the random operation r describes and returns all it answered.
func (w *world) step(ctx context.Context, r *rand.Rand) (name, answer string) {
	n := 1 + r.Int64N(prs)
	pick := func() []int64 {
		var ids []int64
		for _, id := range w.entries {
			if r.IntN(2) == 0 {
				ids = append(ids, id)
			}
		}
		return ids
	}
	liveBatch := func() *pg.Batch {
		bs, err := w.svc.ListLiveBatchesForBranch(ctx, w.repo, branch)
		k := r.IntN(8)
		if err != nil || len(bs) == 0 {
			return nil
		}
		return &bs[k%len(bs)]
	}
	switch op := r.IntN(13); op {
	case 0, 1:
		head, prio := fmt.Sprintf("h%d", r.IntN(3)), r.IntN(4) == 0
		res, err := w.svc.Enqueue(ctx, w.repo, n, head, branch, prio, "dev", "t")
		if err != nil {
			return "enqueue", err.Error()
		}
		if res.IsNew {
			w.entries = append(w.entries, res.Entry.ID)
		}
		return "enqueue", fmt.Sprintf("%d %v %s", res.Position, res.IsNew, w.showEntries([]pg.QueueEntry{res.Entry}))
	case 2:
		return "dequeue", errText(w.svc.Dequeue(ctx, w.repo, n))
	case 3, 4:
		on, limit := int64(0), r.IntN(3)
		if b := liveBatch(); b != nil && r.IntN(3) > 0 {
			on = b.ID
		}
		b, err := w.svc.FormBatchOn(ctx, w.repo, branch, limit, on)
		if b != nil {
			w.batches = append(w.batches, b.ID)
		}
		return "form", errText(err) + w.showBatch(b)
	case 5:
		b := liveBatch()
		queued, err := w.svc.QueuedHead(ctx, w.repo, branch, 1+r.IntN(2))
		if b == nil || err != nil || len(queued) == 0 {
			return "join", "nothing"
		}
		ids := make([]int64, len(queued))
		for i := range queued {
			ids[i] = queued[i].ID
		}
		err = w.svc.JoinBatch(ctx, b, ids)
		return "join", errText(err) + w.showBatch(b)
	case 6, 7:
		b, remove, state := liveBatch(), pick(), r.IntN(5)
		if b == nil {
			return "save", "nothing"
		}
		b.State = [5]pg.BatchState{"forming", "testing", "testing", "testing", "done"}[state]
		b.BranchName, b.BranchSha = pgtype.Text{String: "b", Valid: true}, pgtype.Text{String: fmt.Sprint(b.Builds), Valid: true}
		b.Builds++
		b.CurrentIds = slices.DeleteFunc(b.CurrentIds, func(id int64) bool { return slices.Contains(remove, id) })
		b.EjectedIds = remove
		if state == 1 {
			b.BaseBatchID = pgtype.Int8{}
		}
		return "save", errText(w.svc.SaveBatch(ctx, b, remove...)) + w.showBatch(b)
	case 8:
		b := liveBatch()
		if b == nil {
			return "save build", "nothing"
		}
		current, err := w.svc.GetEntriesByIDs(ctx, b.CurrentIds)
		if err != nil {
			return "save build", err.Error()
		}
		b.State, b.BranchName, b.BranchSha = pg.BatchStateTesting, pgtype.Text{String: "b", Valid: true}, pgtype.Text{String: "new", Valid: true}
		return "save build", errText(w.svc.SaveBuild(ctx, b, current)) + w.showBatch(b)
	case 9:
		check, state := [2]string{"ci", "title"}[r.IntN(2)], [3]pg.CheckState{"pending", "success", "failure"}[r.IntN(3)]
		k := r.IntN(64)
		if len(w.entries) == 0 {
			return "check", "nothing"
		}
		return "check", errText(w.svc.SaveCheckStatus(ctx, w.entries[k%len(w.entries)], check, state, "u"))
	case 10:
		b, ids := liveBatch(), pick()
		if b == nil {
			return "release", "nothing"
		}
		return "release", errText(w.svc.ReleaseFromBatch(ctx, b, ids)) + w.showBatch(b)
	case 11:
		ids := pick()
		if r.IntN(2) == 0 {
			return "clear checks", errText(w.svc.ClearCheckStatuses(ctx, ids))
		}
		return "clear merge branch", errText(w.svc.ClearMergeBranch(ctx, ids))
	default:
		return "priority", errText(w.svc.SetPriority(ctx, w.repo, n, r.IntN(2) == 0))
	}
}

// dump reads everything back.
func (w *world) dump(ctx context.Context) string {
	es, err := w.svc.ListActiveEntries(ctx, w.repo)
	out := errText(err) + "\n" + w.showEntries(es)
	head, err := w.svc.Head(ctx, w.repo, branch)
	if head != nil {
		out += "\nhead " + w.showEntries([]pg.QueueEntry{*head})
	}
	out += "\n" + errText(err) + w.showBatches(w.svc.ListLiveBatches(ctx, w.repo))
	for _, id := range w.batches {
		b, err := w.svc.GetBatch(ctx, id)
		out += "\n" + errText(err) + " " + w.showBatch(b)
	}
	for _, id := range w.entries {
		cs, err := w.svc.GetCheckStatuses(ctx, id)
		slices.SortFunc(cs, func(a, b pg.CheckStatus) int { return strings.Compare(a.Context, b.Context) })
		out += "\n" + w.entry(id) + " " + errText(err)
		for _, c := range cs {
			out += fmt.Sprintf(" %s=%s(%s)", c.Context, c.State, c.TargetUrl)
		}
	}
	return out
}

func TestStandInAnswersLikePostgres(t *testing.T) {
	ctx := t.Context()
	counts := map[string]int{}
	pool := testutil.TestDB(t)
	for seed := range uint64(seeds) {
		if _, err := pool.Exec(ctx, "TRUNCATE queue_entries, batches, check_statuses, repos RESTART IDENTITY CASCADE"); err != nil {
			t.Fatal(err)
		}
		real, fake := &world{svc: queue.NewService(pool)}, &world{svc: queue.NewService(&standin.DB{}), repo: 1}
		repo, err := real.svc.GetOrCreateRepo(ctx, "github", "acme", "app")
		if err != nil {
			t.Fatal(err)
		}
		real.repo = repo.ID
		r1, r2 := rand.New(rand.NewPCG(seed, 7)), rand.New(rand.NewPCG(seed, 7))
		for i := range opsEach {
			name, want := real.step(ctx, r1)
			_, got := fake.step(ctx, r2)
			if want != "nothing" {
				counts[name]++
			}
			if got != want {
				t.Fatalf("seed %d, step %d, %s:\nPostgres: %s\nstand-in: %s", seed, i, name, want, got)
			}
			if want, got := real.dump(ctx), fake.dump(ctx); got != want {
				t.Fatalf("seed %d, after step %d, %s:\nPostgres:\n%s\n\nstand-in:\n%s", seed, i, name, want, got)
			}
		}
	}
	t.Logf("operations compared: %v", counts)
}

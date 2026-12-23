package batch

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/metrics"
	"github.com/Mic92/gitea-mq/internal/monitor"
	"github.com/Mic92/gitea-mq/internal/store/pg"
	"github.com/jackc/pgx/v5/pgtype"
)

// Parallel batches (Engine.Parallel > 1): while batch N tests, the next
// queued PRs form batch N+1 on N's tested tip (a "follower"). A follower's
// verdict waits while N is live, since N's culprit is in it too. Every
// rebuild of N rebuilds the follower on N's new tip. When N finishes, the
// follower is promoted only if the target became exactly its base (in
// squash-each mode: the same tree); otherwise its runs are cancelled and it
// is rebuilt on the target.

func isLive(b *pg.Batch) bool {
	return b != nil && (b.State == pg.BatchStateForming || b.State == pg.BatchStateTesting)
}

// predecessor returns the live batch b is built on, or nil.
func (e *Engine) predecessor(ctx context.Context, b *pg.Batch) (*pg.Batch, error) {
	if !b.BaseBatchID.Valid {
		return nil, nil
	}
	p, err := e.Queue.GetBatch(ctx, b.BaseBatchID.Int64)
	if err != nil || !isLive(p) {
		return nil, err
	}
	return p, nil
}

// buildBase returns the ref b is built on and its SHA: the predecessor's
// batch branch while it is testing, else the target (sha ""). ready is false
// while the predecessor is still being built; its build rebuilds b.
func (e *Engine) buildBase(ctx context.Context, b *pg.Batch) (ref, sha string, ready bool, err error) {
	p, err := e.predecessor(ctx, b)
	if err != nil {
		return "", "", false, err
	}
	if p == nil {
		b.BaseBatchID, b.BaseSha = pgtype.Int8{}, pgtype.Text{}
		return b.TargetBranch, "", true, nil
	}
	if p.State != pg.BatchStateTesting || !p.BranchSha.Valid {
		return "", "", false, nil
	}
	return p.BranchName.String, p.BranchSha.String, true, nil
}

// awaitsPredecessor reports whether b's verdict must wait: it is built on an
// earlier batch and not promoted yet. That the earlier batch has finished is
// not enough. Until promote has compared what landed with what b was tested
// on, a red may be the earlier batch's fault and a green may hold a PR that
// never landed.
func awaitsPredecessor(b *pg.Batch) bool {
	if b.BaseBatchID.Valid {
		slog.Debug("batch verdict waits for the batch it is built on", "batch", b.ID, "on", b.BaseBatchID.Int64)
	}
	return b.BaseBatchID.Valid
}

// canFollow reports whether a new batch may be built on last: it is testing.
// Outside squash-each mode a stack lands through the forge's stack merge, not
// as tested, so no batch is built on one and a stack top waits its turn; in
// squash-each mode a stack lands exactly as tested, like any batch.
func (e *Engine) canFollow(ctx context.Context, last *pg.Batch) (bool, error) {
	if last.State != pg.BatchStateTesting || len(last.CurrentIds) == 0 {
		return false, nil
	}
	if e.SquashEach {
		return true, nil
	}
	if len(last.CurrentIds) == 1 {
		entries, err := e.Queue.GetEntriesByIDs(ctx, last.CurrentIds)
		if err != nil || len(entries) != 1 {
			return false, err
		}
		if top, err := e.isStackTop(ctx, &entries[0]); err != nil || top {
			return false, err
		}
	}
	queued, err := e.Queue.QueuedHead(ctx, e.RepoID, last.TargetBranch, 1)
	if err != nil || len(queued) == 0 {
		return false, err
	}
	top, err := e.isStackTop(ctx, &queued[0])
	return !top, err
}

// rebuildFollowers rebuilds every batch built on b after b's build changed:
// their tested base is gone.
func (e *Engine) rebuildFollowers(ctx context.Context, b *pg.Batch) error {
	lives, err := e.Queue.ListLiveBatchesForBranch(ctx, e.RepoID, b.TargetBranch)
	if err != nil {
		return err
	}
	for i := range lives {
		f := &lives[i]
		if f.BaseBatchID.Int64 != b.ID {
			continue
		}
		slog.Info("batch rebuilt on the new build of the batch it follows", "batch", f.ID, "on", b.ID,
			"old_sha", f.BranchSha.String, "base_sha", b.BranchSha.String)
		metrics.FollowerRebuilt(e.Forge.Kind(), e.Owner, e.Repo, metrics.RebuildBaseChanged)
		e.cancelRuns(ctx, f)
		if err := e.rebuild(ctx, f); err != nil {
			return fmt.Errorf("rebuild batch #%d on batch #%d: %w", f.ID, b.ID, err)
		}
	}
	return nil
}

// promoteFollowers promotes the live batches of targetBranch whose
// predecessor has finished. Safe to call repeatedly.
func (e *Engine) promoteFollowers(ctx context.Context, targetBranch string) error {
	lives, err := e.Queue.ListLiveBatchesForBranch(ctx, e.RepoID, targetBranch)
	if err != nil {
		return err
	}
	live := map[int64]bool{}
	for i := range lives {
		live[lives[i].ID] = true
	}
	for i := range lives {
		f := &lives[i]
		if f.BaseBatchID.Valid && !live[f.BaseBatchID.Int64] {
			if err := e.promote(ctx, f); err != nil {
				return fmt.Errorf("promote batch #%d: %w", f.ID, err)
			}
		}
	}
	return nil
}

// promote makes f a batch on the target after its predecessor finished. If
// the target is exactly what f was tested on, f keeps its build and its
// recorded results are evaluated now; otherwise f is rebuilt on the target.
func (e *Engine) promote(ctx context.Context, f *pg.Batch) error {
	if f.State == pg.BatchStateForming {
		return e.Build(ctx, f)
	}
	landed, err := e.baseLanded(ctx, f)
	if err != nil {
		return err
	}
	pred := f.BaseBatchID.Int64
	f.BaseBatchID = pgtype.Int8{}
	if !landed {
		slog.Info("batch rebuilt: the batch it was built on did not land as tested", "batch", f.ID, "on", pred,
			"base_sha", f.BaseSha.String)
		metrics.FollowerRebuilt(e.Forge.Kind(), e.Owner, e.Repo, metrics.RebuildBaseNotLanded)
		e.cancelRuns(ctx, f)
		return e.rebuild(ctx, f)
	}
	if err := e.Queue.SaveBatch(ctx, f, f.EjectedIds...); err != nil {
		return err
	}
	slog.Info("batch promoted onto the target", "batch", f.ID, "after", pred, "sha", f.BranchSha.String)
	return e.evaluate(ctx, f)
}

// baseLanded reports whether the target is what f was built on: the same
// commit, or in squash-each mode (where the target gets the forge's own
// commits) the same tree.
func (e *Engine) baseLanded(ctx context.Context, f *pg.Batch) (bool, error) {
	if !f.BaseSha.Valid {
		return false, nil
	}
	tip, err := e.Forge.BranchSHA(ctx, e.Owner, e.Repo, f.TargetBranch)
	if err != nil {
		return false, fmt.Errorf("read %s: %w", f.TargetBranch, err)
	}
	if tip == f.BaseSha.String {
		return true, nil
	}
	sl, ok := e.Forge.(forge.SquashLander)
	if !e.SquashEach || !ok {
		return false, nil
	}
	tipTree, err := sl.CommitTree(ctx, e.Owner, e.Repo, tip)
	if err != nil {
		return false, err
	}
	baseTree, err := sl.CommitTree(ctx, e.Owner, e.Repo, f.BaseSha.String)
	return err == nil && tipTree == baseTree, err
}

// evaluate decides a promoted batch on the results it recorded while it
// waited, as HandleCheck would have.
func (e *Engine) evaluate(ctx context.Context, b *pg.Batch) error {
	if b.State != pg.BatchStateTesting || len(b.CurrentIds) == 0 {
		return nil
	}
	required, err := monitor.ResolveRequiredChecks(ctx, e.Forge, e.Owner, e.Repo, b.TargetBranch, e.FallbackChecks)
	if err != nil {
		return err
	}
	statuses, err := e.Queue.GetCheckStatuses(ctx, b.CurrentIds[0])
	if err != nil {
		return err
	}
	switch r, fc, fu := monitor.EvaluateChecks(statuses, required); r {
	case monitor.CheckSuccess:
		return e.HandlePass(ctx, b)
	case monitor.CheckFailure:
		return e.HandleFail(ctx, b, fc, fu)
	}
	return nil
}

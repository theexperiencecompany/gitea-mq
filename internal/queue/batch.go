package queue

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/Mic92/gitea-mq/internal/store/pg"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

var ErrBatchNotLive = errors.New("batch is no longer live")

// FormBatch atomically takes up to max queued entries for (repo, branch),
// creates a batch row owning them, and marks each entry testing with
// active_batch_id set. Returns nil when there is nothing queued.
// max <= 0 means "everything currently queued".
func (s *Service) FormBatch(ctx context.Context, repoID int64, targetBranch string, max int) (*pg.Batch, error) {
	return s.FormBatchOn(ctx, repoID, targetBranch, max, 0)
}

// FormBatchOn is FormBatch for a batch built on top of the live batch
// baseBatchID instead of the target branch; 0 means the target branch.
func (s *Service) FormBatchOn(ctx context.Context, repoID int64, targetBranch string, max int, baseBatchID int64) (*pg.Batch, error) {
	var batch pg.Batch
	if max <= 0 {
		// Postgres LIMIT NULL is awkward through sqlc; a generous cap is
		// effectively "all".
		max = 1 << 30
	}
	err := s.withTx(ctx, func(q *pg.Queries) error {
		entries, err := q.TakeQueuedHead(ctx, pg.TakeQueuedHeadParams{
			RepoID:       repoID,
			TargetBranch: targetBranch,
			Limit:        int32(max),
		})
		if err != nil {
			return fmt.Errorf("take queued head: %w", err)
		}
		if len(entries) == 0 {
			return nil
		}
		ids := make([]int64, len(entries))
		for i, e := range entries {
			ids[i] = e.ID
		}
		batch, err = q.CreateBatch(ctx, pg.CreateBatchParams{
			RepoID:       repoID,
			TargetBranch: targetBranch,
			MemberIds:    ids,
			BaseBatchID:  pgtype.Int8{Int64: baseBatchID, Valid: baseBatchID != 0},
		})
		if err != nil {
			return fmt.Errorf("create batch: %w", err)
		}
		if err := q.SetEntryActiveBatch(ctx, pg.SetEntryActiveBatchParams{
			ActiveBatchID: pgtype.Int8{Int64: batch.ID, Valid: true},
			Ids:           ids,
		}); err != nil {
			return fmt.Errorf("set active batch: %w", err)
		}
		return nil
	})
	if err != nil || batch.ID == 0 {
		return nil, err
	}
	return &batch, nil
}

// QueuedHead returns up to limit queued entries in the order FormBatch would
// take them, without claiming them.
func (s *Service) QueuedHead(ctx context.Context, repoID int64, targetBranch string, limit int) ([]pg.QueueEntry, error) {
	return s.queries().TakeQueuedHead(ctx, pg.TakeQueuedHeadParams{
		RepoID:       repoID,
		TargetBranch: targetBranch,
		Limit:        int32(limit),
	})
}

// JoinBatch atomically adds queued entries to a live batch as members and
// current members, marking them testing, and refreshes b from the row.
func (s *Service) JoinBatch(ctx context.Context, b *pg.Batch, entryIDs []int64) error {
	err := s.withTx(ctx, func(q *pg.Queries) error {
		if err := q.SetEntryActiveBatch(ctx, pg.SetEntryActiveBatchParams{
			ActiveBatchID: pgtype.Int8{Int64: b.ID, Valid: true},
			Ids:           entryIDs,
		}); err != nil {
			return fmt.Errorf("set active batch: %w", err)
		}
		if err := q.AppendBatchMembers(ctx, pg.AppendBatchMembersParams{ID: b.ID, Ids: entryIDs}); err != nil {
			return fmt.Errorf("append batch members: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	fresh, err := s.GetBatch(ctx, b.ID)
	if err != nil {
		return err
	}
	if fresh == nil {
		return ErrBatchNotLive
	}
	*b = *fresh
	return nil
}

// GetLiveBatch returns the live (forming/testing) batch for a queue, or nil.
func (s *Service) GetLiveBatch(ctx context.Context, repoID int64, targetBranch string) (*pg.Batch, error) {
	b, err := s.queries().GetLiveBatch(ctx, pg.GetLiveBatchParams{
		RepoID:       repoID,
		TargetBranch: targetBranch,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &b, nil
}

// GetBatch returns a batch by ID, or nil if not found.
func (s *Service) GetBatch(ctx context.Context, id int64) (*pg.Batch, error) {
	b, err := s.queries().GetBatch(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &b, nil
}

// ReleaseFromBatch atomically gives entryIDs back to the queue from b: they
// leave the batch's members and current members, their merge branch and check
// results are cleared, and they are queued again at their old position.
func (s *Service) ReleaseFromBatch(ctx context.Context, b *pg.Batch, entryIDs []int64) error {
	if len(entryIDs) == 0 {
		return nil
	}
	err := s.withTx(ctx, func(q *pg.Queries) error {
		if err := q.RemoveBatchMembers(ctx, pg.RemoveBatchMembersParams{ID: b.ID, Ids: entryIDs}); err != nil {
			return fmt.Errorf("remove batch members: %w", err)
		}
		if err := q.ClearCheckStatuses(ctx, entryIDs); err != nil {
			return fmt.Errorf("clear check statuses: %w", err)
		}
		if err := q.ReleaseEntries(ctx, entryIDs); err != nil {
			return fmt.Errorf("release entries: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	drop := func(id int64) bool { return slices.Contains(entryIDs, id) }
	b.MemberIds = slices.DeleteFunc(b.MemberIds, drop)
	b.CurrentIds = slices.DeleteFunc(b.CurrentIds, drop)
	return nil
}

// ListLiveBatchesForBranch returns the live batches of a queue, oldest first.
func (s *Service) ListLiveBatchesForBranch(ctx context.Context, repoID int64, targetBranch string) ([]pg.Batch, error) {
	return s.queries().ListLiveBatchesForBranch(ctx, pg.ListLiveBatchesForBranchParams{RepoID: repoID, TargetBranch: targetBranch})
}

// ListLiveBatches returns all live batches for a repo (across target branches),
// oldest first.
func (s *Service) ListLiveBatches(ctx context.Context, repoID int64) ([]pg.Batch, error) {
	return s.queries().ListLiveBatchesByRepo(ctx, repoID)
}

// nn returns s unchanged or an empty non-nil slice; pgx maps a nil Go slice to
// SQL NULL, which the NOT NULL array columns reject.
func nn(s []int64) []int64 {
	if s == nil {
		return []int64{}
	}
	return s
}

// SaveBatch persists the batch row and deletes removeEntries atomically.
// Fails with ErrBatchNotLive if the batch was finished or cancelled meanwhile.
func (s *Service) SaveBatch(ctx context.Context, b *pg.Batch, removeEntries ...int64) error {
	if len(removeEntries) == 0 {
		return saveBatch(ctx, s.queries(), b)
	}
	return s.withTx(ctx, func(q *pg.Queries) error {
		if err := q.DeleteEntriesByIDs(ctx, removeEntries); err != nil {
			return fmt.Errorf("delete entries: %w", err)
		}
		return saveBatch(ctx, q, b)
	})
}

// SaveBuild persists b as testing a new build. In one transaction it also
// deletes removeEntries, routes every current entry to the build's branch and
// SHA, and clears their recorded checks: results of the previous build must
// never be readable once the batch says it tests this one.
func (s *Service) SaveBuild(ctx context.Context, b *pg.Batch, current []pg.QueueEntry, removeEntries ...int64) error {
	return s.withTx(ctx, func(q *pg.Queries) error {
		if len(removeEntries) > 0 {
			if err := q.DeleteEntriesByIDs(ctx, removeEntries); err != nil {
				return fmt.Errorf("delete entries: %w", err)
			}
		}
		if err := saveBatch(ctx, q, b); err != nil {
			return err
		}
		for i := range current {
			if err := q.UpdateEntryMergeBranch(ctx, pg.UpdateEntryMergeBranchParams{
				RepoID: b.RepoID, PrNumber: current[i].PrNumber, MergeBranchName: b.BranchName, MergeBranchSha: b.BranchSha,
			}); err != nil {
				return fmt.Errorf("route PR #%d: %w", current[i].PrNumber, err)
			}
		}
		if err := q.ClearCheckStatuses(ctx, b.CurrentIds); err != nil {
			return fmt.Errorf("clear check statuses: %w", err)
		}
		return nil
	})
}

func saveBatch(ctx context.Context, q *pg.Queries, b *pg.Batch) error {
	pending := b.Pending
	if len(pending) == 0 {
		pending = []byte("[]")
	}
	saved, err := q.SaveBatch(ctx, pg.SaveBatchParams{
		ID:               b.ID,
		State:            b.State,
		CurrentIds:       nn(b.CurrentIds),
		Pending:          pending,
		LandedIds:        nn(b.LandedIds),
		EjectedIds:       nn(b.EjectedIds),
		BranchName:       b.BranchName,
		BranchSha:        b.BranchSha,
		Builds:           b.Builds,
		FfRetries:        b.FfRetries,
		Flaky:            b.Flaky,
		TestingStartedAt: b.TestingStartedAt,
		BaseBatchID:      b.BaseBatchID,
		BaseSha:          b.BaseSha,
		StackMerge:       b.StackMerge,
		Blame:            b.Blame,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrBatchNotLive
	}
	if err != nil {
		return err
	}
	*b = saved
	return nil
}

// GetEntriesByIDs loads queue entries by primary key, preserving the input
// order so callers can rely on FIFO member ordering.
func (s *Service) GetEntriesByIDs(ctx context.Context, ids []int64) ([]pg.QueueEntry, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := s.queries().GetEntriesByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]pg.QueueEntry, len(rows))
	for _, r := range rows {
		byID[r.ID] = r
	}
	out := make([]pg.QueueEntry, 0, len(ids))
	for _, id := range ids {
		if e, ok := byID[id]; ok {
			out = append(out, e)
		}
	}
	return out, nil
}

// ClearMergeBranch nulls merge_branch_{name,sha} for the given entry IDs.
func (s *Service) ClearMergeBranch(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	return s.queries().ClearEntryMergeBranch(ctx, ids)
}

// ClearCheckStatuses deletes recorded check statuses for the given entry IDs.
// Called on each batch rebuild so stale results from a previous build cannot
// satisfy or fail the next one.
func (s *Service) ClearCheckStatuses(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	return s.queries().ClearCheckStatuses(ctx, ids)
}

// CancelLiveBatches marks every live batch for a repo cancelled. Used on repo
// removal so the unique-live index does not block a future re-add.
func (s *Service) CancelLiveBatches(ctx context.Context, repoID int64) error {
	return s.queries().CancelBatchesByRepo(ctx, repoID)
}

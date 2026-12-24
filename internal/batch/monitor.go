package batch

import (
	"context"
	"errors"
	"log/slog"
	"slices"

	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/metrics"
	"github.com/Mic92/gitea-mq/internal/monitor"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// HandleCheck implements monitor.BatchHandler. It is the single entry point
// from the check pipeline into the batch engine: lock, guard against stale
// SHAs, and only then persist the check and evaluate. Persisting after the
// guard is what stops a late event for a superseded build from polluting the
// ledger that decides the current one.
func (e *Engine) HandleCheck(ctx context.Context, entry *pg.QueueEntry, checkCtx string, c forge.Check) error {
	state, targetURL := c.State, c.TargetURL
	defer e.lock(entry.TargetBranch)()

	b, err := e.Queue.GetBatch(ctx, entry.ActiveBatchID.Int64)
	if err != nil || b == nil || b.State != pg.BatchStateTesting {
		return err
	}
	if !entry.MergeBranchSha.Valid || entry.MergeBranchSha.String != b.BranchSha.String {
		return nil
	}
	// This build failed already; CheckBlame decides what follows.
	if Blaming(b) {
		return nil
	}

	if err := e.Queue.SaveCheckStatus(ctx, entry.ID, checkCtx, state, targetURL); err != nil {
		return err
	}
	// A follower's results are decided once the batch under it is.
	if awaitsPredecessor(b) {
		return nil
	}
	if e.failsFast(checkCtx, c) {
		slog.Warn("batch failing fast", "batch", b.ID, "sha", b.BranchSha.String, "check", checkCtx,
			"conclusion", c.Conclusion, "url", targetURL, "prs", len(b.CurrentIds))
		metrics.BatchFailedFast(e.Forge.Kind(), e.Owner, e.Repo, checkCtx)
		e.cancelRuns(ctx, b)
		return e.HandleFail(ctx, b, checkCtx, targetURL)
	}
	required, err := monitor.ResolveRequiredChecks(ctx, e.Forge, e.Owner, e.Repo, b.TargetBranch, e.FallbackChecks)
	if err != nil {
		return err
	}
	statuses, err := e.Queue.GetCheckStatuses(ctx, entry.ID)
	if err != nil {
		return err
	}

	switch r, fc, fu := monitor.EvaluateChecks(statuses, required); r {
	case monitor.CheckSuccess:
		return e.HandlePass(ctx, b)
	case monitor.CheckFailure:
		return e.HandleFail(ctx, b, fc, fu)
	default:
		if TimedOut(b, e.CheckTimeout) {
			return e.HandleFail(ctx, b, timeoutCheck, "")
		}
	}
	return nil
}

// failsFast reports whether a check result decides the batch as failed
// before the required checks report: a GitHub Actions check run that failed,
// timed out or could not start, unless its name is ignored. A cancelled run
// is not a failure (gitea-mq's own cancels and superseded runs produce it).
func (e *Engine) failsFast(name string, c forge.Check) bool {
	if !e.FailFast || c.App != forge.GithubActionsApp || slices.Contains(e.FailFastIgnore, name) {
		return false
	}
	return forge.FailedConclusion(c.Conclusion)
}

// cancelRuns stops the failed build's CI runs that are still going, so they
// free their runners. Best effort: the batch fails either way.
func (e *Engine) cancelRuns(ctx context.Context, b *pg.Batch) {
	rc, ok := e.Forge.(forge.RunCanceller)
	if !ok {
		return
	}
	n, err := rc.CancelRuns(ctx, e.Owner, e.Repo, b.BranchName.String, b.BranchSha.String)
	var perm *forge.MissingPermissionError
	switch {
	case errors.As(err, &perm):
		slog.Warn("batch CI runs not cancelled: token lacks a permission", "batch", b.ID,
			"permission", perm.Permission, "message", perm.Message)
	case err != nil:
		slog.Warn("batch CI runs not cancelled", "batch", b.ID, "error", err)
	default:
		slog.Info("batch CI runs cancelled", "batch", b.ID, "sha", b.BranchSha.String, "runs", n)
	}
}

var _ monitor.BatchHandler = (*Engine)(nil)

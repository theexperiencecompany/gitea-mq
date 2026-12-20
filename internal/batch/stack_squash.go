package batch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/logutil"
	"github.com/Mic92/gitea-mq/internal/merge"
	"github.com/Mic92/gitea-mq/internal/metrics"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// Squash-each stacks: a stack is tested as one replayed commit per member and
// lands bottom-up as one forge squash merge per member, each retargeted onto
// the target first, so every member shows as merged and the target gets one
// commit per member, as for single PRs.

// buildStackLinear builds the stack's batch branch as one commit per member,
// bottom first, each from the member below's head. The stack top is the
// batch's only entry, so the members' outcome is reported as its step.
func (e *Engine) buildStackLinear(ctx context.Context, base string, members []forge.StackPR, branch string) (string, []forge.MergeStep, error) {
	lb, ok := e.Forge.(forge.LinearBuilder)
	if !ok {
		return "", nil, fmt.Errorf("%w (%s)", ErrNoLinearBuilder, e.Forge.Kind())
	}
	picks := make([]forge.Pick, len(members))
	for i, m := range members {
		pr, err := e.Forge.GetPR(ctx, e.Owner, e.Repo, m.Number)
		if err != nil {
			return "", nil, fmt.Errorf("read stack member #%d: %w", m.Number, err)
		}
		picks[i] = forge.Pick{Head: m.HeadSHA, Number: m.Number, Title: pr.Title}
		if i > 0 {
			picks[i].Since = members[i-1].HeadSHA
		}
	}
	tip, steps, err := lb.BuildLinear(ctx, e.Owner, e.Repo, base, picks, branch)
	if err != nil {
		return "", nil, err
	}
	var top forge.MergeStep
	for i, s := range steps {
		switch {
		case s.Conflict && !top.Conflict && top.Err == nil:
			top.Conflict = true
			slog.Info("stack member conflicts in the replay", "pr", members[i].Number)
		case s.Err != nil && top.Err == nil:
			top = forge.MergeStep{Err: fmt.Errorf("stack member #%d: %w", members[i].Number, s.Err)}
		}
	}
	if top.Conflict || top.Err != nil {
		tip = ""
	}
	return tip, []forge.MergeStep{top}, nil
}

// landStackSquashEach squash-merges the stack's members bottom-up, each
// pinned to its tested head and retargeted onto the target first. A refusal
// stops the landing with the forge's message: the members below stay merged,
// none above lands. Afterwards the target's tree must equal the tested one.
func (e *Engine) landStackSquashEach(ctx context.Context, b *pg.Batch, ent *pg.QueueEntry, members []forge.StackPR) error {
	sl, ok := e.Forge.(forge.SquashLander)
	if !ok {
		return fmt.Errorf("%w (%s)", ErrNoSquashLander, e.Forge.Kind())
	}
	testedTree, err := sl.CommitTree(ctx, e.Owner, e.Repo, b.BranchSha.String)
	if err != nil {
		return err
	}
	rt, _ := e.Forge.(forge.Retargeter)
	desc := fmt.Sprintf("Merged via batch #%d", b.ID)
	var merged []int64
	for _, m := range members {
		pr, err := e.Forge.GetPR(ctx, e.Owner, e.Repo, m.Number)
		if err != nil {
			return fmt.Errorf("read stack member #%d: %w", m.Number, err)
		}
		if pr.Merged {
			merged = append(merged, m.Number)
			continue
		}
		var refused *forge.MergeRefusedError
		if pr.BaseBranch != b.TargetBranch {
			if rt == nil {
				return fmt.Errorf("stack member #%d targets %s and the forge cannot retarget it", m.Number, pr.BaseBranch)
			}
			if err := rt.SetPRBase(ctx, e.Owner, e.Repo, m.Number, b.TargetBranch); err != nil {
				if errors.As(err, &refused) {
					return e.stopStackLanding(ctx, b, ent, m.Number, merged, refused)
				}
				return fmt.Errorf("retarget stack member #%d: %w", m.Number, err)
			}
		}
		// The forge requires the gitea-mq check on the head it merges.
		logutil.WarnIfErr(e.Forge.SetMQStatus(ctx, e.Owner, e.Repo, m.HeadSHA, forge.MQStatus{
			State: pg.CheckStateSuccess, Description: desc, TargetURL: e.prURL(m.Number),
		}), "set mq status failed", "pr", m.Number)
		if _, err := sl.SquashMerge(ctx, e.Owner, e.Repo, m.Number, m.HeadSHA); err != nil {
			if errors.As(err, &refused) {
				return e.stopStackLanding(ctx, b, ent, m.Number, merged, refused)
			}
			// Retried on the next check event: merged members are skipped, and
			// a moved target rebuilds the rest.
			slog.Error("batch stack squash merge failed; landing paused", "batch", b.ID, "pr", m.Number,
				"merged", merged, "error", err)
			return fmt.Errorf("squash-merge stack member #%d: %w", m.Number, err)
		}
		merge.SkipPendingMirroredChecks(ctx, e.Forge, e.Owner, e.Repo, m.HeadSHA)
		merged = append(merged, m.Number)
	}
	b.FfRetries = 0

	landed := b.CurrentIds
	b.LandedIds = append(b.LandedIds, landed...)
	b.CurrentIds = nil
	build := popNext(b)
	if err := e.Queue.SaveBatch(ctx, b, slices.Concat(landed, b.EjectedIds)...); err != nil {
		return err
	}
	metrics.Dequeued(e.Forge.Kind(), e.Owner, e.Repo, ent, metrics.ReasonMerged)
	if err := e.verifyLandedTree(ctx, b, testedTree, merged); err != nil {
		return err
	}
	slog.Info("batch landed", "batch", b.ID, "via", "squash-each stack", "pr", ent.PrNumber, "members", merged)
	return e.finish(ctx, b, build)
}

// stopStackLanding ejects the stack top after the forge refused a member; the
// comment names the member, quotes the forge and lists what merged below it.
func (e *Engine) stopStackLanding(ctx context.Context, b *pg.Batch, ent *pg.QueueEntry, member int64, merged []int64, refused *forge.MergeRefusedError) error {
	below := "none"
	if len(merged) > 0 {
		refs := make([]string, len(merged))
		for i, n := range merged {
			refs[i] = fmt.Sprintf("#%d", n)
		}
		below = strings.Join(refs, ", ")
	}
	slog.Error("batch stack landing stopped: member refused", "batch", b.ID, "pr", ent.PrNumber, "member", member,
		"status", refused.Status, "message", refused.Message, "merged", merged)
	e.ejectRefused(ctx, b, ent, refused, fmt.Sprintf(
		"\n\nThe forge refused stack member #%d. Already merged below it: %s. Nothing above it landed.", member, below))
	b.CurrentIds = nil
	return e.next(ctx, b)
}

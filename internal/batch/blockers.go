package batch

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/metrics"
	"github.com/Mic92/gitea-mq/internal/monitor"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// ejectUnmergeable ejects every entry the target's rules would not let a
// person merge: unresolved threads, conflicts, a missing review, a draft, or a
// required check that is red on its head. A stack top answers for its unmerged
// members too. This is the only enforcement when gitea-mq's token bypasses the
// rules. It returns the entries left, also in b.CurrentIds, and whether one of
// them has a required check still running. All lookups come before any change,
// so a forge error leaves the batch untouched; the caller saves it.
func (e *Engine) ejectUnmergeable(ctx context.Context, b *pg.Batch, entries []pg.QueueEntry) (keep []pg.QueueEntry, waiting bool, err error) {
	prs := make([][]forge.StackPR, len(entries))
	for i := range entries {
		prs[i] = []forge.StackPR{{Number: entries[i].PrNumber, HeadSHA: entries[i].PrHeadSha}}
	}
	// A stack is always tested alone.
	if len(entries) == 1 {
		members, err := e.stackMembers(ctx, &entries[0])
		if err != nil {
			return nil, false, err
		}
		if len(members) > 0 {
			prs[0] = members
		}
	}
	all := slices.Concat(prs...)
	blockers, err := forge.MergeBlockers(ctx, e.Forge, e.Owner, e.Repo, b.TargetBranch, stackNumbers(all))
	if err != nil {
		return nil, false, err
	}
	reqs, err := monitor.ResolveRequirements(ctx, e.Forge, e.Owner, e.Repo, b.TargetBranch, e.FallbackChecks)
	if err != nil {
		return nil, false, err
	}
	why := map[int64][]string{}
	running := map[int64]bool{}
	for _, pr := range all {
		why[pr.Number] = slices.Clone(blockers[pr.Number])
		hc, err := reqs.Head(ctx, e.Forge, e.Owner, e.Repo, pr.HeadSHA)
		if err != nil {
			return nil, false, err
		}
		switch hc.Result {
		case monitor.CheckFailure:
			why[pr.Number] = append(why[pr.Number], "required checks failed on its head: `"+strings.Join(hc.Failed, "`, `")+"`")
		case monitor.CheckWaiting:
			running[pr.Number] = true
		}
	}

	for i := range entries {
		ent := &entries[i]
		var list, short []string
		for _, pr := range prs[i] {
			if reasons := strings.Join(why[pr.Number], "; "); reasons != "" {
				list = append(list, fmt.Sprintf("- #%d: %s", pr.Number, reasons))
				short = append(short, fmt.Sprintf("#%d: %s", pr.Number, reasons))
			}
			if running[pr.Number] {
				waiting = true
				slog.Info("batch member's required checks are not done on its head", "batch", b.ID, "pr", pr.Number, "sha", pr.HeadSHA)
			}
		}
		if len(list) == 0 {
			keep = append(keep, *ent)
			continue
		}
		what := "this PR"
		if len(prs[i]) > 1 {
			what = "this stack"
		}
		slog.Warn("batch member not mergeable", "batch", b.ID, "pr", ent.PrNumber, "members", stackNumbers(prs[i]), "blockers", short)
		e.eject(ctx, b, ent, metrics.ReasonNotMergeable, pg.CheckStateFailure, "Cannot be merged yet: "+strings.Join(short, "; "),
			"❌ Removed from merge queue: "+what+" cannot be merged into `"+b.TargetBranch+"` yet:\n\n"+strings.Join(list, "\n")+
				"\n\nFix these, then re-schedule.")
	}
	b.CurrentIds = ids(keep)
	return keep, waiting, nil
}

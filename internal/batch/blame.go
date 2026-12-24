package batch

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/logutil"
	"github.com/Mic92/gitea-mq/internal/metrics"
	"github.com/Mic92/gitea-mq/internal/monitor"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// Finding the culprit (Engine.BlameWorkflow): when a batch of several PRs
// fails, the checks that failed run again on every PR alone, all at once,
// instead of the whole CI on one half after the other. The PRs that fail
// alone too are ejected and the rest is rebuilt. If none does, the failure was
// random or needs two of the PRs together: the batch is tested once more, and
// bisected if it fails again. Whenever this cannot give an answer, bisecting
// does.

// AlonePrefix is the namespace of the branches a PR is tested alone on. It is
// outside the batch branches' own, whose pushes start the whole CI.
const AlonePrefix = "gitea-mq-alone/"

const (
	// Each PR is tested this often at the same time and is ejected only if all
	// of them fail: one unlucky run must not cost an innocent PR its place.
	aloneRuns = 2
	// blameTimeout ends a round whose runs never finish.
	blameTimeout = 30 * time.Minute
	// annotationPlaceholder is the path GitHub gives an annotation about the
	// job itself, which names no file.
	annotationPlaceholder = ".github"
)

type aloneResult string

const (
	alonePassed  aloneResult = "passed"
	aloneFailed  aloneResult = "failed"  // on the check that failed the batch
	aloneUnclear aloneResult = "unclear" // cancelled, or failed on something else
)

// aloneRun is one CI run of the failed checks on one PR alone.
type aloneRun struct {
	Entry  int64       `json:"entry"`
	PR     int64       `json:"pr"`
	Branch string      `json:"branch"`
	SHA    string      `json:"sha"`
	RunID  int64       `json:"run_id"`
	Result aloneResult `json:"result,omitempty"`
}

// blame is the JSONB stored on the batch row.
type blame struct {
	// Checks maps each failed check's job to the files its findings name.
	Checks    map[string][]string `json:"checks,omitempty"`
	StartedAt time.Time           `json:"started_at,omitzero"`
	Runs      []aloneRun          `json:"runs,omitempty"`
	// Spent means a round blamed nobody: the next failure is bisected.
	Spent bool `json:"spent,omitempty"`
}

func loadBlame(b *pg.Batch) blame {
	var bl blame
	if len(b.Blame) > 0 {
		_ = json.Unmarshal(b.Blame, &bl)
	}
	return bl
}

func (bl blame) store(b *pg.Batch) {
	b.Blame, _ = json.Marshal(bl)
}

// Blaming reports whether b's PRs are being tested alone, so its own build no
// longer decides anything.
func Blaming(b *pg.Batch) bool { return len(loadBlame(b).Runs) > 0 }

// jobOf is the job a check run belongs to: "tests (unit-a)" and "tests
// (unit-b)" are one job's, "build / linux" is build's. Which part of a job
// holds a test may differ from one run to the next.
func jobOf(check string) string {
	job, _, _ := strings.Cut(check, " (")
	job, _, _ = strings.Cut(job, " / ")
	return job
}

// filesOf lists the files a failed check's findings name.
func filesOf(fc forge.FailedCheck) []string {
	var files []string
	for _, f := range fc.Findings {
		if path, _, ok := strings.Cut(f, ":"); ok && path != annotationPlaceholder && !slices.Contains(files, path) {
			files = append(files, path)
		}
	}
	return files
}

// repeats reports whether a failed check is the one that failed the batch: the
// same job, and a common file when both name any.
func (bl blame) repeats(fc forge.FailedCheck) bool {
	want, ok := bl.Checks[jobOf(fc.Name)]
	if !ok {
		return false
	}
	files := filesOf(fc)
	return len(want) == 0 || len(files) == 0 ||
		slices.ContainsFunc(files, func(f string) bool { return slices.Contains(want, f) })
}

// startBlame starts a round for b's failed build and reports whether it did;
// if not, the caller bisects.
func (e *Engine) startBlame(ctx context.Context, b *pg.Batch, failedCheck string) (bool, error) {
	runner, ok := e.Forge.(forge.RunStarter)
	bl := loadBlame(b)
	if e.BlameWorkflow == "" || !ok || len(b.CurrentIds) < 2 || bl.Spent {
		return false, nil
	}
	names, checks, err := e.blamedChecks(ctx, b, failedCheck)
	if err != nil {
		slog.Warn("no PR tested alone: required checks unknown", "batch", b.ID, "error", err)
		return false, nil
	}
	if len(names) == 0 {
		return false, nil
	}
	entries, err := e.Queue.GetEntriesByIDs(ctx, b.CurrentIds)
	if err != nil {
		return false, fmt.Errorf("load batch members: %w", err)
	}
	only, err := json.Marshal(names)
	if err != nil {
		return false, err
	}
	inputs := map[string]string{"base": b.TargetBranch, "only": string(only)}
	bl.Checks, bl.StartedAt = checks, time.Now()
	for i := range entries {
		for n := range aloneRuns {
			run, err := e.testAlone(ctx, runner, b, &entries[i], n, inputs)
			if run.Branch != "" {
				bl.Runs = append(bl.Runs, run)
			}
			if err != nil {
				slog.Warn("PR could not be tested alone; bisecting instead", "batch", b.ID,
					"pr", entries[i].PrNumber, "error", err)
				e.stopRuns(ctx, b, bl.Runs)
				return false, nil
			}
		}
	}
	bl.store(b)
	if err := e.Queue.SaveBatch(ctx, b); err != nil {
		e.stopRuns(ctx, b, bl.Runs)
		return false, err
	}
	e.setPending(ctx, entries, fmt.Sprintf("Batch #%d failed %s; testing each PR alone", b.ID, strings.Join(names, ", ")))
	slog.Info("batch failed; testing each PR alone", "batch", b.ID, "build", b.Builds, "checks", names,
		"prs", prNumbers(entries), "runs", len(bl.Runs))
	return true, nil
}

// blamedChecks returns the checks to run again and, per job, the files their
// findings name. An aggregate gate (a required check) only repeats its jobs.
func (e *Engine) blamedChecks(ctx context.Context, b *pg.Batch, failedCheck string) ([]string, map[string][]string, error) {
	required, err := monitor.ResolveRequiredChecks(ctx, e.Forge, e.Owner, e.Repo, b.TargetBranch, e.FallbackChecks)
	if err != nil {
		return nil, nil, err
	}
	failed := e.failedChecks(ctx, b)
	// The forge may not list yet the failure it just reported.
	if !slices.ContainsFunc(failed, func(fc forge.FailedCheck) bool { return fc.Name == failedCheck }) {
		failed = append(failed, forge.FailedCheck{Name: failedCheck})
	}
	var names []string
	checks := map[string][]string{}
	for _, fc := range failed {
		if fc.Name == timeoutCheck || slices.Contains(required, fc.Name) || slices.Contains(e.FailFastIgnore, fc.Name) {
			continue
		}
		names = append(names, fc.Name)
		checks[jobOf(fc.Name)] = append(checks[jobOf(fc.Name)], filesOf(fc)...)
	}
	return names, checks, nil
}

// testAlone builds ent alone on the target and starts the failed checks on it.
// The returned run has a Branch as soon as there is something to clean up.
func (e *Engine) testAlone(ctx context.Context, runner forge.RunStarter, b *pg.Batch, ent *pg.QueueEntry, n int, inputs map[string]string) (aloneRun, error) {
	run := aloneRun{
		Entry: ent.ID, PR: ent.PrNumber,
		Branch: fmt.Sprintf("%s%d-%d/%d-%d", AlonePrefix, b.ID, b.Builds, ent.PrNumber, n+1),
	}
	var (
		steps []forge.MergeStep
		err   error
	)
	if e.Linear || e.SquashEach {
		run.SHA, steps, err = e.buildLinear(ctx, b.TargetBranch, []pg.QueueEntry{*ent}, run.Branch)
	} else {
		run.SHA, steps, err = e.stack(ctx, b.TargetBranch, []string{ent.PrHeadSha}, run.Branch)
	}
	if err != nil {
		return run, fmt.Errorf("build: %w", err)
	}
	for _, step := range steps {
		if step.Conflict || step.Err != nil {
			return run, fmt.Errorf("build: conflict %t: %w", step.Conflict, step.Err)
		}
	}
	run.RunID, err = runner.StartRun(ctx, e.Owner, e.Repo, e.BlameWorkflow, run.Branch, inputs)
	if err != nil {
		return run, fmt.Errorf("start %s: %w", e.BlameWorkflow, err)
	}
	return run, nil
}

// CheckBlame reads the results of the round in progress on a batch and acts
// once every run has one. The poller calls it.
func (e *Engine) CheckBlame(ctx context.Context, targetBranch string, batchID int64) error {
	defer e.lock(targetBranch)()
	b, err := e.Queue.GetBatch(ctx, batchID)
	if err != nil || b == nil || b.State != pg.BatchStateTesting || !Blaming(b) {
		return err
	}
	runner, ok := e.Forge.(forge.RunStarter)
	bl := loadBlame(b)
	if !ok || time.Since(bl.StartedAt) > blameTimeout {
		slog.Warn("testing PRs alone gave no answer in time; bisecting", "batch", b.ID)
		return e.endBlame(ctx, b, nil, e.bisect)
	}
	failed := map[int64][]forge.FailedCheck{}
	waiting := false
	for i := range bl.Runs {
		run := &bl.Runs[i]
		if run.Result != "" && run.Result != aloneFailed {
			continue
		}
		out, err := runner.RunOutcome(ctx, e.Owner, e.Repo, run.RunID)
		if err != nil {
			return fmt.Errorf("read run %d of PR #%d alone: %w", run.RunID, run.PR, err)
		}
		if !out.Done {
			waiting = true
			continue
		}
		run.Result = bl.classify(out)
		if run.Result == aloneFailed {
			failed[run.Entry] = out.Failed
		}
	}
	if waiting {
		bl.store(b)
		return e.Queue.SaveBatch(ctx, b)
	}
	return e.decideBlame(ctx, b, bl, failed)
}

func (bl blame) classify(out forge.RunOutcome) aloneResult {
	switch {
	case out.Conclusion == "success":
		return alonePassed
	case forge.FailedConclusion(out.Conclusion) && slices.ContainsFunc(out.Failed, bl.repeats):
		return aloneFailed
	}
	return aloneUnclear
}

// decideBlame ejects the PRs every one of whose runs failed, and rebuilds the
// batch with the others.
func (e *Engine) decideBlame(ctx context.Context, b *pg.Batch, bl blame, failed map[int64][]forge.FailedCheck) error {
	innocent, unclear := map[int64]bool{}, false
	for _, run := range bl.Runs {
		switch run.Result {
		case alonePassed:
			innocent[run.Entry] = true
		case aloneUnclear:
			unclear = true
		}
	}
	var guilty []int64
	for _, id := range b.CurrentIds {
		runs := 0
		for _, run := range bl.Runs {
			if run.Entry == id && run.Result == aloneFailed {
				runs++
			}
		}
		if runs == aloneRuns {
			guilty = append(guilty, id)
		}
	}
	entries, err := e.Queue.GetEntriesByIDs(ctx, b.CurrentIds)
	if err != nil {
		return fmt.Errorf("load batch members: %w", err)
	}
	slog.Info("batch PRs tested alone", "batch", b.ID, "guilty", len(guilty), "innocent", len(innocent),
		"prs", prNumbers(entries))
	switch {
	case len(guilty) > 0:
		return e.ejectGuilty(ctx, b, bl, entries, guilty, failed)
	case unclear && len(innocent) < len(b.CurrentIds):
		return e.endBlame(ctx, b, nil, e.bisect)
	}
	e.setPending(ctx, entries, fmt.Sprintf("Batch #%d failed, but no PR fails alone; testing it again", b.ID))
	return e.endBlame(ctx, b, nil, e.rebuild)
}

func (e *Engine) ejectGuilty(ctx context.Context, b *pg.Batch, bl blame, entries []pg.QueueEntry, guilty []int64, failed map[int64][]forge.FailedCheck) error {
	var rest []pg.QueueEntry
	for i := range entries {
		ent := &entries[i]
		if !slices.Contains(guilty, ent.ID) {
			rest = append(rest, *ent)
			continue
		}
		sha := bl.Runs[slices.IndexFunc(bl.Runs, func(r aloneRun) bool { return r.Entry == ent.ID })].SHA
		comment := e.failedComment(failed[ent.ID], sha, ent.PrNumber)
		if len(guilty) == len(entries) {
			comment += fmt.Sprintf("\n\nEvery PR of batch #%d fails this alone, so the cause is probably on `%s`, not in this PR.",
				b.ID, b.TargetBranch)
		}
		e.eject(ctx, b, ent, metrics.ReasonCheckFailed, pg.CheckStateFailure,
			"Check failed: "+failed[ent.ID][0].Name, comment)
	}
	b.CurrentIds = ids(rest)
	if len(rest) == 0 {
		return e.endBlame(ctx, b, &bl, e.next)
	}
	e.setPending(ctx, rest, fmt.Sprintf("Testing batch #%d again without the PR that failed", b.ID))
	return e.endBlame(ctx, b, &bl, e.rebuild)
}

// endBlame stops what is left of the round and hands b to then. A round that
// blamed somebody (found) leaves the next failure to another one.
func (e *Engine) endBlame(ctx context.Context, b *pg.Batch, found *blame, then func(context.Context, *pg.Batch) error) error {
	e.dropBlame(ctx, b)
	blame{Spent: found == nil}.store(b)
	return then(ctx, b)
}

// dropBlame ends a round without a verdict: b's members or build are changing.
func (e *Engine) dropBlame(ctx context.Context, b *pg.Batch) {
	bl := loadBlame(b)
	if len(bl.Runs) == 0 {
		return
	}
	e.stopRuns(ctx, b, bl.Runs)
	blame{Spent: bl.Spent}.store(b)
}

// stopRuns cancels the runs still going and deletes their branches.
func (e *Engine) stopRuns(ctx context.Context, b *pg.Batch, runs []aloneRun) {
	rc, canCancel := e.Forge.(forge.RunCanceller)
	for _, run := range runs {
		if canCancel && run.Result == "" && run.SHA != "" {
			_, err := rc.CancelRuns(ctx, e.Owner, e.Repo, run.Branch, run.SHA)
			logutil.WarnIfErr(err, "run of a PR alone not cancelled", "batch", b.ID, "pr", run.PR)
		}
		logutil.WarnIfErr(e.Forge.DeleteBranch(ctx, e.Owner, e.Repo, run.Branch),
			"delete branch of a PR alone failed", "branch", run.Branch)
	}
}

func (e *Engine) setPending(ctx context.Context, entries []pg.QueueEntry, desc string) {
	for i := range entries {
		logutil.WarnIfErr(e.Forge.SetMQStatus(ctx, e.Owner, e.Repo, entries[i].PrHeadSha, forge.MQStatus{
			State: pg.CheckStatePending, Description: desc, TargetURL: e.prURL(entries[i].PrNumber),
		}), "set mq status failed", "pr", entries[i].PrNumber)
	}
}

package batch_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/queue"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

const unitTests = "test-python (unit-a)"

// aloneCI is a GitHub that runs the failed checks on one PR at a time.
type aloneCI struct {
	*fakeForge
	t        *testing.T
	e        *batch.Engine
	svc      *queue.Service
	ctx      context.Context
	inputs   []map[string]string
	runs     map[int64]string // run id -> branch
	outcomes map[string]forge.RunOutcome
}

func passedRun() forge.RunOutcome { return forge.RunOutcome{Done: true, Conclusion: "success"} }

func failedRun(check string, findings ...string) forge.RunOutcome {
	return forge.RunOutcome{Done: true, Conclusion: "failure", Failed: []forge.FailedCheck{
		{Name: check, URL: "https://ci/job/7", Findings: findings},
	}}
}

// blameSetup builds a batch of prs whose required check is quality-gate.
func blameSetup(t *testing.T, prs ...int64) *aloneCI {
	t.Helper()
	e, f, svc, ctx := setup(t, prs...)
	e.FailFast, e.BlameWorkflow = true, "ci.yml"
	f.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) {
		return []string{"quality-gate"}, nil
	}
	ci := &aloneCI{fakeForge: f, t: t, e: e, svc: svc, ctx: ctx, runs: map[int64]string{}, outcomes: map[string]forge.RunOutcome{}}
	f.StartRunFn = func(_ context.Context, _, _, workflow, branch string, inputs map[string]string) (int64, error) {
		if workflow != "ci.yml" {
			t.Errorf("workflow = %q", workflow)
		}
		id := int64(len(ci.runs) + 1)
		ci.runs[id] = branch
		ci.inputs = append(ci.inputs, inputs)
		return id, nil
	}
	f.RunOutcomeFn = func(_ context.Context, _, _ string, id int64) (forge.RunOutcome, error) {
		return ci.outcomes[ci.runs[id]], nil
	}
	if _, err := e.FormAndBuild(ctx, "main"); err != nil {
		t.Fatal(err)
	}
	return ci
}

func (ci *aloneCI) live() *pg.Batch {
	ci.t.Helper()
	return mustLive(ci.t, ci.svc, ci.ctx, ci.e.RepoID)
}

// fail reports a failed CI job on the batch's build.
func (ci *aloneCI) fail(check string) {
	ci.t.Helper()
	b := ci.live()
	entries, err := ci.svc.GetEntriesByIDs(ci.ctx, b.CurrentIds)
	if err != nil {
		ci.t.Fatal(err)
	}
	if err := ci.e.HandleCheck(ci.ctx, &entries[0], check, actionsRun("failure")); err != nil {
		ci.t.Fatal(err)
	}
}

// alone sets how the two runs of a PR alone on the batch's build n ended.
func (ci *aloneCI) alone(build int, pr int64, first, second forge.RunOutcome) {
	for i, out := range []forge.RunOutcome{first, second} {
		ci.outcomes[fmt.Sprintf("gitea-mq-alone/1-%d/%d-%d", build, pr, i+1)] = out
	}
}

func (ci *aloneCI) poll() {
	ci.t.Helper()
	if err := ci.e.CheckBlame(ci.ctx, "main", ci.live().ID); err != nil {
		ci.t.Fatal(err)
	}
}

func (ci *aloneCI) prs() []int64 {
	ci.t.Helper()
	b := ci.live()
	entries, err := ci.svc.GetEntriesByIDs(ci.ctx, b.CurrentIds)
	if err != nil {
		ci.t.Fatal(err)
	}
	var out []int64
	for _, ent := range entries {
		out = append(out, ent.PrNumber)
	}
	return out
}

func (ci *aloneCI) wantTesting(what string, prs ...int64) {
	ci.t.Helper()
	b := ci.live()
	if batch.Blaming(b) || string(b.Pending) != "[]" || !slices.Equal(ci.prs(), prs) {
		ci.t.Fatalf("%s: testing %v (blaming %t, pending %s), want %v together", what, ci.prs(), batch.Blaming(b), b.Pending, prs)
	}
}

func (ci *aloneCI) wantBisecting(what string) {
	ci.t.Helper()
	if b := ci.live(); batch.Blaming(b) || string(b.Pending) == "[]" {
		ci.t.Fatalf("%s: not bisecting: %+v", what, b)
	}
}

func (ci *aloneCI) comments() map[int64]string {
	out := map[int64]string{}
	for _, c := range ci.CallsTo("Comment") {
		out[c.Args[2].(int64)] = c.Args[3].(string)
	}
	return out
}

func TestBlame_ThePRThatFailsAloneIsEjectedAndTheRestIsTestedTogether(t *testing.T) {
	ci := blameSetup(t, 10, 20, 30, 40, 50)
	ci.FailedChecksFn = func(context.Context, string, string, string) ([]forge.FailedCheck, error) {
		return []forge.FailedCheck{
			{Name: unitTests, Findings: []string{".github:4: 1 test failed", "tests/test_a.py:3: FAILED test_a"}},
			{Name: "quality-gate"},
		}, nil
	}
	ci.fail(unitTests)

	b := ci.live()
	if !batch.Blaming(b) || b.Builds != 1 || len(ci.runs) != 10 {
		t.Fatalf("want two runs of each PR alone, no rebuild: %d runs, %+v", len(ci.runs), b)
	}
	var only []string
	if err := json.Unmarshal([]byte(ci.inputs[0]["only"]), &only); err != nil || !slices.Equal(only, []string{unitTests}) || ci.inputs[0]["base"] != "main" {
		t.Fatalf("inputs = %v (%v), want only the failed job, not the gate that repeats it", ci.inputs[0], err)
	}

	for _, pr := range []int64{10, 20, 40, 50} {
		ci.alone(1, pr, passedRun(), passedRun())
	}
	ci.poll()
	if !batch.Blaming(ci.live()) {
		t.Fatal("decided before #30's runs ended")
	}
	// Another line and another slice of the same job: still the same failure.
	red := failedRun("test-python (unit-c)", "tests/test_a.py:9: FAILED test_a")
	ci.alone(1, 30, red, red)
	ci.poll()

	ci.wantTesting("after the culprit left", 10, 20, 40, 50)
	comments := ci.comments()
	if len(comments) != 1 || !strings.Contains(comments[30], "tests/test_a.py:9") || strings.Contains(comments[30], "probably on") {
		t.Fatalf("comments = %v", comments)
	}
	if n := len(ci.branchesLeft()); n != 0 {
		t.Fatalf("branches left: %v", ci.branchesLeft())
	}
}

func TestBlame_TheCulpritsPlaceStaysEmpty(t *testing.T) {
	ci := blameSetup(t, 10, 20, 30)
	ci.e.BatchMax = 3
	enqueue(t, ci.e, 40)
	ci.fail(unitTests)
	ci.alone(1, 10, passedRun(), passedRun())
	ci.alone(1, 20, failedRun(unitTests, "test_a"), failedRun(unitTests, "test_a"))
	ci.alone(1, 30, passedRun(), passedRun())
	ci.poll()

	ci.e.JoinWindow = time.Hour
	if err := ci.e.JoinLate(context.Background(), "main"); err != nil {
		t.Fatal(err)
	}
	ci.wantTesting("after the culprit left", 10, 30)
}

func (ci *aloneCI) branchesLeft() []string {
	deleted := map[string]bool{}
	for _, c := range ci.CallsTo("DeleteBranch") {
		deleted[c.Args[2].(string)] = true
	}
	var left []string
	for _, b := range ci.runs {
		if !deleted[b] {
			left = append(left, b)
		}
	}
	return left
}

// One red run of two is chance: nobody is thrown out for it.
func TestBlame_AFlakyFailureCostsNobodyTheirPlace(t *testing.T) {
	ci := blameSetup(t, 10, 20, 30)
	ci.fail(unitTests)
	ci.alone(1, 10, failedRun(unitTests), passedRun())
	ci.alone(1, 20, passedRun(), passedRun())
	ci.alone(1, 30, passedRun(), failedRun(unitTests))
	ci.poll()

	ci.wantTesting("after a flaky failure", 10, 20, 30)
	if len(ci.comments()) != 0 {
		t.Fatalf("somebody was told off: %v", ci.comments())
	}

	// It fails again: two of them only fail together, which bisecting finds.
	ci.fail(unitTests)
	ci.wantBisecting("second failure nobody causes alone")
	if len(ci.runs) != 6 {
		t.Fatalf("%d runs, want no second round", len(ci.runs))
	}
}

// Fail-fast hides a second culprit behind the first.
func TestBlame_ASecondCulpritIsFoundInItsOwnRound(t *testing.T) {
	ci := blameSetup(t, 10, 20, 30)
	ci.fail(unitTests)
	ci.alone(1, 10, failedRun(unitTests), failedRun(unitTests))
	ci.alone(1, 20, passedRun(), passedRun())
	ci.alone(1, 30, passedRun(), passedRun())
	ci.poll()
	ci.wantTesting("first culprit", 20, 30)

	ci.fail("web-build / cf-build")
	ci.alone(2, 20, passedRun(), passedRun())
	ci.alone(2, 30, failedRun("web-build / cf-build"), failedRun("web-build / cf-build"))
	ci.poll()
	ci.wantTesting("second culprit", 20)
}

func TestBlame_WhenEveryPRFailsAloneMasterIsNamed(t *testing.T) {
	ci := blameSetup(t, 10, 20)
	ci.fail("scan")
	for _, pr := range []int64{10, 20} {
		ci.alone(1, pr, failedRun("scan"), failedRun("scan"))
	}
	ci.poll()

	if b, _ := ci.svc.GetLiveBatch(ci.ctx, ci.e.RepoID, "main"); b != nil {
		t.Fatalf("batch still live: %+v", b)
	}
	for _, pr := range []int64{10, 20} {
		if !strings.Contains(ci.comments()[pr], "probably on `main`, not in this PR") {
			t.Fatalf("#%d told %q", pr, ci.comments()[pr])
		}
	}
}

func TestBlame_BisectsWhenRunningAloneGivesNoAnswer(t *testing.T) {
	otherFailure := failedRun("detect")
	otherFile := failedRun(unitTests, "tests/test_b.py:1: FAILED test_b")
	cancelled := forge.RunOutcome{Done: true, Conclusion: "cancelled"}
	for name, out := range map[string]forge.RunOutcome{
		"cancelled": cancelled, "another job failed": otherFailure, "another file failed": otherFile,
	} {
		t.Run(name, func(t *testing.T) {
			ci := blameSetup(t, 10, 20)
			ci.FailedChecksFn = func(context.Context, string, string, string) ([]forge.FailedCheck, error) {
				return []forge.FailedCheck{{Name: unitTests, Findings: []string{"tests/test_a.py:3: FAILED"}}}, nil
			}
			ci.fail(unitTests)
			ci.alone(1, 10, out, out)
			ci.alone(1, 20, passedRun(), passedRun())
			ci.poll()
			ci.wantBisecting(name)
			if len(ci.comments()) != 0 {
				t.Fatalf("comments = %v", ci.comments())
			}
		})
	}
}

func TestBlame_BisectsWhenARunCannotBeStarted(t *testing.T) {
	ci := blameSetup(t, 10, 20)
	start := ci.StartRunFn
	ci.StartRunFn = func(ctx context.Context, o, r, w, branch string, in map[string]string) (int64, error) {
		if strings.Contains(branch, "/20-") {
			return 0, &forge.MissingPermissionError{Permission: "actions"}
		}
		return start(ctx, o, r, w, branch, in)
	}
	ci.fail(unitTests)
	ci.wantBisecting("dispatch refused")
	if left := ci.branchesLeft(); len(left) != 0 {
		t.Fatalf("runs left going on %v", left)
	}
}

// The gate alone names no job to repeat, and a build that never finished none.
func TestBlame_BisectsWithoutAFailedJobToRepeat(t *testing.T) {
	ci := blameSetup(t, 10, 20)
	ci.fail("quality-gate")
	ci.wantBisecting("only the gate failed")
	if len(ci.runs) != 0 {
		t.Fatalf("started %v", ci.runs)
	}
}

// A push while PRs run alone changes the batch: the old runs judge nothing.
func TestBlame_AMemberThatLeavesEndsTheRound(t *testing.T) {
	ci := blameSetup(t, 10, 20, 30)
	ci.fail(unitTests)
	ent, err := ci.svc.GetEntry(ci.ctx, ci.e.RepoID, 20)
	if err != nil {
		t.Fatal(err)
	}
	b := ci.live()
	if err := ci.e.OnMemberRemoved(ci.ctx, "main", b.ID, ent.ID); err != nil {
		t.Fatal(err)
	}
	ci.wantTesting("after #20 left", 10, 30)
	if left := ci.branchesLeft(); len(left) != 0 {
		t.Fatalf("runs left going on %v", left)
	}
	for _, pr := range []int64{10, 30} {
		ci.alone(1, pr, failedRun(unitTests), failedRun(unitTests))
	}
	ci.poll()
	ci.wantTesting("old results arrived", 10, 30)
}

// The failed build's other results, a pass included, decide nothing any more,
// also after a restart: the round is on the row.
func TestBlame_TheFailedBuildDecidesNothingMeanwhile(t *testing.T) {
	ci := blameSetup(t, 10, 20)
	ci.fail(unitTests)
	b := ci.live()
	entries, _ := ci.svc.GetEntriesByIDs(ci.ctx, b.CurrentIds)
	for _, c := range []forge.Check{actionsRun("failure"), actionsRun("success")} {
		if err := ci.e.HandleCheck(ci.ctx, &entries[0], "quality-gate", c); err != nil {
			t.Fatal(err)
		}
	}
	if after := ci.live(); !batch.Blaming(after) || after.Builds != b.Builds || len(ci.runs) != 4 {
		t.Fatalf("the failed build still decided: %d runs, %+v", len(ci.runs), after)
	}
	spare, err := ci.e.LiveBranchNames(ci.ctx)
	if err != nil || len(spare) != 5 {
		t.Fatalf("a restart would delete the runs' branches: spares %v, %v", spare, err)
	}
	if err := ci.e.ReconcileLive(ci.ctx); err != nil {
		t.Fatal(err)
	}
	ci.alone(1, 10, failedRun(unitTests), failedRun(unitTests))
	ci.alone(1, 20, passedRun(), passedRun())
	ci.poll()
	ci.wantTesting("after a restart", 20)
}

func TestBlame_AnUnreadableRunIsReadAgain(t *testing.T) {
	ci := blameSetup(t, 10, 20)
	ci.fail(unitTests)
	read := ci.RunOutcomeFn
	ci.RunOutcomeFn = func(context.Context, string, string, int64) (forge.RunOutcome, error) {
		return forge.RunOutcome{}, errors.New("502")
	}
	if err := ci.e.CheckBlame(ci.ctx, "main", ci.live().ID); err == nil {
		t.Fatal("a failed read was swallowed")
	}
	ci.RunOutcomeFn = read
	ci.alone(1, 10, passedRun(), passedRun())
	ci.alone(1, 20, failedRun(unitTests), failedRun(unitTests))
	ci.poll()
	ci.wantTesting("after GitHub answered", 10)
}

func TestBlame_OffByDefault(t *testing.T) {
	ci := blameSetup(t, 10, 20)
	ci.e.BlameWorkflow = ""
	ci.fail(unitTests)
	ci.wantBisecting("no workflow set")
}

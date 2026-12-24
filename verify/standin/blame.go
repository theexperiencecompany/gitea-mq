package standin

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/merge"
	"github.com/theexperiencecompany/tla-go/tla"
)

// Tests is the job behind the gate that fails when the gate does.
const Tests = "tests"

// blaming is GitHub for a queue that tests the PRs of a failed batch alone.
// The other models do without it: every read it adds is one more step.
type blaming struct{ *GitHub }

var (
	_ forge.RunStarter      = blaming{}
	_ forge.FailureReporter = blaming{}
)

func failedTests() []forge.FailedCheck {
	return []forge.FailedCheck{{Name: Tests, Findings: []string{"tests/a.py:1: FAILED"}}}
}

func (g blaming) FailedChecks(_ context.Context, _, _, sha string) ([]forge.FailedCheck, error) {
	return tla.Call(tla.Read("github failed checks", sha), func() ([]forge.FailedCheck, error) {
		if slices.ContainsFunc(g.Runs, func(r Run) bool { return r.SHA == sha && r.Check == Gate && r.Conclusion == "failure" }) {
			return failedTests(), nil
		}
		return nil, nil
	})
}

// StartRun runs the failed checks on a branch. Every branch is a commit of its
// own, so the commit's number is the run's.
func (g blaming) StartRun(_ context.Context, _, _, _, branch string, _ map[string]string) (int64, error) {
	return tla.Call(tla.Write("github start run", branch), func() (int64, error) {
		sha, ok := g.Branches[branch]
		if !ok {
			return 0, fmt.Errorf("no ref %s", branch)
		}
		g.Runs = append(g.Runs, Run{SHA: sha, Check: Gate, Alone: true})
		return strconv.ParseInt(strings.TrimPrefix(sha, "b"), 10, 64)
	})
}

// RunOutcome: a run whose branch is gone was cancelled with it.
func (g blaming) RunOutcome(_ context.Context, _, _ string, id int64) (forge.RunOutcome, error) {
	sha := fmt.Sprintf("b%d", id)
	return tla.Call(tla.Read("github get run", sha), func() (forge.RunOutcome, error) {
		i := slices.IndexFunc(g.Runs, func(r Run) bool { return r.SHA == sha && r.Alone })
		if i < 0 {
			return forge.RunOutcome{Done: true, Conclusion: "cancelled"}, nil
		}
		r := &g.Runs[i]
		if r.Conclusion == "" {
			if tla.Choose("run alone on "+sha, "still running", "finished") == "still running" {
				return forge.RunOutcome{}, nil
			}
			g.finish(r)
		}
		out := forge.RunOutcome{Done: true, Conclusion: r.Conclusion}
		if r.Conclusion == "failure" {
			out.Failed = failedTests()
		}
		return out, nil
	})
}

// fluke lets a run fail though nothing is wrong. Not the build of a single PR:
// the queue ejects on that one run, with or without blaming.
func (g *GitHub) fluke(r *Run) bool {
	c := g.Commits[r.SHA]
	several := len(c.Tree)-len(g.Commits[c.On].Tree) > 1
	if g.Flukes == 0 || !(r.Alone || several) || !tla.Choose("CI on "+r.SHA+" fails for no reason", false, true) {
		return false
	}
	g.Flukes--
	return true
}

// LeftAlone reports whether a branch or run of a PR alone is still around.
func (g *GitHub) LeftAlone() bool {
	for b := range g.Branches {
		if strings.HasPrefix(b, merge.AlonePrefix) {
			return true
		}
	}
	return false
}

package standin

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/merge"
	"github.com/Mic92/gitea-mq/internal/store/pg"
	"github.com/theexperiencecompany/tla-go/tla"
)

const (
	Owner, Repo = "acme", "app"
	Master      = "master"
	Label       = "merge-queue"
	// Gate and Title are the checks master requires, as GAIA's master does.
	Gate  = "quality-gate"
	Title = "Validate PR Title"
	appID = 15368
)

// Change is one version of a PR's code.
type Change struct {
	PR      int64
	Version int
}

func (c Change) String() string { return fmt.Sprintf("%c%d", rune('A'+c.PR-1), c.Version) }

// Commit is a commit by what it contains: the changes on master, in order.
// Its tree is its content, so two commits with the same changes share a tree.
type Commit struct {
	Tree []Change
	// On is the commit it was written on.
	On string
}

// PR is a pull request on GitHub.
type PR struct {
	Version int
	Open    bool
	Merged  bool
	Labeled bool
	// Waits: a maintainer will label it, sooner or later.
	Waits bool
	// On is the PR below it in a stack, 0 for none; Holds is the version of
	// that PR its branch contains.
	On    int64
	Holds int
	// Thread is an unresolved review thread and TitleRed a red title check:
	// master's rules forbid merging either.
	Thread, TitleRed bool
	// Conflict: it does not merge into its base. NoChecks: GitHub started no CI
	// on its head, as it does for a conflict that was there when it was pushed.
	Conflict, NoChecks bool
}

// Run is one required check of one pushed batch commit.
type Run struct {
	SHA   string
	Check string
	// Conclusion is "" while it runs.
	Conclusion string
	// Delivered is set once GitHub sent the webhook.
	Delivered bool
	// Alone is a run of only the failed checks on one PR (blame.go); it says
	// nothing about the others, so it makes no build green.
	Alone bool
}

// GitHub is the repository, its PRs, and CI runs.
//
// Not modelled, because it changes nothing the queue decides on: commit
// statuses, mirrored checks and comments are accepted and dropped, except that
// a comment blaming a PR for a red build is remembered.
type GitHub struct {
	PRs      map[int64]*PR
	Commits  map[string]Commit
	MasterAt string
	Branches map[string]string
	Runs     []Run
	Pushes   int
	// PushesLeft is how many commits authors may still push.
	PushesLeft int

	// Refs lists the commits the queue's database names.
	Refs func() []string
	// Green holds the content of every build that passed, for the rules.
	Green map[string]bool

	// Broken are the sets of changes that make CI red together.
	Broken [][]Change
	// Flukes is how many runs may still fail for no reason (blame.go).
	Flukes int

	// Untested lists merges that left master in a state no green build of
	// the queue contained; Blamed lists PRs ejected for a red build that is
	// green with only them on master.
	Untested []string
	Blamed   []string
	// Forbidden lists merges the rules of master did not allow. The queue's App
	// bypasses them, so GitHub does not object.
	Forbidden []string
	// Untrue lists statuses that say something is running when nothing is.
	Untrue []string

	// Merging is the stack merge GitHub runs in the background: the top PR,
	// 0 when none, and whether the last one failed.
	Merging int64
	Pinned  string // the top's head it was asked for
	Failed  bool
	// Refused: GitHub failed a stack merge for reasons of its own, though the
	// stack was as asked for. Its author has to look.
	Refused bool
	// Ticket is the PR whose last request the process still holds the id of, 0
	// for none; without it the result can't be read. A restart loses it.
	Ticket int64
	// Slow lets that merge outlast the queue's patience.
	Slow bool
}

func NewGitHub() *GitHub {
	return &GitHub{PRs: map[int64]*PR{}, Commits: map[string]Commit{"m0": {}}, MasterAt: "m0", Branches: map[string]string{}, Green: map[string]bool{}}
}

func (g *GitHub) Red(tree []Change) bool {
	return slices.ContainsFunc(g.Broken, func(set []Change) bool {
		return !slices.ContainsFunc(set, func(c Change) bool { return !slices.Contains(tree, c) })
	})
}

// members lists the unmerged PRs of n's stack up to n, bottom first.
func (g *GitHub) members(n int64) []int64 {
	var out []int64
	for ; n != 0 && !g.PRs[n].Merged; n = g.PRs[n].On {
		out = append([]int64{n}, out...)
	}
	return out
}

func (g *GitHub) stacked(n int64) bool {
	return g.PRs[n].On != 0 || slices.ContainsFunc(slices.Collect(maps.Values(g.PRs)), func(p *PR) bool { return p.On == n })
}

// Object is a reviewer or a title check turning against PR n while its batch
// tests. After the batch is green it may come too late for the queue to see,
// so it only happens before.
func (g *GitHub) Object(n int64, thread bool) {
	p := g.PRs[n]
	if !p.Open || g.InGreen(n) {
		return
	}
	if thread {
		p.Thread = true
	} else {
		p.TitleRed = true
	}
}

// Idle reports whether no labelled PR is left to merge.
func (g *GitHub) Idle() bool {
	return !slices.ContainsFunc(slices.Collect(maps.Values(g.PRs)), func(p *PR) bool { return p.Open && (p.Labeled || p.Waits) })
}

// InGreen reports whether a build that passed every check holds PR n's change.
func (g *GitHub) InGreen(n int64) bool {
	for sha, c := range g.Commits {
		if !strings.HasPrefix(sha, "b") || !slices.Contains(c.Tree, changeOf(g.head(n))) {
			continue
		}
		if !slices.ContainsFunc(g.Runs, func(r Run) bool { return r.SHA == sha && r.Conclusion != "success" }) {
			return true
		}
	}
	return false
}

// land puts PRs on master in one step.
func (g *GitHub) land(prs ...int64) {
	tree := slices.Clone(g.Commits[g.MasterAt].Tree)
	for _, n := range prs {
		p := g.PRs[n]
		tree = append(tree, changeOf(g.head(n)))
		p.Open, p.Merged = false, true
		if p.Thread || p.TitleRed {
			g.Forbidden = append(g.Forbidden, g.head(n))
		}
	}
	on := g.MasterAt
	g.MasterAt = fmt.Sprintf("m%d", len(tree))
	g.Commits[g.MasterAt] = Commit{Tree: tree, On: on}
	if !g.tested(tree) {
		g.Untested = append(g.Untested, fmt.Sprint(tree))
	}
}

// holds reports whether a PR's branch, at head, contains another PR's head.
func (g *GitHub) holds(head, below string) bool {
	want := changeOf(below)
	for n := changeOf(head).PR; g.PRs[n] != nil && g.PRs[n].On != 0 && g.PRs[n].Holds != 0; n = g.PRs[n].On {
		if (Change{g.PRs[n].On, g.PRs[n].Holds}) == want {
			return true
		}
	}
	return false
}

// Link puts top on below in a stack, as `gh stack link` does: no branch
// changes, so top does not contain below.
func (g *GitHub) Link(below, top int64) {
	if g.PRs[below].Open && g.PRs[top].Open {
		g.PRs[top].On = below
	}
}

// linear reports whether each member of the stack contains the one below as it
// is now.
func (g *GitHub) linear(top int64) bool {
	return !slices.ContainsFunc(g.members(top), func(n int64) bool {
		below := g.PRs[n].On
		return below != 0 && !g.PRs[below].Merged && g.PRs[n].Holds != g.PRs[below].Version
	})
}

// settle decides, when the queue looks, whether a stack merge running in the
// background has ended.
func (g *GitHub) settle() {
	if g.Merging == 0 {
		return
	}
	ends := []string{"merged", "failed"}
	// Live, sandbox #119: "Stack needs to be rebased: PR #118's branch is not a
	// linear descendant of PR #117's branch."
	if g.head(g.Merging) != g.Pinned || !g.linear(g.Merging) {
		ends = ends[1:]
	}
	if g.Slow {
		ends = append(ends, "still running")
	}
	switch tla.Choose("the background stack merge", ends...) {
	case "merged":
		g.land(g.members(g.Merging)...)
		g.Merging, g.Pinned = 0, ""
	case "failed":
		g.Refused = g.Refused || len(ends) > 1 && ends[0] == "merged"
		g.Merging, g.Pinned, g.Failed = 0, "", true
	}
}

func (g *GitHub) head(n int64) string { return Change{n, g.PRs[n].Version}.String() }

func changeOf(head string) Change {
	c := Change{PR: int64(head[0]-'A') + 1}
	_, _ = fmt.Sscan(head[1:], &c.Version)
	return c
}

// finish ends a CI run: red when the commit holds changes that break CI.
func (g *GitHub) finish(r *Run) {
	r.Conclusion = "success"
	if r.Check == Gate && (g.Red(g.Commits[r.SHA].Tree) || g.fluke(r)) {
		r.Conclusion = "failure"
		return
	}
	if !r.Alone && !slices.ContainsFunc(g.Runs, func(o Run) bool { return o.SHA == r.SHA && o.Conclusion != "success" }) {
		g.Green[fmt.Sprint(g.Commits[r.SHA].Tree)] = true
	}
}

// Webhook returns the slot-th check run of check whose webhook is still to
// come, finishing it if it runs. watched limits it to commits whose results
// the queue would look at; the others change nothing.
//
// CI has no action of its own. When a run finishes can only be seen through a
// webhook or by reading the checks, so that is where it is decided.
func (g *GitHub) Webhook(check string, slot int, watched func(sha string) bool) (Run, bool) {
	for i := range g.Runs {
		r := &g.Runs[i]
		if r.Check != check || r.Delivered || !watched(r.SHA) {
			continue
		}
		if slot > 0 {
			slot--
			continue
		}
		if r.Conclusion == "" {
			g.finish(r)
		}
		r.Delivered = true
		return *r, true
	}
	return Run{}, false
}

// forget drops what nothing can ask about any more, so that how a state was
// reached is not part of it: runs of builds that were replaced, and commits
// that no branch, batch or kept commit is built on.
func (g *GitHub) forget() {
	keep := map[string]bool{}
	mark := func(sha string) {
		for ; sha != "" && !keep[sha]; sha = g.Commits[sha].On {
			keep[sha] = true
		}
	}
	mark(g.MasterAt)
	for _, sha := range g.Branches {
		mark(sha)
	}
	refs := g.Refs()
	for _, sha := range refs {
		mark(sha)
	}
	for sha := range g.Commits {
		if !keep[sha] {
			delete(g.Commits, sha)
		}
	}
	g.Runs = slices.DeleteFunc(slices.Clone(g.Runs), func(r Run) bool {
		return !slices.Contains(refs, r.SHA) && !slices.Contains(slices.Collect(maps.Values(g.Branches)), r.SHA)
	})
}

// notice decides, when the queue looks at a PR, whether it was labelled and
// whether its author has pushed a commit since.
func (g *GitHub) notice(n int64) {
	if p := g.PRs[n]; p.Waits && tla.Choose("a maintainer has labelled PR "+strconv.FormatInt(n, 10), false, true) {
		p.Waits, p.Labeled = false, true
	}
	if p := g.PRs[n]; p != nil && g.PushesLeft > 0 && p.Open && tla.Maybe("the author has pushed to PR", n) {
		g.PushesLeft--
		p.Version++
	}
}

// tested reports whether a build that passed every required check starts with
// exactly this tree.
func (g *GitHub) tested(tree []Change) bool {
	want := strings.TrimSuffix(fmt.Sprint(tree), "]")
	for green := range g.Green {
		if rest, ok := strings.CutPrefix(green, want); ok && (rest[0] == ']' || rest[0] == ' ') {
			return true
		}
	}
	return false
}

func (g *GitHub) pr(n int64) *forge.PR {
	p := g.PRs[n]
	out := &forge.PR{
		Number: n, Title: "PR", State: "open", Merged: p.Merged, HeadBranch: fmt.Sprintf("pr-%d", n), HeadSHA: g.head(n),
		BaseBranch: Master,
	}
	if !p.Open {
		out.State = "closed"
	}
	if p.Labeled {
		out.Labels = []string{Label}
	}
	if p.On != 0 && !g.PRs[p.On].Merged {
		out.BaseBranch = fmt.Sprintf("pr-%d", p.On)
	}
	return out
}

func (g *GitHub) Kind() forge.Kind                            { return forge.KindGithub }
func (g *GitHub) Capabilities() forge.Capabilities            { return forge.Capabilities{StatusWebhook: true} }
func (g *GitHub) RepoHTMLURL(string, string) string           { return "" }
func (g *GitHub) BranchHTMLURL(string, string, string) string { return "" }
func (g *GitHub) EnsureRepoSetup(context.Context, string, string, forge.SetupConfig) error {
	return nil
}

// SetMQStatus is dropped, but what it says to a PR's author must be true.
func (g *GitHub) SetMQStatus(_ context.Context, _, _, sha string, st forge.MQStatus) error {
	saysRunning := strings.Contains(st.Description, "checks are running") || strings.HasPrefix(st.Description, "Waiting for this PR's checks")
	if !saysRunning {
		return nil
	}
	n := changeOf(sha).PR
	if _, after, ok := strings.Cut(st.Description, "member #"); ok {
		_, _ = fmt.Sscanf(after, "%d", &n)
	}
	// Every PR here either has finished checks or none at all.
	return tla.Do(tla.Write("github status", st.Description).Reliable(), func() error {
		g.Untrue = append(g.Untrue, fmt.Sprintf("%s: %s", g.head(n), st.Description))
		return nil
	})
}
func (g *GitHub) MirrorCheck(context.Context, string, string, string, string, forge.Check) error {
	return nil
}

func (g *GitHub) ListOpenPRs(context.Context, string, string) ([]forge.PR, error) {
	return tla.Call(tla.Read("github list open PRs"), func() ([]forge.PR, error) {
		var out []forge.PR
		for n := int64(1); n <= int64(len(g.PRs)); n++ {
			g.notice(n)
			if g.PRs[n].Open {
				out = append(out, *g.pr(n))
			}
		}
		return out, nil
	})
}

func (g *GitHub) GetPR(_ context.Context, _, _ string, n int64) (*forge.PR, error) {
	return tla.Call(tla.Read("github get PR", n), func() (*forge.PR, error) {
		g.settle()
		g.notice(n)
		// Only this endpoint says whether the PR merges; the list does not.
		pr := g.pr(n)
		merges := !g.PRs[n].Conflict
		pr.Mergeable = &merges
		pr.MergeableState = map[bool]string{true: "clean", false: "dirty"}[merges]
		return pr, nil
	})
}

func (g *GitHub) GetRequiredChecks(context.Context, string, string, string) ([]string, error) {
	return []string{Gate, Title}, nil
}

func (g *GitHub) RequiredCheckApps(context.Context, string, string, string) (map[string]int64, error) {
	return map[string]int64{Gate: appID, Title: appID}, nil
}

func (g *GitHub) check(conclusion string) forge.Check {
	c := forge.Check{State: pg.CheckStatePending, App: forge.GithubActionsApp, AppID: appID, Conclusion: conclusion}
	switch conclusion {
	case "success":
		c.State = pg.CheckStateSuccess
	case "failure":
		c.State = pg.CheckStateFailure
	case "cancelled":
		c.State = pg.CheckStateError
	}
	return c
}

// GetCheckStates: a PR's own checks are green, unless its title check went red
// or GitHub started none; a batch commit has what its runs reported.
func (g *GitHub) GetCheckStates(_ context.Context, _, _, sha string) (map[string]forge.Check, error) {
	if !strings.HasPrefix(sha, "b") {
		return tla.Call(tla.Read("github get checks", sha), func() (map[string]forge.Check, error) {
			p := g.PRs[changeOf(sha).PR]
			switch {
			case p.NoChecks:
				return nil, nil
			case p.TitleRed:
				return map[string]forge.Check{Gate: g.check("success"), Title: g.check("failure")}, nil
			}
			return map[string]forge.Check{Gate: g.check("success"), Title: g.check("success")}, nil
		})
	}
	return tla.Call(tla.Read("github get checks", sha), func() (map[string]forge.Check, error) {
		out := map[string]forge.Check{}
		for i := range g.Runs {
			r := &g.Runs[i]
			if r.SHA == sha {
				if r.Conclusion == "" && tla.Choose("CI on "+sha+": "+r.Check, "still running", "finished") == "finished" {
					g.finish(r)
				}
				out[r.Check] = g.check(r.Conclusion)
			}
		}
		return out, nil
	})
}

func (g *GitHub) BuildLinear(_ context.Context, _, _, base string, picks []forge.Pick, branch string) (string, []forge.MergeStep, error) {
	type built struct {
		tip   string
		steps []forge.MergeStep
	}
	heads := make([]string, len(picks))
	for i, p := range picks {
		heads[i] = p.Head
	}
	b, err := tla.Call(tla.Write("github push "+branch, base, heads), func() (built, error) {
		g.settle()
		at := g.MasterAt
		if base != Master {
			at = g.Branches[base]
		}
		tree := slices.Clone(g.Commits[at].Tree)
		b := built{steps: make([]forge.MergeStep, len(picks))}
		for i, p := range picks {
			c := changeOf(p.Head)
			if slices.Contains(tree, c) {
				b.steps[i].Err = fmt.Errorf("%s is already contained in the target", p.Head)
				continue
			}
			tree = append(tree, c)
			b.tip = "built"
		}
		if b.tip == "" {
			return b, nil
		}
		g.Pushes++
		b.tip = fmt.Sprintf("b%d", g.Pushes)
		g.Commits[b.tip] = Commit{Tree: tree, On: at}
		g.Branches[branch] = b.tip
		// CI starts on the queue's own branches only.
		if strings.HasPrefix(branch, merge.BranchPrefix) {
			g.Runs = append(g.Runs, Run{SHA: b.tip, Check: Gate}, Run{SHA: b.tip, Check: Title})
		}
		g.forget()
		return b, nil
	})
	return b.tip, b.steps, err
}

func (g *GitHub) SquashMerge(_ context.Context, _, _ string, n int64, head string) (string, error) {
	return tla.Call(tla.Write("github squash-merge", n, head), func() (string, error) {
		g.notice(n)
		p := g.PRs[n]
		if !p.Open {
			return "", &forge.MergeRefusedError{Number: n, Status: 405, Message: "Pull Request is not mergeable"}
		}
		// Live, GAIA batch 49.
		if g.stacked(n) {
			return "", &forge.MergeRefusedError{Number: n, Status: 403, Message: "Merging stacked PRs via this endpoint is not supported. " +
				"Use the asynchronous merge endpoint instead."}
		}
		if g.head(n) != head {
			return "", &forge.MergeRefusedError{Number: n, Status: 409, Message: "Head branch was modified. Review and try the merge again."}
		}
		g.land(n)
		return g.MasterAt, nil
	})
}

// SquashMergeStack asks for a merge that GitHub runs later. Only the top PR's
// head is pinned: the members below land at whatever head they have then.
func (g *GitHub) SquashMergeStack(_ context.Context, _, _ string, top int64, head string) error {
	return tla.Do(tla.Write("github stack merge", top, head), func() error {
		// Live, sandbox #198: 200 {"status":"merged"}, "Pull request is already merged."
		if g.PRs[top].Merged {
			return nil
		}
		// A request in flight is answered 409 with its id, which the caller keeps.
		if g.Merging == top {
			g.Ticket = top
			return nil
		}
		if g.head(top) != head {
			return &forge.MergeRefusedError{Number: top, Status: 409, Message: "Head branch was modified"}
		}
		g.Merging, g.Pinned, g.Failed, g.Ticket = top, head, false, top
		return nil
	})
}

func (g *GitHub) MergeID(_, _ string, n int64) string {
	if g.Ticket != n {
		return ""
	}
	return fmt.Sprintf("m%d", n)
}

func (g *GitHub) ResumeMerge(_, _ string, n int64, _ string) { g.Ticket = n }

func (g *GitHub) LastMergeResult(_ context.Context, _, _ string, n int64) (*forge.MergeResult, error) {
	return tla.Call(tla.Read("github stack merge result"), func() (*forge.MergeResult, error) {
		g.settle()
		switch {
		case g.Ticket != n:
			return nil, nil
		case g.Merging != 0:
			return &forge.MergeResult{Status: forge.MergePending}, nil
		case g.Failed:
			return &forge.MergeResult{Status: forge.MergeFailed, Message: "rule violations found"}, nil
		}
		return &forge.MergeResult{Status: forge.MergeMerged}, nil
	})
}

func (g *GitHub) ResolveStack(_ context.Context, _, _ string, n int64) (*forge.Stack, error) {
	return tla.Call(tla.Read("github read stack", n), func() (*forge.Stack, error) {
		g.settle()
		if !g.stacked(n) {
			return nil, nil
		}
		at := n
		for up := true; up; {
			up = false
			for k := int64(1); k <= int64(len(g.PRs)); k++ {
				if g.PRs[k].On == at {
					at, up = k, true
				}
			}
		}
		out := &forge.Stack{BaseBranch: Master}
		for ; at != 0; at = g.PRs[at].On {
			g.notice(at)
			out.PRs = append([]forge.StackPR{{Number: at, HeadSHA: g.head(at), Merged: g.PRs[at].Merged}}, out.PRs...)
		}
		return out, nil
	})
}

// MergeBlockers says what GitHub's rules would hold against each PR.
func (g *GitHub) MergeBlockers(_ context.Context, _, _, _ string, ns []int64) (map[int64][]string, error) {
	return tla.Call(tla.Read("github read merge blockers", ns), func() (map[int64][]string, error) {
		out := map[int64][]string{}
		for _, n := range ns {
			if g.PRs[n].Thread {
				out[n] = append(out[n], "1 unresolved review thread")
			}
			if g.PRs[n].Conflict {
				out[n] = append(out[n], "merge conflict")
			}
		}
		return out, nil
	})
}

// CommitTree never changes for a commit, so reading it is not a step.
func (g *GitHub) CommitTree(_ context.Context, _, _, sha string) (string, error) {
	c, ok := g.Commits[sha]
	if !ok {
		panic("stand-in: commit " + sha + " was forgotten too early")
	}
	return fmt.Sprint(c.Tree), nil
}

func (g *GitHub) BranchSHA(_ context.Context, _, _, branch string) (string, error) {
	return tla.Call(tla.Read("github read branch", branch), func() (string, error) {
		g.settle()
		if branch == Master {
			return g.MasterAt, nil
		}
		return g.Branches[branch], nil
	})
}

// IsUpToDate reports whether head contains the tip of base. The queue's own
// commits never reach master by hash: GitHub writes new ones.
func (g *GitHub) IsUpToDate(_ context.Context, _, _, base, head string) (bool, error) {
	return tla.Call(tla.Read("github compare", base, head), func() (bool, error) {
		g.settle()
		if base != Master {
			return g.holds(head, base), nil
		}
		for at := head; at != ""; at = g.Commits[at].On {
			if at == g.MasterAt {
				return true, nil
			}
		}
		return false, nil
	})
}

func (g *GitHub) DeleteBranch(_ context.Context, _, _, branch string) error {
	return tla.Do(tla.Write("github delete branch", branch), func() error {
		delete(g.Branches, branch)
		g.forget()
		return nil
	})
}

func (g *GitHub) ListBranches(context.Context, string, string) ([]string, error) {
	return tla.Call(tla.Read("github list branches"), func() ([]string, error) {
		var out []string
		for b := range g.Branches {
			out = append(out, b)
		}
		slices.Sort(out)
		return out, nil
	})
}

// CancelRuns cancels what still runs; GitHub reports it as cancelled.
func (g *GitHub) CancelRuns(_ context.Context, _, _, branch, sha string) (int, error) {
	return tla.Call(tla.Write("github cancel runs", sha), func() (int, error) {
		n := 0
		for i := range g.Runs {
			if r := &g.Runs[i]; r.SHA == sha && r.Conclusion == "" {
				r.Conclusion = "cancelled"
				n++
			}
		}
		return n, nil
	})
}

func (g *GitHub) MergeLabelAdder(context.Context, string, string, int64, string) (string, bool, error) {
	return "maintainer", true, nil
}

func (g *GitHub) RemoveLabel(_ context.Context, _, _ string, n int64, _ string) error {
	return tla.Do(tla.Write("github remove label", n), func() error {
		g.PRs[n].Labeled = false
		return nil
	})
}

func (g *GitHub) CancelAutoMerge(context.Context, string, string, int64) error { return nil }

// Comment is dropped, but a PR told that its build is red must be the one
// that breaks it.
func (g *GitHub) Comment(_ context.Context, _, _ string, n int64, body string) error {
	if !strings.Contains(body, "Check failed") && !strings.Contains(body, "these jobs failed") {
		return nil
	}
	return tla.Do(tla.Write("github comment: build red", n).Reliable(), func() error {
		for v := 1; v <= g.PRs[n].Version; v++ {
			if g.Red(append(slices.Clone(g.Commits[g.MasterAt].Tree), Change{n, v})) {
				return nil
			}
		}
		g.Blamed = append(g.Blamed, g.head(n))
		return nil
	})
}

func (g *GitHub) CreateMergeBranch(context.Context, string, string, string, string, string) (string, bool, error) {
	panic("stand-in: squash-each mode builds linear batches")
}

func (g *GitHub) MergeInto(context.Context, string, string, string, string) (string, bool, error) {
	panic("stand-in: squash-each mode builds linear batches")
}

func (g *GitHub) FastForward(context.Context, string, string, string, string) error {
	panic("stand-in: squash-each mode never fast-forwards")
}

func (g *GitHub) MergePR(context.Context, string, string, int64) error {
	panic("stand-in: squash-each mode merges with SquashMerge")
}

func (g *GitHub) ClosePR(context.Context, string, string, int64) error {
	panic("stand-in: squash-each mode never closes a PR")
}

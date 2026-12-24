package github

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"

	gh "github.com/google/go-github/v84/github"

	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/gitcache"
)

var (
	_ forge.Forge              = (*githubForge)(nil)
	_ forge.StackResolver      = (*githubForge)(nil)
	_ forge.MergeBlockerFinder = (*githubForge)(nil)
	_ forge.MergeResulter      = (*githubForge)(nil)
	_ forge.LinearBuilder      = (*githubForge)(nil)
	_ forge.SquashLander       = (*githubForge)(nil)
	_ forge.RunCanceller       = (*githubForge)(nil)
	_ forge.FailureReporter    = (*githubForge)(nil)
)

type githubForge struct {
	app       *App
	htmlURL   string // https://github.com or GHES web root
	gitURL    string // clone URL root; defaults to htmlURL
	gitCache  *gitcache.Cache
	checkRuns checkRunCache

	asyncMerges sync.Map // "owner/name#n" -> UUID of the last merge-async request
	labels      sync.Map
}

// Option configures NewForge.
type Option func(*githubForge)

// WithGitCache lets the forge build linear batch branches in cache.
func WithGitCache(c *gitcache.Cache) Option {
	return func(f *githubForge) { f.gitCache = c }
}

// WithGitURL overrides the clone URL root (<root>/<owner>/<name>.git), which
// defaults to the web root. Tests point it at local bare repositories.
func WithGitURL(root string) Option {
	return func(f *githubForge) { f.gitURL = root }
}

// NewForge wraps a GitHub App as a forge. htmlURL is the user-facing web root
// (distinct from the API base URL); empty defaults to github.com.
func NewForge(app *App, htmlURL string, opts ...Option) forge.Forge {
	f := &githubForge{app: app, htmlURL: cmp.Or(htmlURL, "https://github.com")}
	for _, o := range opts {
		o(f)
	}
	f.gitURL = cmp.Or(f.gitURL, f.htmlURL)
	return f
}

// BuildLinear builds the batch branch in the git cache and pushes it once,
// authenticated as the App installation.
func (f *githubForge) BuildLinear(ctx context.Context, owner, name, base string, picks []forge.Pick, branch string) (string, []forge.MergeStep, error) {
	if f.gitCache == nil {
		return "", nil, errors.New("github: linear batches need a git cache (WithGitCache)")
	}
	token, err := f.app.RepoToken(ctx, owner, name)
	if err != nil {
		return "", nil, fmt.Errorf("installation token for %s/%s: %w", owner, name, err)
	}
	basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + token))
	auth := &gitcache.Auth{Prefix: f.gitURL + "/", Header: "Authorization: Basic " + basic, Secret: token}
	url := fmt.Sprintf("%s/%s/%s.git", f.gitURL, owner, name)
	return f.gitCache.BuildLinearBranch(ctx, url, auth, owner, name, base, picks, branch)
}

func (f *githubForge) Kind() forge.Kind { return forge.KindGithub }

func (f *githubForge) Capabilities() forge.Capabilities {
	return forge.Capabilities{StatusWebhook: true}
}

func (f *githubForge) RepoHTMLURL(owner, name string) string {
	return fmt.Sprintf("%s/%s/%s", f.htmlURL, owner, name)
}

func (f *githubForge) BranchHTMLURL(owner, name, branch string) string {
	return fmt.Sprintf("%s/%s/%s/tree/%s", f.htmlURL, owner, name, branch)
}

func toForgePR(p *gh.PullRequest) forge.PR {
	var labels []string
	for _, l := range p.Labels {
		labels = append(labels, l.GetName())
	}
	return forge.PR{
		Labels:           labels,
		Number:           int64(p.GetNumber()),
		Title:            p.GetTitle(),
		State:            p.GetState(),
		Merged:           p.GetMerged(),
		AuthorLogin:      p.GetUser().GetLogin(),
		HeadBranch:       p.GetHead().GetRef(),
		HeadSHA:          p.GetHead().GetSHA(),
		BaseBranch:       p.GetBase().GetRef(),
		HTMLURL:          p.GetHTMLURL(),
		AutoMergeEnabled: p.GetAutoMerge() != nil,
		Draft:            p.GetDraft(),
		MergeableState:   p.GetMergeableState(),
		Mergeable:        p.Mergeable,
	}
}

func (f *githubForge) MergeLabelAdder(ctx context.Context, owner, name string, number int64, label string) (string, bool, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return "", false, err
	}
	var login string
	for ev, err := range c.Issues.ListIssueEventsIter(ctx, owner, name, int(number), &gh.ListOptions{PerPage: 100}) {
		if err != nil {
			return "", false, err
		}
		if ev.GetEvent() == "labeled" && strings.EqualFold(ev.GetLabel().GetName(), label) {
			login = ev.GetActor().GetLogin()
		}
	}
	if login == "" {
		return "", false, nil
	}
	perm, resp, err := c.Repositories.GetPermissionLevel(ctx, owner, name, login)
	if err != nil {
		if resp != nil && resp.StatusCode == http.StatusNotFound {
			return login, false, nil
		}
		return login, false, err
	}
	// Maintain reports as "write" and triage as "read".
	p := perm.GetPermission()
	return login, p == "write" || p == "admin", nil
}

func (f *githubForge) ListOpenPRs(ctx context.Context, owner, name string) ([]forge.PR, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return nil, err
	}
	var out []forge.PR
	opts := &gh.PullRequestListOptions{State: "open", ListOptions: gh.ListOptions{PerPage: 100}}
	for p, err := range c.PullRequests.ListIter(ctx, owner, name, opts) {
		if err != nil {
			return nil, err
		}
		out = append(out, toForgePR(p))
	}
	return out, nil
}

func (f *githubForge) GetPR(ctx context.Context, owner, name string, number int64) (*forge.PR, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return nil, err
	}
	p, _, err := c.PullRequests.Get(ctx, owner, name, int(number))
	if err != nil {
		return nil, err
	}
	fp := toForgePR(p)
	return &fp, nil
}

func (f *githubForge) SetMQStatus(ctx context.Context, owner, name, sha string, st forge.MQStatus) error {
	status, concl := checkRunFields(string(st.State))
	return f.upsertCheckRun(ctx, owner, name, sha, forge.MQContext, status, concl, st.Description, st.TargetURL)
}

func (f *githubForge) MirrorCheck(ctx context.Context, owner, name, sha, checkContext string, c forge.Check) error {
	status, concl := checkRunFields(string(c.State))
	return f.upsertCheckRun(ctx, owner, name, sha, checkContext, status, concl, c.Description, c.TargetURL)
}

func (f *githubForge) GetRequiredChecks(ctx context.Context, owner, name, branch string) ([]string, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return nil, err
	}
	rules, _, err := c.Repositories.GetRulesForBranch(ctx, owner, name, branch, nil)
	if err != nil {
		return nil, err
	}
	var contexts []string
	for _, r := range rules.RequiredStatusChecks {
		for _, sc := range r.Parameters.RequiredStatusChecks {
			contexts = append(contexts, sc.Context)
		}
	}

	// Classic branch protection is separate from rulesets:
	// 404 means the branch is unprotected.
	rsc, resp, err := c.Repositories.GetRequiredStatusChecks(ctx, owner, name, branch)
	if err != nil && (resp == nil || resp.StatusCode != http.StatusNotFound) {
		return nil, fmt.Errorf("get branch protection checks for %s: %w", branch, err)
	}
	if err == nil && rsc.Contexts != nil {
		contexts = append(contexts, *rsc.Contexts...)
	}

	var out []string
	seen := map[string]bool{}
	for _, c := range contexts {
		if !forge.IsOwnContext(c) && !seen[c] {
			seen[c] = true
			out = append(out, c)
		}
	}
	return out, nil
}

// RequiredCheckApps returns the App each required check of branch is pinned
// to (integration_id in a ruleset, app_id in classic protection; -1 is any).
func (f *githubForge) RequiredCheckApps(ctx context.Context, owner, name, branch string) (map[string]int64, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return nil, err
	}
	rules, _, err := c.Repositories.GetRulesForBranch(ctx, owner, name, branch, nil)
	if err != nil {
		return nil, err
	}
	apps := map[string]int64{}
	for _, r := range rules.RequiredStatusChecks {
		for _, sc := range r.Parameters.RequiredStatusChecks {
			if id := sc.IntegrationID; id != nil && *id > 0 {
				apps[sc.Context] = *id
			}
		}
	}
	rsc, resp, err := c.Repositories.GetRequiredStatusChecks(ctx, owner, name, branch)
	if err != nil {
		if resp != nil && resp.StatusCode == http.StatusNotFound {
			return apps, nil
		}
		return nil, fmt.Errorf("get branch protection checks for %s: %w", branch, err)
	}
	if rsc.Checks != nil {
		for _, sc := range *rsc.Checks {
			if id := sc.AppID; id != nil && *id > 0 {
				apps[sc.Context] = *id
			}
		}
	}
	return apps, nil
}

func (f *githubForge) GetCheckStates(ctx context.Context, owner, name, sha string) (map[string]forge.Check, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return nil, err
	}
	out := map[string]forge.Check{}
	latestRunIDs := map[string]int64{}

	opts := &gh.ListCheckRunsOptions{ListOptions: gh.ListOptions{PerPage: 100}}
	for cr, err := range c.Checks.ListCheckRunsForRefIter(ctx, owner, name, sha, opts) {
		if err != nil {
			return nil, err
		}
		// gitea-mq/* mirrors are kept on purpose: stale-mirror cleanup needs them.
		if cr.GetName() == forge.MQContext {
			continue
		}
		// Retries and concurrency cancellation can leave multiple runs for one
		// context. GitHub evaluates the newest run, so do not let an older run
		// overwrite its state when API pages contain both.
		if latestID, ok := latestRunIDs[cr.GetName()]; ok && cr.GetID() < latestID {
			continue
		}
		latestRunIDs[cr.GetName()] = cr.GetID()
		out[cr.GetName()] = forge.Check{
			State:       CheckRunToState(cr.GetStatus(), cr.GetConclusion()),
			Description: cr.GetOutput().GetSummary(),
			TargetURL:   cr.GetDetailsURL(),
			App:         cr.GetApp().GetSlug(),
			AppID:       cr.GetApp().GetID(),
			Conclusion:  cr.GetConclusion(),
		}
	}

	// Legacy commit statuses (third-party CI not on Checks API). Check runs
	// win on context collision because they are the App-native surface.
	for st, err := range c.Repositories.ListStatusesIter(ctx, owner, name, sha, &gh.ListOptions{PerPage: 100}) {
		if err != nil {
			return nil, err
		}
		if st.GetContext() == forge.MQContext {
			continue
		}
		if _, ok := out[st.GetContext()]; ok {
			continue
		}
		out[st.GetContext()] = forge.Check{
			State:       forge.ParseCheckState(st.GetState()),
			Description: st.GetDescription(),
			TargetURL:   st.GetTargetURL(),
		}
	}
	return out, nil
}

func (f *githubForge) CreateMergeBranch(ctx context.Context, owner, name, base, headSHA, branch string) (string, bool, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return "", false, err
	}

	baseRef, _, err := c.Git.GetRef(ctx, owner, name, "heads/"+base)
	if err != nil {
		return "", false, fmt.Errorf("resolve base %s: %w", base, err)
	}
	baseSHA := baseRef.GetObject().GetSHA()

	_, _, err = c.Git.CreateRef(ctx, owner, name, gh.CreateRef{
		Ref: "refs/heads/" + branch,
		SHA: baseSHA,
	})
	if err != nil {
		// 422 is overloaded (already exists, ruleset rejection, D/F ref
		// conflict). Only the first is recoverable; falling back to UpdateRef
		// for the rest would mask the real cause behind "does not exist".
		var ghErr *gh.ErrorResponse
		if !errors.As(err, &ghErr) || !strings.Contains(ghErr.Message, "already exists") {
			return "", false, fmt.Errorf("create ref %s: %w", branch, err)
		}
		// Ref already exists from a crashed previous attempt. Force it to the
		// current base tip so the merge result reflects a fresh base.
		if _, _, err := c.Git.UpdateRef(ctx, owner, name, "heads/"+branch,
			gh.UpdateRef{SHA: baseSHA, Force: gh.Ptr(true)}); err != nil {
			return "", false, fmt.Errorf("reset stale ref %s: %w", branch, err)
		}
	}

	sha, conflict, err := mergeHead(ctx, c, owner, name, branch, headSHA)
	if err != nil || conflict {
		return "", conflict, err
	}
	// 204: head already contained in base; the branch tip is the result.
	if sha == "" {
		return baseSHA, false, nil
	}
	return sha, false, nil
}

// mergeHead merges headSHA into branch via the repo merge API. It returns the
// merge commit SHA, or an empty SHA when GitHub answers 204 (head already
// contained in branch), or conflict=true on a 409.
//
// GitHub also answers 409 for other reasons than a content conflict (seen
// for PRs that merge cleanly right after a real conflict), so only a 409 whose
// message says "merge conflict" counts as one; any other is an error and the
// whole build is retried.
func mergeHead(ctx context.Context, c *gh.Client, owner, name, branch, headSHA string) (string, bool, error) {
	commit, resp, err := c.Repositories.Merge(ctx, owner, name, &gh.RepositoryMergeRequest{
		Base: gh.Ptr(branch),
		Head: gh.Ptr(headSHA),
	})
	if err != nil {
		if resp != nil && resp.StatusCode == http.StatusConflict {
			var ghErr *gh.ErrorResponse
			msg := ""
			if errors.As(err, &ghErr) {
				msg = ghErr.Message
			}
			if strings.Contains(strings.ToLower(msg), "merge conflict") {
				return "", true, nil
			}
			if perm := missingPermission(msg); perm != "" {
				return "", false, &forge.MergeRefusedError{Status: resp.StatusCode, Message: msg, Permission: perm}
			}
			slog.Warn("github: merges API answered 409 without a merge conflict", "head", headSHA, "branch", branch, "message", msg)
		}
		return "", false, fmt.Errorf("merge %s into %s: %w", headSHA, branch, err)
	}
	return commit.GetSHA(), false, nil
}

// runnerExitAnnotation is the failure annotation the Actions runner adds to
// every failed job; it says nothing the job's own findings don't.
var runnerExitAnnotation = regexp.MustCompile(`^Process completed with exit code \d+\.?$`)

// FailedChecks lists the GitHub Actions check runs on sha that failed, with
// their failure-level annotations and their output.
func (f *githubForge) FailedChecks(ctx context.Context, owner, name, sha string) ([]forge.FailedCheck, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return nil, err
	}
	var out []forge.FailedCheck
	opts := &gh.ListCheckRunsOptions{ListOptions: gh.ListOptions{PerPage: 100}}
	for cr, err := range c.Checks.ListCheckRunsForRefIter(ctx, owner, name, sha, opts) {
		if err != nil {
			return nil, fmt.Errorf("list check runs of %s: %w", sha, err)
		}
		if cr.GetApp().GetSlug() != forge.GithubActionsApp || !forge.FailedConclusion(cr.GetConclusion()) {
			continue
		}
		fc := forge.FailedCheck{
			Name: cr.GetName(), URL: cr.GetDetailsURL(),
			Title: cr.GetOutput().GetTitle(), Summary: cr.GetOutput().GetSummary(),
		}
		if fc.Findings, err = findings(ctx, c, owner, name, cr.GetID()); err != nil {
			return nil, err
		}
		out = append(out, fc)
	}
	slices.SortFunc(out, func(a, b forge.FailedCheck) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// findings are a check run's failure-level annotations.
func findings(ctx context.Context, c *gh.Client, owner, name string, checkRun int64) ([]string, error) {
	var out []string
	for a, err := range c.Checks.ListCheckRunAnnotationsIter(ctx, owner, name, checkRun, &gh.ListOptions{PerPage: 100}) {
		if err != nil {
			return nil, fmt.Errorf("list annotations of check run %d: %w", checkRun, err)
		}
		if a.GetAnnotationLevel() != "failure" || runnerExitAnnotation.MatchString(a.GetMessage()) {
			continue
		}
		out = append(out, fmt.Sprintf("%s:%d: %s", a.GetPath(), a.GetStartLine(), a.GetMessage()))
	}
	return out, nil
}

// StartRun starts a workflow on branch. The App needs Actions: Read and write.
func (f *githubForge) StartRun(ctx context.Context, owner, name, workflow, branch string, inputs map[string]string) (int64, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return 0, err
	}
	in := make(map[string]any, len(inputs))
	for k, v := range inputs {
		in[k] = v
	}
	run, resp, err := c.Actions.CreateWorkflowDispatchEventByFileName(ctx, owner, name, workflow,
		gh.CreateWorkflowDispatchEventRequest{Ref: branch, Inputs: in, ReturnRunDetails: gh.Ptr(true)})
	if err != nil {
		return 0, fmt.Errorf("dispatch %s on %s: %w", workflow, branch, actionsForbidden(resp, err))
	}
	if run == nil || run.WorkflowRunID == nil {
		return 0, fmt.Errorf("dispatch %s on %s: GitHub named no run", workflow, branch)
	}
	return *run.WorkflowRunID, nil
}

// RunOutcome reads one workflow run and, when it failed, its failed jobs with
// their annotations. A job's ID is its check run's.
func (f *githubForge) RunOutcome(ctx context.Context, owner, name string, id int64) (forge.RunOutcome, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return forge.RunOutcome{}, err
	}
	run, _, err := c.Actions.GetWorkflowRunByID(ctx, owner, name, id)
	if err != nil {
		return forge.RunOutcome{}, fmt.Errorf("get run %d: %w", id, err)
	}
	if run.GetStatus() != "completed" {
		return forge.RunOutcome{}, nil
	}
	out := forge.RunOutcome{Done: true, Conclusion: run.GetConclusion()}
	if !forge.FailedConclusion(out.Conclusion) {
		return out, nil
	}
	opts := &gh.ListWorkflowJobsOptions{ListOptions: gh.ListOptions{PerPage: 100}}
	for {
		jobs, resp, err := c.Actions.ListWorkflowJobs(ctx, owner, name, id, opts)
		if err != nil {
			return forge.RunOutcome{}, fmt.Errorf("list jobs of run %d: %w", id, err)
		}
		for _, job := range jobs.Jobs {
			if !forge.FailedConclusion(job.GetConclusion()) {
				continue
			}
			fc := forge.FailedCheck{Name: job.GetName(), URL: job.GetHTMLURL()}
			if fc.Findings, err = findings(ctx, c, owner, name, job.GetID()); err != nil {
				return forge.RunOutcome{}, err
			}
			out.Failed = append(out.Failed, fc)
		}
		if resp.NextPage == 0 {
			return out, nil
		}
		opts.Page = resp.NextPage
	}
}

// actionsForbidden names the permission a refused Actions call is missing.
func actionsForbidden(resp *gh.Response, err error) error {
	var ghErr *gh.ErrorResponse
	if resp != nil && resp.StatusCode == http.StatusForbidden && errors.As(err, &ghErr) {
		return &forge.MissingPermissionError{Permission: "actions", Message: ghErr.Message}
	}
	return err
}

// CancelRuns cancels the unfinished GitHub Actions runs of sha on branch. The
// App needs Actions: Read and write; without it GitHub answers 403.
func (f *githubForge) CancelRuns(ctx context.Context, owner, name, branch, sha string) (int, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return 0, err
	}
	opts := &gh.ListWorkflowRunsOptions{Branch: branch, HeadSHA: sha, ListOptions: gh.ListOptions{PerPage: 100}}
	var ids []int64
	for {
		runs, resp, err := c.Actions.ListRepositoryWorkflowRuns(ctx, owner, name, opts)
		if err != nil {
			return 0, fmt.Errorf("list runs of %s: %w", branch, actionsForbidden(resp, err))
		}
		for _, run := range runs.WorkflowRuns {
			if run.GetStatus() != "completed" {
				ids = append(ids, run.GetID())
			}
		}
		if resp.NextPage == 0 {
			break
		}
		opts.Page = resp.NextPage
	}
	for i, id := range ids {
		resp, err := c.Actions.CancelWorkflowRunByID(ctx, owner, name, id)
		var accepted *gh.AcceptedError
		if err != nil && !errors.As(err, &accepted) {
			return i, fmt.Errorf("cancel run %d: %w", id, actionsForbidden(resp, err))
		}
	}
	return len(ids), nil
}

// missingPermission names the App permission a GitHub refusal says is
// missing, e.g. "... without `workflows` permission" for a PR that changes
// .github/workflows/*; "" for any other refusal.
func missingPermission(msg string) string {
	if strings.Contains(msg, "without `workflows` permission") {
		return "workflows"
	}
	return ""
}

// SquashMerge lands the PR with GitHub's squash merge, pinned to headSHA, so
// it shows as merged and the base gets GitHub's usual squash commit.
func (f *githubForge) SquashMerge(ctx context.Context, owner, name string, number int64, headSHA string) (string, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return "", err
	}
	res, resp, err := c.PullRequests.Merge(ctx, owner, name, int(number), "",
		&gh.PullRequestOptions{MergeMethod: "squash", SHA: headSHA})
	if err == nil {
		return res.GetSHA(), nil
	}
	var ghErr *gh.ErrorResponse
	if resp != nil && errors.As(err, &ghErr) && resp.StatusCode >= 400 && resp.StatusCode < 500 {
		return "", &forge.MergeRefusedError{
			Number: number, Status: resp.StatusCode, Message: ghErr.Message,
			Permission: missingPermission(ghErr.Message),
		}
	}
	return "", fmt.Errorf("squash-merge PR #%d: %w", number, err)
}

func (f *githubForge) CommitTree(ctx context.Context, owner, name, sha string) (string, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return "", err
	}
	commit, _, err := c.Git.GetCommit(ctx, owner, name, sha)
	if err != nil {
		return "", fmt.Errorf("get commit %s: %w", sha, err)
	}
	return commit.GetTree().GetSHA(), nil
}

func (f *githubForge) MergeInto(ctx context.Context, owner, name, branch, headSHA string) (string, bool, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return "", false, err
	}
	sha, conflict, err := mergeHead(ctx, c, owner, name, branch, headSHA)
	if err != nil || conflict {
		return "", conflict, err
	}
	if sha == "" {
		// 204: head already in branch — ask the ref for the current tip.
		ref, _, err := c.Git.GetRef(ctx, owner, name, "heads/"+branch)
		if err != nil {
			return "", false, fmt.Errorf("resolve %s after no-op merge: %w", branch, err)
		}
		return ref.GetObject().GetSHA(), false, nil
	}
	return sha, false, nil
}

func (f *githubForge) FastForward(ctx context.Context, owner, name, branch, sha string) error {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return err
	}
	_, resp, err := c.Git.UpdateRef(ctx, owner, name, "heads/"+branch,
		gh.UpdateRef{SHA: sha, Force: gh.Ptr(false)})
	if err == nil {
		return nil
	}
	var ghErr *gh.ErrorResponse
	if errors.As(err, &ghErr) {
		msg := strings.ToLower(ghErr.Message)
		if strings.Contains(msg, "fast forward") || strings.Contains(msg, "fast-forward") {
			return forge.ErrNotFastForward
		}
		// Ruleset / branch-protection rejections come back as 422 or 403
		// with assorted phrasings, e.g. "Repository rule violations found".
		if resp != nil && (resp.StatusCode == http.StatusForbidden ||
			(resp.StatusCode == http.StatusUnprocessableEntity &&
				(strings.Contains(msg, "protected branch") || strings.Contains(msg, "rule")))) {
			return &forge.PushDeniedError{Branch: branch, Message: ghErr.Message}
		}
	}
	return fmt.Errorf("fast-forward %s to %s: %w", branch, sha, err)
}

func (f *githubForge) ClosePR(ctx context.Context, owner, name string, number int64) error {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return err
	}
	_, _, err = c.PullRequests.Edit(ctx, owner, name, int(number), &gh.PullRequest{State: gh.Ptr("closed")})
	if err != nil {
		var ghErr *gh.ErrorResponse
		if errors.As(err, &ghErr) && ghErr.Response != nil &&
			ghErr.Response.StatusCode == http.StatusUnprocessableEntity {
			// Already closed/merged.
			return nil
		}
		return err
	}
	return nil
}

func (f *githubForge) IsUpToDate(ctx context.Context, owner, name, base, headSHA string) (bool, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return false, err
	}
	// per_page=1: we only need behind_by, not the commit list.
	cmp, _, err := c.Repositories.CompareCommits(ctx, owner, name, base, headSHA, &gh.ListOptions{PerPage: 1})
	if err != nil {
		return false, fmt.Errorf("compare %s...%s: %w", base, headSHA, err)
	}
	return cmp.GetBehindBy() == 0, nil
}

func (f *githubForge) DeleteBranch(ctx context.Context, owner, name, branch string) error {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return err
	}
	resp, err := c.Git.DeleteRef(ctx, owner, name, "heads/"+branch)
	// Idempotent: callers delete defensively after success/failure. GitHub
	// returns 422 for a missing ref on an existing repo, 404 otherwise.
	if resp != nil && (resp.StatusCode == http.StatusUnprocessableEntity || resp.StatusCode == http.StatusNotFound) {
		return nil
	}
	return err
}

func (f *githubForge) BranchSHA(ctx context.Context, owner, name, branch string) (string, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return "", err
	}
	ref, _, err := c.Git.GetRef(ctx, owner, name, "heads/"+branch)
	if err != nil {
		return "", fmt.Errorf("resolve %s: %w", branch, err)
	}
	return ref.GetObject().GetSHA(), nil
}

func (f *githubForge) ListBranches(ctx context.Context, owner, name string) ([]string, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return nil, err
	}
	var out []string
	opts := &gh.BranchListOptions{ListOptions: gh.ListOptions{PerPage: 100}}
	for b, err := range c.Repositories.ListBranchesIter(ctx, owner, name, opts) {
		if err != nil {
			return nil, err
		}
		out = append(out, b.GetName())
	}
	return out, nil
}

const disableAutoMergeMutation = `mutation($id:ID!){disablePullRequestAutoMerge(input:{pullRequestId:$id}){clientMutationId}}`

func (f *githubForge) CancelAutoMerge(ctx context.Context, owner, name string, number int64) error {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return err
	}
	pr, _, err := c.PullRequests.Get(ctx, owner, name, int(number))
	if err != nil {
		return err
	}
	err = f.graphql(ctx, c, disableAutoMergeMutation, map[string]any{"id": pr.GetNodeID()}, nil)
	var gqlErr *graphqlError
	// Already disabled is success for the queue's purposes.
	if errors.As(err, &gqlErr) && strings.Contains(strings.ToLower(gqlErr.Message), "not enabled") {
		return nil
	}
	if err != nil {
		return fmt.Errorf("disablePullRequestAutoMerge: %w", err)
	}
	return nil
}

// graphqlError is the first error a GraphQL response reported.
type graphqlError struct{ Message string }

func (e *graphqlError) Error() string { return e.Message }

// graphql posts query with vars and decodes the response's data into out
// (nil discards it). GraphQL reports errors in a 200 body: they come back as
// *graphqlError.
func (f *githubForge) graphql(ctx context.Context, c *gh.Client, query string, vars map[string]any, out any) error {
	payload, err := json.Marshal(map[string]any{"query": query, "variables": vars})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.app.graphqlURL(), bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.Client().Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	var body struct {
		Data   json.RawMessage            `json:"data"`
		Errors []struct{ Message string } `json:"errors"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return fmt.Errorf("decode graphql response (HTTP %d): %w", resp.StatusCode, err)
	}
	if len(body.Errors) > 0 {
		return &graphqlError{Message: body.Errors[0].Message}
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(body.Data, out)
}

const prMergeStateQuery = `query($owner:String!,$name:String!,$number:Int!,$after:String){repository(owner:$owner,name:$name){pullRequest(number:$number){merged isDraft mergeable reviewDecision reviewThreads(first:100,after:$after){pageInfo{hasNextPage endCursor} nodes{isResolved}}}}}`

type prMergeState struct {
	merged     bool
	draft      bool
	mergeable  string // MERGEABLE, CONFLICTING, UNKNOWN
	decision   string // APPROVED, CHANGES_REQUESTED, REVIEW_REQUIRED, ""
	unresolved int
}

func (f *githubForge) prMergeState(ctx context.Context, c *gh.Client, owner, name string, number int64) (prMergeState, error) {
	var st prMergeState
	vars := map[string]any{"owner": owner, "name": name, "number": number, "after": nil}
	for {
		var data struct {
			Repository struct {
				PullRequest struct {
					Merged         bool    `json:"merged"`
					IsDraft        bool    `json:"isDraft"`
					Mergeable      string  `json:"mergeable"`
					ReviewDecision *string `json:"reviewDecision"`
					ReviewThreads  struct {
						PageInfo struct {
							HasNextPage bool   `json:"hasNextPage"`
							EndCursor   string `json:"endCursor"`
						} `json:"pageInfo"`
						Nodes []struct {
							IsResolved bool `json:"isResolved"`
						} `json:"nodes"`
					} `json:"reviewThreads"`
				} `json:"pullRequest"`
			} `json:"repository"`
		}
		if err := f.graphql(ctx, c, prMergeStateQuery, vars, &data); err != nil {
			return st, fmt.Errorf("merge state of PR #%d: %w", number, err)
		}
		pr := data.Repository.PullRequest
		st.merged, st.draft, st.mergeable = pr.Merged, pr.IsDraft, pr.Mergeable
		if pr.ReviewDecision != nil {
			st.decision = *pr.ReviewDecision
		}
		for _, t := range pr.ReviewThreads.Nodes {
			if !t.IsResolved {
				st.unresolved++
			}
		}
		if !pr.ReviewThreads.PageInfo.HasNextPage {
			return st, nil
		}
		vars["after"] = pr.ReviewThreads.PageInfo.EndCursor
	}
}

// requiresThreadResolution reports whether a ruleset or classic protection
// on base requires review threads resolved before merging.
func requiresThreadResolution(ctx context.Context, c *gh.Client, owner, name, base string) (bool, error) {
	rules, _, err := c.Repositories.GetRulesForBranch(ctx, owner, name, base, nil)
	if err != nil {
		return false, fmt.Errorf("get rules for %s: %w", base, err)
	}
	for _, r := range rules.PullRequest {
		if r.Parameters.RequiredReviewThreadResolution {
			return true, nil
		}
	}
	p, resp, err := c.Repositories.GetBranchProtection(ctx, owner, name, base)
	if err != nil {
		if resp != nil && resp.StatusCode == http.StatusNotFound {
			return false, nil
		}
		return false, fmt.Errorf("get branch protection of %s: %w", base, err)
	}
	return p.RequiredConversationResolution != nil && p.RequiredConversationResolution.Enabled, nil
}

// MergeBlockers reports what makes GitHub refuse to merge each PR into base:
// a draft, conflicts, requested changes or a missing approval, and unresolved
// review threads where base requires them resolved. An already merged PR has
// none. Required checks are left out, since the gitea-mq check itself is pending until the queue lands.
func (f *githubForge) MergeBlockers(ctx context.Context, owner, name, base string, numbers []int64) (map[int64][]string, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return nil, err
	}
	threads, err := requiresThreadResolution(ctx, c, owner, name, base)
	if err != nil {
		return nil, err
	}
	out := map[int64][]string{}
	for _, n := range numbers {
		st, err := f.prMergeState(ctx, c, owner, name, n)
		if err != nil {
			return nil, err
		}
		if st.merged {
			continue
		}
		var bs []string
		if st.draft {
			bs = append(bs, "is a draft")
		}
		if st.mergeable == "CONFLICTING" {
			bs = append(bs, "has merge conflicts")
		}
		switch st.decision {
		case "CHANGES_REQUESTED":
			bs = append(bs, "has changes requested")
		case "REVIEW_REQUIRED":
			bs = append(bs, "needs an approving review")
		}
		if threads && st.unresolved > 0 {
			bs = append(bs, fmt.Sprintf("%d unresolved review thread%s", st.unresolved, plural(st.unresolved)))
		}
		if len(bs) > 0 {
			out[n] = bs
		}
	}
	return out, nil
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

func (f *githubForge) RemoveLabel(ctx context.Context, owner, name string, number int64, label string) error {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return err
	}
	resp, err := c.Issues.RemoveLabelForIssue(ctx, owner, name, int(number), url.PathEscape(label))
	// Idempotent: the label may already be gone.
	if resp != nil && resp.StatusCode == http.StatusNotFound {
		return nil
	}
	return err
}

func stackAPIPath(owner, name string) string {
	return fmt.Sprintf("repos/%s/%s/stacks", owner, name)
}

type remoteStack struct {
	Base struct {
		Ref string `json:"ref"`
	} `json:"base"`
	PullRequests []struct {
		Number   int     `json:"number"`
		MergedAt *string `json:"merged_at"`
		Head     struct {
			Sha string `json:"sha"`
		} `json:"head"`
	} `json:"pull_requests"`
}

// ResolveStack returns nil when the PR is not stacked or the repo has
// stacked PRs disabled (404).
func (f *githubForge) ResolveStack(ctx context.Context, owner, name string, number int64) (*forge.Stack, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return nil, err
	}
	req, err := c.NewRequest("GET", fmt.Sprintf("%s?pull_request=%d", stackAPIPath(owner, name), number), nil)
	if err != nil {
		return nil, err
	}
	var stacks []remoteStack
	resp, err := c.Do(ctx, req, &stacks)
	if err != nil {
		if resp != nil && resp.StatusCode == http.StatusNotFound {
			return nil, nil
		}
		return nil, fmt.Errorf("resolve stack for PR #%d: %w", number, err)
	}
	if len(stacks) == 0 {
		return nil, nil
	}
	s := &forge.Stack{BaseBranch: stacks[0].Base.Ref}
	for _, p := range stacks[0].PullRequests {
		s.PRs = append(s.PRs, forge.StackPR{
			Number:  int64(p.Number),
			HeadSHA: p.Head.Sha,
			Merged:  p.MergedAt != nil && *p.MergedAt != "",
		})
	}
	return s, nil
}

type asyncMergeResult struct {
	Status  string `json:"status"` // pending, merged, enqueued, failed
	Details struct {
		Message string `json:"message"`
		UUID    string `json:"uuid"`
	} `json:"details"`
}

func asyncMergeKey(owner, name string, number int64) string {
	return fmt.Sprintf("%s/%s#%d", owner, name, number)
}

// MergePR uses the async merge API (atomic for stacks) with the repository's
// default merge method. GitHub evaluates repository rules later in the
// background; the request's UUID is kept so LastMergeResult can read the
// outcome. 409 means a merge request is already in flight (its UUID is
// tracked instead); 404 falls back to the classic endpoint.
func (f *githubForge) MergePR(ctx context.Context, owner, name string, number int64) error {
	status, err := f.mergeAsync(ctx, owner, name, number, map[string]string{"merge_action": "default"})
	if status == http.StatusNotFound {
		c, cerr := f.app.ClientForRepo(owner, name)
		if cerr != nil {
			return cerr
		}
		_, _, merr := c.PullRequests.Merge(ctx, owner, name, int(number), "", nil)
		return merr
	}
	return err
}

// SquashMergeStack requests GitHub's stack merge of top and every unmerged
// member below it, as gh stack merge does: merge-async on the top with squash,
// which lands one squash commit per member and marks every member merged. It
// is a direct merge (gitea-mq is the queue) pinned to the tested top head.
// The classic merge endpoint refuses stacked PRs.
func (f *githubForge) SquashMergeStack(ctx context.Context, owner, name string, top int64, headSHA string) error {
	status, err := f.mergeAsync(ctx, owner, name, top, map[string]string{
		"merge_method": "squash", "merge_action": "direct_merge", "sha": headSHA,
	})
	if status == http.StatusNotFound {
		return fmt.Errorf("async stack merge of PR #%d is not available (HTTP 404)", top)
	}
	return err
}

// mergeAsync submits PUT /pulls/{n}/merge-async with body and keeps the
// request's UUID (also from a 409 for one in flight). It returns the HTTP
// status; a 404 is left to the caller.
func (f *githubForge) mergeAsync(ctx context.Context, owner, name string, number int64, body map[string]string) (int, error) {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return 0, err
	}
	req, err := c.NewRequest(http.MethodPut, fmt.Sprintf("repos/%s/%s/pulls/%d/merge-async", owner, name, number), body)
	if err != nil {
		return 0, err
	}
	// go-github turns 202 and 409 into errors without their bodies, which
	// carry the UUID, so the response is read here.
	resp, err := c.Client().Do(req)
	if err != nil {
		return 0, fmt.Errorf("async merge PR #%d: %w", number, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, fmt.Errorf("async merge PR #%d: read response: %w", number, err)
	}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusAccepted, http.StatusConflict:
	case http.StatusNotFound:
		return resp.StatusCode, nil
	default:
		return resp.StatusCode, fmt.Errorf("async merge PR #%d: HTTP %d: %s", number, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var result asyncMergeResult
	if err := json.Unmarshal(raw, &result); err != nil {
		return resp.StatusCode, fmt.Errorf("async merge PR #%d: decode HTTP %d body: %w", number, resp.StatusCode, err)
	}
	if result.Details.UUID != "" {
		f.asyncMerges.Store(asyncMergeKey(owner, name, number), result.Details.UUID)
	}
	if resp.StatusCode != http.StatusConflict && result.Status == forge.MergeFailed {
		return resp.StatusCode, fmt.Errorf("async merge PR #%d failed: %s", number, result.Details.Message)
	}
	return resp.StatusCode, nil
}

func (f *githubForge) MergeID(owner, name string, number int64) string {
	id, _ := f.asyncMerges.Load(asyncMergeKey(owner, name, number))
	s, _ := id.(string)
	return s
}

func (f *githubForge) ResumeMerge(owner, name string, number int64, id string) {
	f.asyncMerges.Store(asyncMergeKey(owner, name, number), id)
}

// LastMergeResult reads GET merge-async/{uuid} for the last merge MergePR
// requested for the PR in this process.
func (f *githubForge) LastMergeResult(ctx context.Context, owner, name string, number int64) (*forge.MergeResult, error) {
	v, ok := f.asyncMerges.Load(asyncMergeKey(owner, name, number))
	if !ok {
		return nil, nil
	}
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return nil, err
	}
	req, err := c.NewRequest(http.MethodGet, fmt.Sprintf("repos/%s/%s/pulls/%d/merge-async/%s", owner, name, number, v), nil)
	if err != nil {
		return nil, err
	}
	var result asyncMergeResult
	if _, err := c.Do(ctx, req, &result); err != nil {
		return nil, fmt.Errorf("async merge result of PR #%d: %w", number, err)
	}
	return &forge.MergeResult{Status: result.Status, Message: result.Details.Message}, nil
}

func (f *githubForge) Comment(ctx context.Context, owner, name string, number int64, body string) error {
	c, err := f.app.ClientForRepo(owner, name)
	if err != nil {
		return err
	}
	_, _, err = c.Issues.CreateComment(ctx, owner, name, int(number), &gh.IssueComment{Body: gh.Ptr(body)})
	return err
}

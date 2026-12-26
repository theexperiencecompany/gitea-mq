// Package batch implements bors-style batch testing: build a single merge
// branch from N queued PRs, fast-forward the target on green, and bisect on
// red. All state lives on one pg.Batch row so the loop is restart-safe.
package batch

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/logutil"
	"github.com/Mic92/gitea-mq/internal/merge"
	"github.com/Mic92/gitea-mq/internal/metrics"
	"github.com/Mic92/gitea-mq/internal/monitor"
	"github.com/Mic92/gitea-mq/internal/queue"
	"github.com/Mic92/gitea-mq/internal/store/pg"
	"github.com/jackc/pgx/v5/pgtype"
)

// MaxFFRetries caps consecutive ErrNotFastForward rebuilds before the
// remaining current members are ejected with an actionable error.
const MaxFFRetries = 3

// ErrNoLinearBuilder is returned by Build when Linear is set but the forge
// cannot build linear batches.
var ErrNoLinearBuilder = errors.New("batch: forge cannot build linear batches")

// ErrNoSquashLander is returned when SquashEach is set but the forge cannot
// squash-merge PRs.
var ErrNoSquashLander = errors.New("batch: forge cannot squash-merge PRs")

// BranchPrefix is the namespace for batch merge branches.
const BranchPrefix = merge.BranchPrefix + "batch/"

// BranchName returns the canonical batch branch name.
func BranchName(id int64) string {
	return fmt.Sprintf("%s%d", BranchPrefix, id)
}

// Engine drives the batch lifecycle for one repository. The pg.Batch row is
// the source of truth; the mutex serialises every public entry point so the
// webhook handler and poller cannot mutate the same batch concurrently.
type Engine struct {
	Forge       forge.Forge
	Queue       *queue.Service
	Owner       string
	Repo        string
	RepoID      int64
	ExternalURL string

	BatchMax int
	// JoinWindow lets PRs queued after a batch started building join it while
	// the build is younger than this. 0 disables joining.
	JoinWindow     time.Duration
	BisectMaxSteps int
	CheckTimeout   time.Duration
	FallbackChecks []string
	MergeLabel     string
	// SkipIfUpToDate lands a single up-to-date PR by fast-forwarding to its
	// head instead of building a batch branch. Ignored when Linear.
	SkipIfUpToDate bool
	// Linear builds the batch branch as one commit per PR on the target tip
	// (forge.LinearBuilder) instead of merge commits, so the target's history
	// stays linear. Stacks keep the merge build: they land via the forge.
	Linear bool
	// SquashEach lands a green batch by merging each member through the
	// forge's own squash merge (forge.SquashLander), in queue order, instead
	// of fast-forwarding the target, so every PR shows as merged. The batch is
	// tested on a linear build. Stacks keep their own landing.
	SquashEach bool
	// FailFast fails a testing batch on the first GitHub Actions check run that
	// fails, times out or cannot start, instead of waiting for the required
	// checks; check runs named in FailFastIgnore never trip it.
	FailFast       bool
	FailFastIgnore []string
	// Parallel is how many batches of a branch may test at once. Each batch
	// after the first is built on the tested tip of the one before it and
	// lands only after that one landed exactly as tested. 1 (or 0) is one
	// batch at a time.
	Parallel int
	// RequeueOnPush keeps the merge intent of a PR whose head moved under
	// a landing: it leaves the batch and re-enters at its new head.
	RequeueOnPush bool
	// BlameWorkflow is the CI workflow that tests one PR alone, on the checks
	// that failed its batch (its base and only inputs); "" bisects instead.
	BlameWorkflow string
	// EjectHint is a line appended to every failed-check ejection comment,
	// with {pr} replaced by the PR number (e.g. how to reproduce locally).
	EjectHint string

	// MergedPoll controls ensureMergedOrClose. Defaults: 200ms × 50 = 10s.
	MergedPollInterval time.Duration
	MergedPollAttempts int

	// StackMergedPoll controls the wait after a stack merge, which GitHub
	// finishes in the background. Defaults: 1s × (60 + 5 per member).
	StackMergedPollInterval time.Duration
	StackMergedPollAttempts int

	// LandedPoll controls how long a fast-forward is confirmed on the target
	// branch before the batch counts as landed. Defaults: 1s × 15.
	LandedPollInterval time.Duration
	LandedPollAttempts int

	// Advance is called whenever a batch finishes so the next root can be
	// formed without waiting for the poll tick. Optional.
	Advance func()

	mu    sync.Mutex // guards locks and landedStacks
	locks map[string]*sync.Mutex
	// landedStacks holds stack tops handed to the forge's async stack merge,
	// which stay open and labeled until it finishes.
	landedStacks map[int64]landedStack
}

type landedStack struct {
	headSHA string
	at      time.Time
}

const (
	// GitHub merges a stack member by member: 40 members took about 90s.
	// The wait is a deadline for verification, so it leaves ample headroom.
	stackMergedBaseAttempts      = 60
	stackMergedAttemptsPerMember = 5

	// A fast-forward is synchronous; the poll only covers read-after-write lag.
	landedPollAttempts = 15

	// After this long an unfinished stack merge has most likely failed, so
	// the PR may be enqueued again.
	landedStackTTL = 10 * time.Minute
)

// RecentlyLanded reports whether the PR's head was handed to the forge's
// stack merge within landedStackTTL.
func (e *Engine) RecentlyLanded(prNumber int64, headSHA string) bool {
	if e == nil {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	l, ok := e.landedStacks[prNumber]
	if !ok {
		return false
	}
	if l.headSHA != headSHA || time.Since(l.at) > landedStackTTL {
		delete(e.landedStacks, prNumber)
		return false
	}
	return true
}

func (e *Engine) rememberLanded(prNumber int64, headSHA string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.landedStacks == nil {
		e.landedStacks = make(map[int64]landedStack)
	}
	e.landedStacks[prNumber] = landedStack{headSHA: headSHA, at: time.Now()}
}

// lock returns the per-target-branch unlock func. Batches for different
// branches in the same repo are independent (ux_batches_live is per branch),
// so serialising them on one mutex would head-of-line block on forge I/O.
func (e *Engine) lock(targetBranch string) func() {
	e.mu.Lock()
	if e.locks == nil {
		e.locks = make(map[string]*sync.Mutex)
	}
	l, ok := e.locks[targetBranch]
	if !ok {
		l = &sync.Mutex{}
		e.locks[targetBranch] = l
	}
	e.mu.Unlock()
	l.Lock()
	return l.Unlock
}

// Enabled reports whether batching is active. BatchMax==1 keeps the legacy
// single-PR path byte-for-byte intact.
func (e *Engine) Enabled() bool { return e != nil && e.BatchMax != 1 }

// pendingStack is the JSONB stack of int64 slices stored on the batch row.
type pendingStack [][]int64

func loadPending(raw []byte) pendingStack {
	var p pendingStack
	if len(raw) == 0 {
		return p
	}
	_ = json.Unmarshal(raw, &p)
	return p
}

func (p pendingStack) bytes() []byte {
	if len(p) == 0 {
		return []byte("[]")
	}
	b, _ := json.Marshal(p)
	return b
}

func (p pendingStack) drop(id int64) pendingStack {
	eq := func(v int64) bool { return v == id }
	out := p[:0]
	for _, s := range p {
		if s = slices.DeleteFunc(s, eq); len(s) > 0 {
			out = append(out, s)
		}
	}
	return out
}

// FormAndBuild forms a new root batch from the queued head and builds its
// branch. Returns nil when there is nothing to do (queue empty or a live
// batch already exists). Safe to call on every poll tick.
func (e *Engine) FormAndBuild(ctx context.Context, targetBranch string) (*pg.Batch, error) {
	defer e.lock(targetBranch)()
	// A batch whose predecessor finished without promoting it (a crash or an
	// error in between) is promoted first.
	if err := e.promoteFollowers(ctx, targetBranch); err != nil {
		return nil, err
	}
	lives, err := e.Queue.ListLiveBatchesForBranch(ctx, e.RepoID, targetBranch)
	if err != nil {
		return nil, err
	}
	for i := range lives {
		// A forming batch means a previous Build errored mid-run; retry it
		// so a transient forge failure does not stall the queue until restart.
		if lives[i].State == pg.BatchStateForming {
			return &lives[i], e.Build(ctx, &lives[i])
		}
	}
	var on int64
	if len(lives) > 0 {
		last := &lives[len(lives)-1]
		if len(lives) >= max(e.Parallel, 1) {
			return nil, nil
		}
		ok, err := e.canFollow(ctx, last)
		if err != nil || !ok {
			return nil, err
		}
		on = last.ID
	}
	b, err := e.Queue.FormBatchOn(ctx, e.RepoID, targetBranch, e.BatchMax, on)
	if err != nil || b == nil {
		return nil, err
	}
	slog.Info("batch formed", "batch", b.ID, "branch", targetBranch, "members", len(b.MemberIds), "on_batch", on)
	return b, e.Build(ctx, b)
}

// JoinLate adds queued PRs to the live batch of targetBranch while its build
// is younger than JoinWindow, then rebuilds the batch branch with them. Stack
// tops never join and are never joined, and a batch that has begun to bisect
// or land, or has lost a member, is left alone: its rebuild restarts the
// window, so each ejection would let in another untested PR.
func (e *Engine) JoinLate(ctx context.Context, targetBranch string) error {
	if e.JoinWindow <= 0 {
		return nil
	}
	defer e.lock(targetBranch)()
	// Only the newest batch may grow: one with a batch on top would leave that
	// batch tested on a stale base.
	lives, err := e.Queue.ListLiveBatchesForBranch(ctx, e.RepoID, targetBranch)
	if err != nil || len(lives) == 0 {
		return err
	}
	b := &lives[len(lives)-1]
	if !e.joinable(b) {
		return nil
	}
	room := math.MaxInt32
	if e.BatchMax > 0 {
		room = e.BatchMax - len(b.CurrentIds)
	}
	if room <= 0 {
		return nil
	}
	current, err := e.Queue.GetEntriesByIDs(ctx, b.CurrentIds)
	if err != nil {
		return fmt.Errorf("load batch members: %w", err)
	}
	joiners, err := e.joiners(ctx, b, current, room)
	if err != nil || len(joiners) == 0 {
		return err
	}
	if err := e.Queue.JoinBatch(ctx, b, ids(joiners)); err != nil {
		return err
	}
	desc := fmt.Sprintf("Testing batch #%d (%d PRs)", b.ID, len(b.MemberIds))
	for _, ent := range joiners {
		logutil.WarnIfErr(e.Forge.SetMQStatus(ctx, e.Owner, e.Repo, ent.PrHeadSha, forge.MQStatus{
			State: pg.CheckStatePending, Description: desc, TargetURL: e.prURL(ent.PrNumber),
		}), "set mq status failed", "pr", ent.PrNumber)
	}
	slog.Info("batch joined late", "batch", b.ID, "joined", len(joiners), "members", len(b.MemberIds))
	return e.rebuild(ctx, b)
}

// joinable reports whether b is still on its first, whole build and young
// enough to take latecomers.
func (e *Engine) joinable(b *pg.Batch) bool {
	return b.State == pg.BatchStateTesting && b.TestingStartedAt.Valid &&
		time.Since(b.TestingStartedAt.Time) < e.JoinWindow &&
		len(loadPending(b.Pending)) == 0 && len(b.LandedIds) == 0 &&
		!Blaming(b) && !loadBlame(b).Spent &&
		len(b.CurrentIds) == len(b.MemberIds)
}

// joiners picks the queued entries, in queue order, that may join: at most
// room of them, stopping at the first stack top, and none when the batch
// itself holds a stack top or the priority class differs.
func (e *Engine) joiners(ctx context.Context, b *pg.Batch, current []pg.QueueEntry, room int) ([]pg.QueueEntry, error) {
	if len(current) == 0 {
		return nil, nil
	}
	queued, err := e.Queue.QueuedHead(ctx, e.RepoID, b.TargetBranch, room)
	if err != nil || len(queued) == 0 {
		return nil, err
	}
	for i := range current {
		if top, err := e.isStackTop(ctx, &current[i]); err != nil || top {
			return nil, err
		}
	}
	var out []pg.QueueEntry
	for i := range queued {
		if queued[i].Priority != current[0].Priority {
			break
		}
		top, err := e.isStackTop(ctx, &queued[i])
		if err != nil {
			return nil, err
		}
		if top {
			break
		}
		out = append(out, queued[i])
	}
	return out, nil
}

// Build constructs the batch branch by merging current_ids onto the target
// tip. Conflicting members are ejected and construction continues. On success
// the batch transitions to testing and every current entry's merge_branch_*
// is set to the batch branch so the existing SHA-routing keeps working.
func (e *Engine) Build(ctx context.Context, b *pg.Batch) error {
	if !b.BranchName.Valid {
		b.BranchName = pgtype.Text{String: BranchName(b.ID), Valid: true}
	}
	branch := b.BranchName.String
	base, baseSHA, ready, err := e.buildBase(ctx, b)
	if err != nil {
		return fmt.Errorf("resolve build base: %w", err)
	}
	if !ready {
		// The batch under this one is being rebuilt; its build rebuilds this one.
		return nil
	}
	_ = e.Forge.DeleteBranch(ctx, e.Owner, e.Repo, branch)

	entries, err := e.Queue.GetEntriesByIDs(ctx, b.CurrentIds)
	if err != nil {
		return fmt.Errorf("load batch members: %w", err)
	}
	entries, err = e.deferStackTops(ctx, b, entries)
	if err != nil {
		return fmt.Errorf("resolve stacks: %w", err)
	}
	// Before a CI run is spent; checks still running are left to the landing.
	keep, _, err := e.ejectUnmergeable(ctx, b, entries)
	if err != nil {
		return fmt.Errorf("check mergeability: %w", err)
	}
	if len(keep) == 0 {
		return e.next(ctx, b)
	}
	if len(keep) < len(entries) {
		// Saved now: a failed build is retried from the row, and must not
		// eject the same PR again.
		if err := e.Queue.SaveBatch(ctx, b, b.EjectedIds...); err != nil {
			return err
		}
		entries = keep
	}
	var members []forge.StackPR
	if len(entries) == 1 {
		members, err = e.stackMembers(ctx, &entries[0])
		if err != nil {
			return fmt.Errorf("resolve stacks: %w", err)
		}
	}
	isStack := len(members) >= 2

	var (
		tip   string
		steps []forge.MergeStep
	)
	switch {
	case (e.Linear || e.SquashEach) && !isStack:
		tip, steps, err = e.buildLinear(ctx, base, entries, branch)
	case e.SquashEach && isStack:
		// Lands as one squash merge per member: test exactly that.
		tip, steps, err = e.buildStackLinear(ctx, base, members, branch)
	default:
		heads := make([]string, len(entries))
		for i := range entries {
			heads[i] = entries[i].PrHeadSha
		}
		tip, steps = e.headIfUpToDate(ctx, base, heads)
		if tip == "" {
			tip, steps, err = e.stack(ctx, base, heads, branch)
		}
	}
	if denied := (*forge.PushDeniedError)(nil); errors.As(err, &denied) {
		return e.handlePushDenied(ctx, b, entries, denied)
	}
	if err != nil {
		// Whole-operation failure (clone/push). Row stays forming;
		// FormAndBuild retries on the next tick.
		metrics.BatchBuildFailed(e.Forge.Kind(), e.Owner, e.Repo)
		slog.Error("batch build failed", "batch", b.ID, "prs", prNumbers(entries), "error", err)
		return fmt.Errorf("build batch branch: %w", err)
	}

	var (
		surv []pg.QueueEntry
		prev int64 // previous PR number for conflict attribution
	)
	for i := range entries {
		ent, step := &entries[i], steps[i]
		switch {
		case step.Conflict:
			msg := "Merge conflict with target branch"
			if prev != 0 {
				msg = fmt.Sprintf("Merge conflict in batch (after #%d)", prev)
			}
			e.eject(ctx, b, ent, metrics.ReasonConflict, pg.CheckStateFailure, msg,
				"❌ Removed from merge queue: "+msg+". Please rebase and re-schedule automerge.")
		case refusal(step.Err) != nil:
			e.ejectRefused(ctx, b, ent, refusal(step.Err), "")
		case step.Err != nil:
			e.eject(ctx, b, ent, metrics.ReasonError, pg.CheckStateError, "Failed to create merge branch",
				fmt.Sprintf("❌ Removed from merge queue: failed to create merge branch.\n\n```\n%v\n```", step.Err))
		default:
			surv = append(surv, *ent)
			prev = ent.PrNumber
		}
	}

	b.CurrentIds = ids(surv)
	if len(surv) == 0 {
		return e.next(ctx, b)
	}

	b.BranchSha = pgtype.Text{String: tip, Valid: true}
	b.BaseSha = pgtype.Text{String: baseSHA, Valid: baseSHA != ""}
	b.State = pg.BatchStateTesting
	b.TestingStartedAt = pgtype.Timestamptz{Time: time.Now(), Valid: true}
	first := b.Builds == 0
	b.Builds++
	if err := e.Queue.SaveBuild(ctx, b, surv, b.EjectedIds...); err != nil {
		return err
	}

	desc := fmt.Sprintf("Testing batch #%d (%d PRs)", b.ID, len(b.MemberIds))
	for _, ent := range surv {
		if first {
			logutil.WarnIfErr(e.Forge.SetMQStatus(ctx, e.Owner, e.Repo, ent.PrHeadSha, forge.MQStatus{
				State: pg.CheckStatePending, Description: desc, TargetURL: e.prURL(ent.PrNumber),
			}), "set mq status failed", "pr", ent.PrNumber)
		}
	}

	metrics.BatchBuilt(e.Forge.Kind(), e.Owner, e.Repo)
	slog.Info("batch built", "batch", b.ID, "build", b.Builds, "sha", tip, "base", base,
		"current", len(surv), "pending", len(loadPending(b.Pending)))
	return e.rebuildFollowers(ctx, b)
}

// isStackTop reports whether ent tops a stack with at least two unmerged
// members. A lone bottom PR targets the branch itself, so the forge marks it
// merged after a fast-forward.
func (e *Engine) isStackTop(ctx context.Context, ent *pg.QueueEntry) (bool, error) {
	members, err := e.stackMembers(ctx, ent)
	return len(members) >= 2, err
}

// stackMembers returns the unmerged members of ent's stack up to and
// including ent, bottom first, or none when ent is not in a stack.
func (e *Engine) stackMembers(ctx context.Context, ent *pg.QueueEntry) ([]forge.StackPR, error) {
	stack, err := forge.ResolveStack(ctx, e.Forge, e.Owner, e.Repo, ent.PrNumber)
	if err != nil || stack == nil {
		return nil, err
	}
	members, ok := stack.MembersUpTo(ent.PrNumber)
	if !ok {
		return nil, nil
	}
	return slices.DeleteFunc(slices.Clone(members), func(m forge.StackPR) bool { return m.Merged }), nil
}

func stackNumbers(members []forge.StackPR) []int64 {
	out := make([]int64, len(members))
	for i, m := range members {
		out[i] = m.Number
	}
	return out
}

// deferStackTops keeps stack tops out of shared batches, since a stack lands
// through the forge's merge and not by fast-forward to a batch SHA. Entries
// before the first stack top stay current, or the stack top alone when it
// comes first; the rest is pushed onto Pending in queue order.
func (e *Engine) deferStackTops(ctx context.Context, b *pg.Batch, entries []pg.QueueEntry) ([]pg.QueueEntry, error) {
	if len(entries) < 2 {
		return entries, nil
	}
	cut := len(entries)
	for i := range entries {
		top, err := e.isStackTop(ctx, &entries[i])
		if err != nil {
			return nil, err
		}
		if top {
			cut = max(i, 1)
			break
		}
	}
	if cut == len(entries) {
		return entries, nil
	}
	// What follows the cut goes back to the queue, so a stack testing alone
	// holds no other PR: it forms the next batch (or a follower on this one).
	// Only the stack's own lower members wait on it, since they land with it.
	var keep, release []int64
	if first := cut == 1 && len(entries) > 1; first {
		if top, err := e.isStackTop(ctx, &entries[0]); err != nil {
			return nil, err
		} else if top {
			members, err := e.stackMembers(ctx, &entries[0])
			if err != nil {
				return nil, err
			}
			for _, ent := range entries[cut:] {
				if slices.ContainsFunc(members, func(m forge.StackPR) bool { return m.Number == ent.PrNumber }) {
					keep = append(keep, ent.ID)
				} else {
					release = append(release, ent.ID)
				}
			}
		} else {
			release = ids(entries[cut:])
		}
	} else {
		release = ids(entries[cut:])
	}
	if err := e.Queue.ReleaseFromBatch(ctx, b, release); err != nil {
		return nil, fmt.Errorf("release PRs behind a stack: %w", err)
	}
	if len(keep) > 0 {
		b.Pending = append(loadPending(b.Pending), keep).bytes()
		// Late check events for this build's SHA must not reach them.
		logutil.WarnIfErr(e.Queue.ClearMergeBranch(ctx, keep), "clear merge branch failed", "batch", b.ID)
	}
	b.CurrentIds = ids(entries[:cut])
	slog.Info("batch split at a stack", "batch", b.ID, "current", cut, "stack_members_waiting", len(keep), "released", len(release))
	return entries[:cut], nil
}

// markStackLanded records a landed stack: the stack top and the stack's lower
// members waiting in b's pending (the stack merged them too) leave the queue
// as landed, and the next pending slice is popped.
func (e *Engine) markStackLanded(ctx context.Context, b *pg.Batch, members []forge.StackPR) (bool, error) {
	landed := b.CurrentIds
	var waiting []int64
	for _, s := range loadPending(b.Pending) {
		waiting = append(waiting, s...)
	}
	entries, err := e.Queue.GetEntriesByIDs(ctx, waiting)
	if err != nil {
		return false, err
	}
	pending := loadPending(b.Pending)
	for i := range entries {
		ent := &entries[i]
		if slices.ContainsFunc(members, func(m forge.StackPR) bool { return m.Number == ent.PrNumber }) {
			pending = pending.drop(ent.ID)
			landed = append(landed, ent.ID)
			metrics.Dequeued(e.Forge.Kind(), e.Owner, e.Repo, ent, metrics.ReasonMerged)
		}
	}
	b.Pending = pending.bytes()
	b.LandedIds = append(b.LandedIds, landed...)
	b.CurrentIds = nil
	build := popNext(b)
	return build, e.Queue.SaveBatch(ctx, b, slices.Concat(landed, b.EjectedIds)...)
}

type landedStatusHead struct {
	sha      string
	prNumber int64
}

// landedStatusHeads expands queued stack tips before the target branch moves.
// GitHub no longer reliably resolves the stack after its members are merged.
func (e *Engine) landedStatusHeads(ctx context.Context, entries []pg.QueueEntry) ([]landedStatusHead, error) {
	var heads []landedStatusHead
	seen := make(map[string]bool)
	add := func(sha string, prNumber int64) {
		if sha == "" || seen[sha] {
			return
		}
		seen[sha] = true
		heads = append(heads, landedStatusHead{sha: sha, prNumber: prNumber})
	}

	for i := range entries {
		ent := &entries[i]
		stack, err := forge.ResolveStack(ctx, e.Forge, e.Owner, e.Repo, ent.PrNumber)
		if err != nil {
			return nil, fmt.Errorf("resolve landed stack for PR #%d: %w", ent.PrNumber, err)
		}
		if stack != nil {
			if members, ok := stack.MembersUpTo(ent.PrNumber); ok {
				for _, member := range members {
					add(member.HeadSHA, ent.PrNumber)
				}
			}
		}
		add(ent.PrHeadSha, ent.PrNumber)
	}
	return heads, nil
}

// HandlePass lands current_ids by fast-forwarding the target branch to the
// tested SHA, then pops the next pending slice.
func (e *Engine) HandlePass(ctx context.Context, b *pg.Batch) error {
	if b.State != pg.BatchStateTesting {
		return nil
	}
	if awaitsPredecessor(b) {
		return nil
	}
	entries, err := e.Queue.GetEntriesByIDs(ctx, b.CurrentIds)
	if err != nil {
		return err
	}
	// A stack merge the forge still runs is past the point of return: nothing
	// below may eject the stack or start another landing before it ends.
	if len(entries) > 0 {
		pending, err := e.stackMergePending(ctx, b, entries[0].PrNumber)
		if err != nil {
			return err
		}
		switch {
		case pending && len(entries) == 1:
			return e.landStack(ctx, b, &entries[0], true)
		case pending:
			return nil
		case b.StackMerge.Valid && len(entries) > 1:
			// It ended after the landing stopped waiting for it, so the target may
			// have moved: whatever it did, the PRs still open are tested again.
			return e.rebuild(ctx, b)
		}
	}
	// The fast-forward below skips the forge's dependency check.
	held, err := e.holdBlocked(ctx, b, entries)
	if err != nil {
		return err
	}
	if held {
		if len(b.CurrentIds) == 0 {
			return e.next(ctx, b)
		}
		return e.rebuild(ctx, b)
	}
	// Threads, reviews and head checks can change while the batch tests, and
	// a token that bypasses the branch rules lands regardless of them.
	keep, waiting, err := e.ejectUnmergeable(ctx, b, entries)
	switch {
	case err != nil:
		return fmt.Errorf("check mergeability: %w", err)
	case len(keep) == 0:
		return e.next(ctx, b)
	case len(keep) < len(entries):
		return e.rebuild(ctx, b)
	case waiting:
		// The batch stays testing: the next check event or poll retries.
		return nil
	}
	if len(entries) == 1 {
		top, err := e.isStackTop(ctx, &entries[0])
		if err != nil {
			return err
		}
		if top {
			return e.landStack(ctx, b, &entries[0], false)
		}
	}
	if e.SquashEach {
		return e.landSquashEach(ctx, b, entries)
	}
	statusHeads, err := e.landedStatusHeads(ctx, entries)
	if err != nil {
		return err
	}

	sha := b.BranchSha.String
	if err := e.Forge.FastForward(ctx, e.Owner, e.Repo, b.TargetBranch, sha); err != nil {
		var denied *forge.PushDeniedError
		switch {
		case errors.Is(err, forge.ErrNotFastForward):
			if e.retryMoved(ctx, b, "during fast-forward") {
				return e.rebuild(ctx, b)
			}
		case errors.As(err, &denied):
			e.ejectCurrent(ctx, b, metrics.ReasonError, pg.CheckStateError, "gitea-mq cannot push to "+b.TargetBranch,
				fmt.Sprintf("⚠️ Removed from merge queue: gitea-mq is not allowed to push to `%s`.\n\n"+
					"Add the gitea-mq user/app to the branch's push whitelist (or ruleset bypass) and re-schedule.\n\n```\n%s\n```",
					b.TargetBranch, denied.Message))
		default:
			return fmt.Errorf("fast-forward %s: %w", b.TargetBranch, err)
		}
		return e.next(ctx, b)
	}
	tip, visible, err := e.awaitTarget(ctx, b.TargetBranch, sha)
	if err != nil {
		// Unknown outcome: keep the batch; the next check event lands it again.
		return fmt.Errorf("confirm %s landed on %s: %w", sha, b.TargetBranch, err)
	}
	if !visible {
		slog.Error("batch landing not verified", "batch", b.ID, "branch", b.TargetBranch,
			"sha", sha, "tip", tip, "prs", prNumbers(entries))
		e.ejectCurrent(ctx, b, metrics.ReasonNotLanded, pg.CheckStateError, "Landing not visible on "+b.TargetBranch,
			fmt.Sprintf("❌ Removed from merge queue: the forge accepted the fast-forward of `%s` to the tested commit `%s`, "+
				"but `%s` is at `%s`, which does not contain it. This PR did not land; re-schedule it once `%s` accepts pushes again.",
				b.TargetBranch, sha, b.TargetBranch, tip, b.TargetBranch))
		return e.next(ctx, b)
	}
	b.FfRetries = 0

	// Persist before the best-effort forge work: the target already moved.
	landed := b.CurrentIds
	b.LandedIds = append(b.LandedIds, landed...)
	b.CurrentIds = nil
	build := popNext(b)
	if err := e.Queue.SaveBatch(ctx, b, slices.Concat(landed, b.EjectedIds)...); err != nil {
		return err
	}
	slog.Info("batch landed", "batch", b.ID, "sha", sha, "prs", len(entries))
	for i := range entries {
		metrics.Dequeued(e.Forge.Kind(), e.Owner, e.Repo, &entries[i], metrics.ReasonMerged)
	}

	desc := fmt.Sprintf("Merged via batch #%d", b.ID)
	for _, head := range statusHeads {
		logutil.WarnIfErr(e.Forge.SetMQStatus(ctx, e.Owner, e.Repo, head.sha, forge.MQStatus{
			State: pg.CheckStateSuccess, Description: desc, TargetURL: e.prURL(head.prNumber),
		}), "set mq status failed", "pr", head.prNumber)
		merge.SkipPendingMirroredChecks(ctx, e.Forge, e.Owner, e.Repo, head.sha)
	}

	var wg sync.WaitGroup
	for i := range entries {
		ent := &entries[i]
		wg.Go(func() { e.ensureMergedOrClose(ctx, ent, sha, b.ID) })
	}
	wg.Wait()

	return e.finish(ctx, b, build)
}

// landSquashEach lands a green batch by squash-merging each member through
// the forge, in queue order, pinned to its tested head, so every PR shows as
// merged. Each landed PR is persisted at once, so a retry never merges one
// twice. A refused merge stops the landing: that PR is ejected with the
// forge's message and the rest is retested on the new target. Once all are
// merged, the target's tree must equal the tested commit's.
func (e *Engine) landSquashEach(ctx context.Context, b *pg.Batch, entries []pg.QueueEntry) error {
	sl, ok := e.Forge.(forge.SquashLander)
	if !ok {
		return fmt.Errorf("%w (%s)", ErrNoSquashLander, e.Forge.Kind())
	}
	tested := b.BranchSha.String
	// The merges apply onto the live target, which must be the tested base.
	up, err := e.Forge.IsUpToDate(ctx, e.Owner, e.Repo, b.TargetBranch, tested)
	if err != nil {
		return fmt.Errorf("check target tip of %s: %w", b.TargetBranch, err)
	}
	if !up && b.BaseSha.Valid {
		// Built on an earlier batch that landed as the forge's own commits.
		if up, err = e.baseLanded(ctx, b); err != nil {
			return err
		}
	}
	if !up {
		if e.retryMoved(ctx, b, "before landing") {
			return e.rebuild(ctx, b)
		}
		return e.next(ctx, b)
	}
	keep, err := e.ejectStackedOnUntested(ctx, b, entries)
	switch {
	case err != nil:
		return err
	case len(keep) == 0:
		b.CurrentIds = nil
		return e.next(ctx, b)
	case len(keep) < len(entries):
		b.CurrentIds = ids(keep)
		return e.rebuild(ctx, b)
	}
	testedTree, err := sl.CommitTree(ctx, e.Owner, e.Repo, tested)
	if err != nil {
		return err
	}

	desc := fmt.Sprintf("Merged via batch #%d", b.ID)
	var landed []int64
	var build bool
	for i := range entries {
		ent := &entries[i]
		pr, err := e.Forge.GetPR(ctx, e.Owner, e.Repo, ent.PrNumber)
		if err != nil {
			return fmt.Errorf("read PR #%d before merging: %w", ent.PrNumber, err)
		}
		if !pr.Merged {
			// The forge requires the gitea-mq check on the head it merges.
			logutil.WarnIfErr(e.Forge.SetMQStatus(ctx, e.Owner, e.Repo, ent.PrHeadSha, forge.MQStatus{
				State: pg.CheckStateSuccess, Description: desc, TargetURL: e.prURL(ent.PrNumber),
			}), "set mq status failed", "pr", ent.PrNumber)
			done, err := e.squashMember(ctx, sl, b, ent, desc)
			if err == nil && !done {
				// Still merging: the next poll looks again before anything else lands.
				return nil
			}
			if err != nil {
				var refused *forge.MergeRefusedError
				if errors.As(err, &refused) {
					pushed, err := e.headMoved(ctx, ent)
					if err != nil {
						return err
					}
					return e.stopSquashLanding(ctx, b, landed, ent, entries[i+1:], refused, pushed)
				}
				slog.Error("batch squash merge failed; landing paused", "batch", b.ID, "pr", ent.PrNumber,
					"landed", landed, "error", err)
				return fmt.Errorf("squash-merge PR #%d: %w", ent.PrNumber, err)
			}
		}
		merge.SkipPendingMirroredChecks(ctx, e.Forge, e.Owner, e.Repo, ent.PrHeadSha)
		b.LandedIds = append(b.LandedIds, ent.ID)
		b.CurrentIds = slices.DeleteFunc(b.CurrentIds, func(id int64) bool { return id == ent.ID })
		if len(b.CurrentIds) == 0 {
			// Saved with the last PR: a batch left testing nothing is never
			// looked at again, and no other batch forms behind it.
			b.FfRetries = 0
			build = popNext(b)
		}
		if err := e.Queue.SaveBatch(ctx, b, slices.Concat([]int64{ent.ID}, b.EjectedIds)...); err != nil {
			return err
		}
		metrics.Dequeued(e.Forge.Kind(), e.Owner, e.Repo, ent, metrics.ReasonMerged)
		landed = append(landed, ent.PrNumber)
	}
	slog.Info("batch landed", "batch", b.ID, "prs", landed, "via", "squash-each")
	// The PRs are merged either way: a failed read must not stop the queue.
	logutil.WarnIfErr(e.verifyLandedTree(ctx, b, testedTree, landed), "verify landed tree failed", "batch", b.ID)
	return e.finish(ctx, b, build)
}

// squashMember squash-merges one member of a green batch, pinned to its tested
// head. The forge refuses the plain merge of a PR that was put in a stack while
// it was queued, so that one goes through the stack merge, with whatever is
// still open below it. It reports false while that merge still runs.
func (e *Engine) squashMember(ctx context.Context, sl forge.SquashLander, b *pg.Batch, ent *pg.QueueEntry, desc string) (bool, error) {
	members, err := e.stackMembers(ctx, ent)
	if err != nil {
		return false, fmt.Errorf("resolve stack of PR #%d: %w", ent.PrNumber, err)
	}
	if len(members) == 0 {
		_, err := sl.SquashMerge(ctx, e.Owner, e.Repo, ent.PrNumber, ent.PrHeadSha)
		return err == nil, err
	}
	if m, err := e.untestedBelow(ctx, ent, members); err != nil {
		return false, err
	} else if m != nil {
		return false, &forge.MergeRefusedError{Number: ent.PrNumber, Message: fmt.Sprintf("It was put on top of #%d while it landed.", m.Number)}
	}
	for _, m := range members {
		logutil.WarnIfErr(e.Forge.SetMQStatus(ctx, e.Owner, e.Repo, m.HeadSHA, forge.MQStatus{
			State: pg.CheckStateSuccess, Description: desc, TargetURL: e.prURL(m.Number),
		}), "set mq status failed", "pr", m.Number)
	}
	slog.Info("batch member was stacked while queued; merging it through its stack", "batch", b.ID, "pr", ent.PrNumber, "members", stackNumbers(members))
	b.StackMerge = pgtype.Text{Valid: true}
	if err := e.Queue.SaveBatch(ctx, b); err != nil {
		return false, err
	}
	if err := sl.SquashMergeStack(ctx, e.Owner, e.Repo, ent.PrNumber, ent.PrHeadSha); err != nil {
		if refusal(err) == nil {
			err = &forge.MergeRefusedError{Number: ent.PrNumber, Message: err.Error()}
		}
		return false, err
	}
	if r, ok := e.Forge.(forge.MergeResulter); ok {
		b.StackMerge.String = r.MergeID(e.Owner, e.Repo, ent.PrNumber)
		if err := e.Queue.SaveBatch(ctx, b); err != nil {
			return false, err
		}
	}
	w, err := e.awaitStackMerged(ctx, ent.PrNumber, members)
	switch {
	case err != nil:
		return false, fmt.Errorf("await stack merge of PR #%d: %w", ent.PrNumber, err)
	case len(w.open) == 0:
		b.StackMerge = pgtype.Text{}
		return true, nil
	case w.result != nil && w.result.Status == forge.MergePending:
		slog.Warn("stack merge still running; the next poll looks again", "batch", b.ID, "pr", ent.PrNumber, "waited", w.waited)
		return false, nil
	}
	msg := fmt.Sprintf("The stack merge ended without merging it (waited %s).", w.waited.Round(time.Second))
	if w.result != nil && w.result.Message != "" {
		msg = w.result.Message
	}
	return false, &forge.MergeRefusedError{Number: ent.PrNumber, Message: msg}
}

// untestedBelow returns the lowest PR under ent in its stack whose head ent's
// tested head does not contain, so no build held it; nil when there is none.
func (e *Engine) untestedBelow(ctx context.Context, ent *pg.QueueEntry, members []forge.StackPR) (*forge.StackPR, error) {
	for i := range members {
		if members[i].Number == ent.PrNumber {
			continue
		}
		in, err := e.Forge.IsUpToDate(ctx, e.Owner, e.Repo, members[i].HeadSHA, ent.PrHeadSha)
		if err != nil {
			return nil, fmt.Errorf("check #%d is in the tested head of #%d: %w", members[i].Number, ent.PrNumber, err)
		}
		if !in {
			return &members[i], nil
		}
	}
	return nil, nil
}

// ejectStackedOnUntested takes out every PR that was put on top of a PR its
// build never held: the stack merge would land that one untested. It returns
// the others.
func (e *Engine) ejectStackedOnUntested(ctx context.Context, b *pg.Batch, entries []pg.QueueEntry) ([]pg.QueueEntry, error) {
	var keep []pg.QueueEntry
	for i := range entries {
		ent := &entries[i]
		members, err := e.stackMembers(ctx, ent)
		if err != nil {
			return nil, fmt.Errorf("resolve stack of PR #%d: %w", ent.PrNumber, err)
		}
		m, err := e.untestedBelow(ctx, ent, members)
		if err != nil {
			return nil, err
		}
		if m == nil {
			keep = append(keep, *ent)
			continue
		}
		if pushed, err := e.headMoved(ctx, ent); err != nil {
			return nil, err
		} else if pushed && e.RequeueOnPush {
			// Restacked and pushed: it re-enters by itself at the new head.
			e.dropPushed(ctx, b, ent)
			continue
		}
		slog.Warn("batch member is stacked on an untested PR", "batch", b.ID, "pr", ent.PrNumber, "below", m.Number)
		e.eject(ctx, b, ent, metrics.ReasonNotMergeable, pg.CheckStateError, fmt.Sprintf("Stacked on #%d, which was not tested", m.Number),
			fmt.Sprintf("⚠️ Removed from merge queue: this PR now sits on top of #%d in a stack, and its branch does not contain #%d's head `%s`, "+
				"so they were never tested together. Restack (`gh stack rebase`), push, then queue the top PR of the stack; "+
				"or take this PR out of the stack and queue it again.", m.Number, m.Number, m.HeadSHA))
	}
	return keep, nil
}

// verifyLandedTree checks, after squash merges, that the target's tree is
// the tested batch commit's. A mismatch (something else changed the target
// meanwhile) is logged, counted and commented on every landed PR.
func (e *Engine) verifyLandedTree(ctx context.Context, b *pg.Batch, testedTree string, landed []int64) error {
	sl, ok := e.Forge.(forge.SquashLander)
	if !ok {
		return fmt.Errorf("%w (%s)", ErrNoSquashLander, e.Forge.Kind())
	}
	tested := b.BranchSha.String
	tip, err := e.Forge.BranchSHA(ctx, e.Owner, e.Repo, b.TargetBranch)
	if err != nil {
		return fmt.Errorf("read %s after landing: %w", b.TargetBranch, err)
	}
	tree, err := sl.CommitTree(ctx, e.Owner, e.Repo, tip)
	if err != nil {
		return err
	}
	if tree == testedTree {
		return nil
	}
	slog.Error("batch landed on an untested tree", "batch", b.ID, "branch", b.TargetBranch, "tip", tip,
		"tree", tree, "tested", tested, "tested_tree", testedTree, "prs", landed)
	metrics.LandTreeMismatch(e.Forge.Kind(), e.Owner, e.Repo)
	for _, n := range landed {
		logutil.WarnIfErr(e.Forge.Comment(ctx, e.Owner, e.Repo, n, fmt.Sprintf(
			"⚠️ Merged via batch #%d, but `%s` at `%s` now differs from the tested batch commit `%s`: "+
				"something else changed `%s` while gitea-mq was landing, so this exact state was not tested together.",
			b.ID, b.TargetBranch, tip, tested, b.TargetBranch)), "post comment failed", "pr", n)
	}
	return nil
}

// ejectRefused ejects a PR whose merge the forge refused, quoting the forge.
// A refusal for a missing token permission gets its own reason and says
// which permission to grant.
func (e *Engine) ejectRefused(ctx context.Context, b *pg.Batch, ent *pg.QueueEntry, refused *forge.MergeRefusedError, extra string) {
	reason, status := metrics.ReasonMergeRefused, "Merge refused by the forge"
	hint := "Fix what the forge reports, then re-schedule."
	if refused.Permission != "" {
		reason, status = metrics.ReasonMissingPermission, "gitea-mq lacks the "+refused.Permission+" permission"
		hint = fmt.Sprintf("gitea-mq's token lacks the `%s` permission. For the GitHub App, grant **Repository permissions → "+
			"Workflows: Read and write** in the App's settings (Developer settings → GitHub Apps → the App → Permissions & events), "+
			"accept the new permission on the installation, then re-schedule.", refused.Permission)
		if refused.Permission != "workflows" {
			hint = fmt.Sprintf("gitea-mq's token lacks the `%s` permission; grant it, then re-schedule.", refused.Permission)
		}
	}
	slog.Error("batch member refused by the forge", "batch", b.ID, "pr", ent.PrNumber, "status", refused.Status,
		"permission", refused.Permission, "message", refused.Message)
	e.eject(ctx, b, ent, reason, pg.CheckStateError, status,
		fmt.Sprintf("❌ Removed from merge queue: the forge refused to merge this PR%s:\n\n```\n%s\n```\n\n%s%s",
			httpStatus(refused.Status), refused.Message, hint, extra))
}

// httpStatus names the status of a refusal; a background merge has none.
func httpStatus(code int) string {
	if code == 0 {
		return ""
	}
	return fmt.Sprintf(" (HTTP %d)", code)
}

// refusal returns err's *forge.MergeRefusedError, or nil.
func refusal(err error) *forge.MergeRefusedError {
	var refused *forge.MergeRefusedError
	if errors.As(err, &refused) {
		return refused
	}
	return nil
}

// headMoved reports whether ent's PR has commits pushed after it was tested.
func (e *Engine) headMoved(ctx context.Context, ent *pg.QueueEntry) (bool, error) {
	pr, err := e.Forge.GetPR(ctx, e.Owner, e.Repo, ent.PrNumber)
	if err != nil {
		return false, fmt.Errorf("read PR #%d: %w", ent.PrNumber, err)
	}
	return pr != nil && pr.HeadSHA != "" && pr.HeadSHA != ent.PrHeadSha, nil
}

// RequeueComment tells the author of a PR that got new commits while queued
// (RequeueOnPush) that it left batchID (0: the queue) and comes back by
// itself.
func RequeueComment(batchID int64) string {
	left := "left the merge queue"
	if batchID != 0 {
		left = fmt.Sprintf("left batch #%d", batchID)
	}
	return "New commits pushed: this PR " + left + " and re-enters the queue once the new commit's checks pass."
}

// dropPushed takes a PR whose head moved out of the batch but keeps its
// merge intent, so the poller re-enqueues it at the new head once green.
func (e *Engine) dropPushed(ctx context.Context, b *pg.Batch, ent *pg.QueueEntry) {
	merge.SkipPendingMirroredChecks(ctx, e.Forge, e.Owner, e.Repo, ent.PrHeadSha)
	logutil.WarnIfErr(e.Forge.Comment(ctx, e.Owner, e.Repo, ent.PrNumber, RequeueComment(b.ID)), "post comment failed", "pr", ent.PrNumber)
	// The next SaveBatch deletes EjectedIds from the queue.
	b.EjectedIds = append(b.EjectedIds, ent.ID)
	metrics.Dequeued(e.Forge.Kind(), e.Owner, e.Repo, ent, metrics.ReasonPushed)
	slog.Info("PR left the batch after a new push; it re-enters once its checks pass", "batch", b.ID, "pr", ent.PrNumber)
}

// requeuePushed ends the batch of a stack that did not merge because its top
// got new commits; like any pushed PR it re-enters by itself. It reports false,
// with nothing done, when the push is not the reason.
func (e *Engine) requeuePushed(ctx context.Context, b *pg.Batch, ent *pg.QueueEntry) (bool, error) {
	if !e.RequeueOnPush {
		return false, nil
	}
	pushed, err := e.headMoved(ctx, ent)
	if err != nil || !pushed {
		return false, err
	}
	e.dropPushed(ctx, b, ent)
	b.CurrentIds = nil
	return true, e.next(ctx, b)
}

// stopSquashLanding ejects the PR whose merge the forge refused and sends the
// members after it back to be retested on the target as it now stands.
func (e *Engine) stopSquashLanding(ctx context.Context, b *pg.Batch, landed []int64, ent *pg.QueueEntry, rest []pg.QueueEntry, refused *forge.MergeRefusedError, pushed bool) error {
	slog.Error("batch landing stopped: merge refused", "batch", b.ID, "pr", ent.PrNumber, "status", refused.Status,
		"message", refused.Message, "permission", refused.Permission, "pushed", pushed, "landed", landed, "retesting", prNumbers(rest))
	already := "nothing"
	if len(landed) > 0 {
		refs := make([]string, len(landed))
		for i, n := range landed {
			refs[i] = fmt.Sprintf("#%d", n)
		}
		already = strings.Join(refs, ", ")
	}
	if pushed && e.RequeueOnPush {
		e.dropPushed(ctx, b, ent)
	} else {
		e.ejectRefused(ctx, b, ent, refused, fmt.Sprintf("\n\nAlready landed from batch #%d: %s.", b.ID, already))
	}
	b.CurrentIds = ids(rest)
	if len(rest) == 0 {
		return e.next(ctx, b)
	}
	for i := range rest {
		logutil.WarnIfErr(e.Forge.SetMQStatus(ctx, e.Owner, e.Repo, rest[i].PrHeadSha, forge.MQStatus{
			State:       pg.CheckStatePending,
			Description: fmt.Sprintf("Retesting batch #%d after #%d was refused", b.ID, ent.PrNumber),
			TargetURL:   e.prURL(rest[i].PrNumber),
		}), "set mq status failed", "pr", rest[i].PrNumber)
	}
	return e.rebuild(ctx, b)
}

// awaitTarget polls branch until it contains sha (it may already have moved
// past it). It returns the last tip seen; err is set only when the last read
// failed, i.e. the outcome is unknown.
func (e *Engine) awaitTarget(ctx context.Context, branch, sha string) (tip string, landed bool, err error) {
	interval := cmp.Or(e.LandedPollInterval, time.Second)
	for i := range cmp.Or(e.LandedPollAttempts, landedPollAttempts) {
		if i > 0 {
			select {
			case <-ctx.Done():
				return tip, false, ctx.Err()
			case <-time.After(interval):
			}
		}
		tip, err = e.Forge.BranchSHA(ctx, e.Owner, e.Repo, branch)
		if err != nil {
			continue
		}
		if tip == sha {
			return tip, true, nil
		}
		var contains bool
		if contains, err = e.Forge.IsUpToDate(ctx, e.Owner, e.Repo, sha, tip); err == nil && contains {
			return tip, true, nil
		}
	}
	return tip, false, err
}

func prNumbers(entries []pg.QueueEntry) []int64 {
	out := make([]int64, len(entries))
	for i := range entries {
		out[i] = entries[i].PrNumber
	}
	return out
}

// retryMoved counts a landing that found the target moved. It reports
// whether to rebuild; once retries run out the current members are ejected.
func (e *Engine) retryMoved(ctx context.Context, b *pg.Batch, when string) bool {
	b.FfRetries++
	if b.FfRetries < MaxFFRetries {
		slog.Info("batch landing raced; rebuilding", "batch", b.ID, "retry", b.FfRetries)
		return true
	}
	e.ejectCurrent(ctx, b, metrics.ReasonError, pg.CheckStateError, "Target branch moved repeatedly",
		fmt.Sprintf("⚠️ Removed from merge queue: the target branch moved %s "+
			"%d times in a row — is something else pushing to `%s`?", when, MaxFFRetries, b.TargetBranch))
	return false
}

// landStack lands a stack top through the forge's stack merge (GitHub
// merge-async). A fast-forward would land the commits but leave every member
// above the bottom open: their bases are stack branches, which never move.
// The forge re-checks gitea-mq on every member, so all are set first. With
// requested, the merge was asked for before and is only waited for.
func (e *Engine) landStack(ctx context.Context, b *pg.Batch, ent *pg.QueueEntry, requested bool) error {
	if !requested {
		// The forge merges onto the current target tip, which must be the tested one.
		up, err := e.Forge.IsUpToDate(ctx, e.Owner, e.Repo, b.TargetBranch, b.BranchSha.String)
		if err != nil {
			return fmt.Errorf("check target tip of %s: %w", b.TargetBranch, err)
		}
		if !up && b.BaseSha.Valid {
			// Built on an earlier batch that landed as the forge's own commits.
			if up, err = e.baseLanded(ctx, b); err != nil {
				return err
			}
		}
		if !up {
			if e.retryMoved(ctx, b, "before the stack merge") {
				return e.rebuild(ctx, b)
			}
			return e.next(ctx, b)
		}
	}
	members, err := e.stackMembers(ctx, ent)
	if err != nil {
		return fmt.Errorf("resolve stack of PR #%d: %w", ent.PrNumber, err)
	}
	// In squash-each mode the build replays each member, so no head is in it;
	// the tree check after the merge proves what landed instead.
	var testedTree string
	if e.SquashEach {
		sl, ok := e.Forge.(forge.SquashLander)
		if !ok {
			return fmt.Errorf("%w (%s)", ErrNoSquashLander, e.Forge.Kind())
		}
		if testedTree, err = sl.CommitTree(ctx, e.Owner, e.Repo, b.BranchSha.String); err != nil {
			return err
		}
	}
	// The stack merge lands each member's current head, which must be what
	// was tested: a member pushed without a restack is not in the build.
	if e.SquashEach && !requested {
		keep, err := e.ejectStackedOnUntested(ctx, b, []pg.QueueEntry{*ent})
		if err != nil {
			return err
		}
		if len(keep) == 0 {
			b.CurrentIds = nil
			return e.next(ctx, b)
		}
	}
	for _, m := range members {
		if e.SquashEach || requested {
			break
		}
		in, err := e.Forge.IsUpToDate(ctx, e.Owner, e.Repo, m.HeadSHA, b.BranchSha.String)
		if err != nil {
			return fmt.Errorf("check #%d is in the tested commit: %w", m.Number, err)
		}
		if !in {
			e.eject(ctx, b, ent, metrics.ReasonPushed, pg.CheckStateError, "A stack member changed since it was tested",
				fmt.Sprintf("⚠️ Removed from merge queue: #%d's head `%s` is not in the tested commit `%s`, so it has commits that were never tested "+
					"with this stack. Restack the stack (`gh stack rebase`), push, then re-schedule.", m.Number, m.HeadSHA, b.BranchSha.String))
			b.CurrentIds = nil
			return e.next(ctx, b)
		}
	}

	statusHeads, err := e.landedStatusHeads(ctx, []pg.QueueEntry{*ent})
	if err != nil {
		return err
	}
	setAll := func(st forge.MQStatus) {
		for _, head := range statusHeads {
			st.TargetURL = e.prURL(head.prNumber)
			logutil.WarnIfErr(e.Forge.SetMQStatus(ctx, e.Owner, e.Repo, head.sha, st),
				"set mq status failed", "pr", head.prNumber)
		}
	}
	if !requested {
		setAll(forge.MQStatus{State: pg.CheckStateSuccess, Description: fmt.Sprintf("Merging stack via batch #%d", b.ID)})
		// Lower members were never queued, so only the top has mirrored checks.
		merge.SkipPendingMirroredChecks(ctx, e.Forge, e.Owner, e.Repo, ent.PrHeadSha)
		// Saved before the forge hears of it: a crash in between leaves a merge
		// that may not exist, never one nobody knows of.
		b.StackMerge = pgtype.Text{Valid: true}
		if err := e.Queue.SaveBatch(ctx, b); err != nil {
			return err
		}
	}
	// Asking again for a merge already running or done is answered with it.
	if b.StackMerge.String == "" {
		if err := e.mergeStack(ctx, ent); err != nil {
			if requeued, moveErr := e.requeuePushed(ctx, b, ent); requeued || moveErr != nil {
				return moveErr
			}
			setAll(forge.MQStatus{State: pg.CheckStateError, Description: "Stack merge failed"})
			e.eject(ctx, b, ent, metrics.ReasonError, pg.CheckStateError, "Stack merge failed",
				fmt.Sprintf("❌ Removed from merge queue: the forge refused to merge the stack.\n\n```\n%v\n```\n\n"+
					"Check the required checks and rules of every PR in the stack, then re-schedule.", err))
			b.CurrentIds = nil
			return e.next(ctx, b)
		}
		if r, ok := e.Forge.(forge.MergeResulter); ok {
			b.StackMerge.String = r.MergeID(e.Owner, e.Repo, ent.PrNumber)
			if err := e.Queue.SaveBatch(ctx, b); err != nil {
				return err
			}
		}
	}
	// The forge merges in the background and can still refuse a member, so
	// the stack counts as landed only once every member reads as merged. The
	// wait also keeps the next batch from racing the merge on the target.
	w, err := e.awaitStackMerged(ctx, ent.PrNumber, members)
	if err != nil {
		return fmt.Errorf("await stack merge of PR #%d: %w", ent.PrNumber, err)
	}
	if len(w.open) > 0 {
		slog.Error("batch stack merge not verified", "batch", b.ID, "pr", ent.PrNumber,
			"open", stackNumbers(w.open), "waited", w.waited, "merge_result", w.result)
		if w.result != nil && w.result.Status == forge.MergePending {
			// It may still land. Giving the target to the next batch now would
			// let it land on top of that one, a combination CI never ran.
			slog.Warn("stack merge still running; the next poll looks again", "batch", b.ID, "pr", ent.PrNumber, "waited", w.waited)
			return nil
		}
		// Only a definite failure with nothing merged may land another way;
		// a pending merge could still run and land every member twice. In
		// squash-each mode there is no other way: a fast-forward would land
		// raw commits and leave the members closed.
		if !e.SquashEach && w.result != nil && w.result.Status == forge.MergeFailed && len(w.open) == len(members) {
			return e.landStackByFastForward(ctx, b, ent, members, setAll, w.result.Message)
		}
		if len(w.open) == len(members) {
			if requeued, err := e.requeuePushed(ctx, b, ent); requeued || err != nil {
				return err
			}
		}
		setAll(forge.MQStatus{State: pg.CheckStateError, Description: "Stack merge did not complete"})
		e.eject(ctx, b, ent, metrics.ReasonNotLanded, pg.CheckStateError, "Stack merge did not complete",
			e.stackNotMergedComment(ctx, b.TargetBranch, members, w))
		b.CurrentIds = nil
		return e.next(ctx, b)
	}
	b.FfRetries = 0
	e.rememberLanded(ent.PrNumber, ent.PrHeadSha)

	build, err := e.markStackLanded(ctx, b, members)
	if err != nil {
		return err
	}
	slog.Info("batch landed", "batch", b.ID, "sha", b.BranchSha.String, "prs", 1, "via", "stack merge",
		"pr", ent.PrNumber, "members", stackNumbers(members), "squash", e.SquashEach)
	metrics.Dequeued(e.Forge.Kind(), e.Owner, e.Repo, ent, metrics.ReasonMerged)
	if e.SquashEach {
		logutil.WarnIfErr(e.verifyLandedTree(ctx, b, testedTree, stackNumbers(members)), "verify landed tree failed", "batch", b.ID)
	}
	return e.finish(ctx, b, build)
}

// stackMergePending reports whether the stack merge gitea-mq asked the forge
// for may still run. The batch remembers it, so it holds across a restart.
func (e *Engine) stackMergePending(ctx context.Context, b *pg.Batch, top int64) (bool, error) {
	r, ok := e.Forge.(forge.MergeResulter)
	if !ok || !b.StackMerge.Valid {
		return false, nil
	}
	if b.StackMerge.String == "" {
		return true, nil
	}
	if r.MergeID(e.Owner, e.Repo, top) == "" {
		r.ResumeMerge(e.Owner, e.Repo, top, b.StackMerge.String)
	}
	res, err := r.LastMergeResult(ctx, e.Owner, e.Repo, top)
	if err != nil {
		return false, fmt.Errorf("read stack merge of PR #%d: %w", top, err)
	}
	return res != nil && res.Status == forge.MergePending, nil
}

// mergeStack requests the forge's stack merge of ent's stack: in squash-each
// mode one squash commit per member, pinned to the tested top head.
func (e *Engine) mergeStack(ctx context.Context, ent *pg.QueueEntry) error {
	if !e.SquashEach {
		return e.Forge.MergePR(ctx, e.Owner, e.Repo, ent.PrNumber)
	}
	sl, ok := e.Forge.(forge.SquashLander)
	if !ok {
		return fmt.Errorf("%w (%s)", ErrNoSquashLander, e.Forge.Kind())
	}
	return sl.SquashMergeStack(ctx, e.Owner, e.Repo, ent.PrNumber, ent.PrHeadSha)
}

// stackWait is how a stack merge ended: the members still open, how long
// the wait took, and the forge's own result of the merge when it reports one.
type stackWait struct {
	open   []forge.StackPR
	waited time.Duration
	result *forge.MergeResult
}

// awaitStackMerged polls until every member reads as merged. It stops early
// once the forge reports the merge of top failed.
func (e *Engine) awaitStackMerged(ctx context.Context, top int64, members []forge.StackPR) (stackWait, error) {
	interval := cmp.Or(e.StackMergedPollInterval, time.Second)
	attempts := cmp.Or(e.StackMergedPollAttempts, stackMergedBaseAttempts+stackMergedAttemptsPerMember*len(members))
	start := time.Now()
	w := stackWait{open: members}
	resulter, _ := e.Forge.(forge.MergeResulter)
	for i := range attempts {
		if i > 0 {
			select {
			case <-ctx.Done():
				w.waited = time.Since(start)
				return w, ctx.Err()
			case <-time.After(interval):
			}
		}
		w.open = slices.DeleteFunc(slices.Clone(w.open), func(m forge.StackPR) bool {
			pr, err := e.Forge.GetPR(ctx, e.Owner, e.Repo, m.Number)
			return err == nil && pr != nil && pr.Merged
		})
		if len(w.open) == 0 {
			break
		}
		if resulter != nil {
			res, err := resulter.LastMergeResult(ctx, e.Owner, e.Repo, top)
			if err != nil {
				slog.Warn("read stack merge result", "pr", top, "error", err)
			} else if res != nil {
				w.result = res
				if res.Status == forge.MergeFailed {
					break
				}
			}
		}
	}
	w.waited = time.Since(start)
	return w, nil
}

// landStackByFastForward lands a stack whose forge merge failed the way a
// batch lands: the target is fast-forwarded to the tested SHA, which holds
// every member's head, and the members are closed with that SHA. It refuses,
// ejecting the stack, unless the target is still the tested base and every
// member head is in the tested commit.
func (e *Engine) landStackByFastForward(ctx context.Context, b *pg.Batch, ent *pg.QueueEntry, members []forge.StackPR, setAll func(forge.MQStatus), mergeErr string) error {
	sha := b.BranchSha.String
	refuse := func(why string) error {
		setAll(forge.MQStatus{State: pg.CheckStateError, Description: "Stack merge failed"})
		slog.Error("batch stack fast-forward refused", "batch", b.ID, "pr", ent.PrNumber, "merge_error", mergeErr, "why", why)
		e.eject(ctx, b, ent, metrics.ReasonNotLanded, pg.CheckStateError, "Stack merge failed",
			fmt.Sprintf("❌ Removed from merge queue: the forge's stack merge failed:\n\n```\n%s\n```\n\n"+
				"gitea-mq could not land the tested commit `%s` instead: %s. Nothing from this stack landed; re-schedule once fixed.",
				mergeErr, sha, why))
		b.CurrentIds = nil
		return e.next(ctx, b)
	}

	up, err := e.Forge.IsUpToDate(ctx, e.Owner, e.Repo, b.TargetBranch, sha)
	if err != nil {
		return fmt.Errorf("check target tip of %s: %w", b.TargetBranch, err)
	}
	if !up {
		return refuse(fmt.Sprintf("`%s` moved since the stack was tested", b.TargetBranch))
	}
	for _, m := range members {
		in, err := e.Forge.IsUpToDate(ctx, e.Owner, e.Repo, m.HeadSHA, sha)
		if err != nil {
			return fmt.Errorf("check #%d is in the tested commit: %w", m.Number, err)
		}
		if !in {
			return refuse(fmt.Sprintf("#%d's head `%s` is not in the tested commit", m.Number, m.HeadSHA))
		}
	}
	if err := e.Forge.FastForward(ctx, e.Owner, e.Repo, b.TargetBranch, sha); err != nil {
		var denied *forge.PushDeniedError
		switch {
		case errors.Is(err, forge.ErrNotFastForward):
			return refuse(fmt.Sprintf("`%s` moved since the stack was tested", b.TargetBranch))
		case errors.As(err, &denied):
			return refuse("the push was denied: " + denied.Message)
		default:
			return fmt.Errorf("fast-forward %s: %w", b.TargetBranch, err)
		}
	}
	tip, visible, err := e.awaitTarget(ctx, b.TargetBranch, sha)
	if err != nil {
		return fmt.Errorf("confirm %s landed on %s: %w", sha, b.TargetBranch, err)
	}
	if !visible {
		return refuse(fmt.Sprintf("the fast-forward was accepted but `%s` is at `%s`", b.TargetBranch, tip))
	}

	b.FfRetries = 0
	build, err := e.markStackLanded(ctx, b, members)
	if err != nil {
		return err
	}
	slog.Warn("batch landed", "batch", b.ID, "sha", sha, "prs", 1, "via", "fast-forward after failed stack merge",
		"pr", ent.PrNumber, "members", stackNumbers(members), "merge_error", mergeErr)
	metrics.Dequeued(e.Forge.Kind(), e.Owner, e.Repo, ent, metrics.ReasonMerged)
	for _, m := range members {
		logutil.WarnIfErr(e.Forge.Comment(ctx, e.Owner, e.Repo, m.Number, fmt.Sprintf(
			"✅ Merged as `%s` via batch #%d. The forge's stack merge failed (%s), so gitea-mq fast-forwarded `%s` "+
				"to the tested commit, which contains this PR.", sha, b.ID, mergeErr, b.TargetBranch)),
			"post comment failed", "pr", m.Number)
		logutil.WarnIfErr(e.Forge.ClosePR(ctx, e.Owner, e.Repo, m.Number), "close pr failed", "pr", m.Number)
	}
	return e.finish(ctx, b, build)
}

// stackNotMergedComment names every member still open after a stack merge,
// with the forge's merge result, mergeable state and blockers, and the
// members that merged.
func (e *Engine) stackNotMergedComment(ctx context.Context, base string, members []forge.StackPR, w stackWait) string {
	blockers, err := forge.MergeBlockers(ctx, e.Forge, e.Owner, e.Repo, base, stackNumbers(w.open))
	if err != nil {
		slog.Warn("diagnose stack merge: merge blockers", "error", err)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "❌ Removed from merge queue: the forge accepted the stack merge, but after %s these PRs are still not merged:\n\n",
		w.waited.Round(time.Second))
	open := w.open
	for _, m := range open {
		fmt.Fprintf(&b, "- #%d", m.Number)
		var why []string
		pr, err := e.Forge.GetPR(ctx, e.Owner, e.Repo, m.Number)
		switch {
		case err != nil:
			why = append(why, fmt.Sprintf("state unknown (%v)", err))
		case pr != nil && pr.MergeableState != "":
			why = append(why, fmt.Sprintf("mergeable state `%s`", pr.MergeableState))
		}
		why = append(why, blockers[m.Number]...)
		if len(why) > 0 {
			b.WriteString(": " + strings.Join(why, "; "))
		}
		b.WriteString("\n")
	}
	var merged []string
	for _, m := range members {
		if !slices.ContainsFunc(open, func(o forge.StackPR) bool { return o.Number == m.Number }) {
			merged = append(merged, fmt.Sprintf("#%d", m.Number))
		}
	}
	if len(merged) == 0 {
		merged = []string{"none"}
	}
	fmt.Fprintf(&b, "\nMerged: %s.\n\n", strings.Join(merged, ", "))
	if w.result != nil {
		fmt.Fprintf(&b, "The forge reports this merge as `%s`", w.result.Status)
		if w.result.Message != "" {
			fmt.Fprintf(&b, ": %s", w.result.Message)
		}
		b.WriteString(".\n\n")
	}
	b.WriteString("Fix what blocks them (review threads, reviews, required checks), then re-schedule.")
	return b.String()
}

// maxFindings caps the findings quoted per failed job in an eject comment.
const maxFindings = 5

// checkFailedComment tells the author of a PR ejected for a red build what
// failed: each failed CI job on the build, linked, with its first findings or
// else its output. Without any it names the check that decided the build.
func (e *Engine) checkFailedComment(ctx context.Context, b *pg.Batch, pr int64, failedCheck, targetURL string) string {
	checks := e.failedChecks(ctx, b)
	if len(checks) > 0 {
		return e.failedComment(checks, b.BranchSha.String, pr)
	}
	ref := failedCheck
	if targetURL != "" {
		ref = fmt.Sprintf("[%s](%s)", failedCheck, targetURL)
	}
	return "❌ Removed from merge queue: Check failed: " + ref + e.ejectHint(pr)
}

// failedComment names the jobs that failed on sha, with what they reported.
func (e *Engine) failedComment(checks []forge.FailedCheck, sha string, pr int64) string {
	var c strings.Builder
	fmt.Fprintf(&c, "❌ Removed from merge queue: these jobs failed on `%s`:\n", sha)
	for _, fc := range checks {
		fmt.Fprintf(&c, "\n- [%s](%s)", fc.Name, fc.URL)
		if len(fc.Findings) == 0 {
			if out := checkOutput(fc); out != "" {
				c.WriteString(": " + out)
			}
		}
		for _, f := range fc.Findings[:min(len(fc.Findings), maxFindings)] {
			fmt.Fprintf(&c, "\n  - `%s`", f)
		}
		if more := len(fc.Findings) - maxFindings; more > 0 {
			fmt.Fprintf(&c, "\n  - +%d more", more)
		}
	}
	return c.String() + e.ejectHint(pr)
}

func (e *Engine) ejectHint(pr int64) string {
	if e.EjectHint == "" {
		return ""
	}
	return "\n\n" + strings.ReplaceAll(e.EjectHint, "{pr}", strconv.FormatInt(pr, 10))
}

// failedChecks returns the failed CI jobs of b's build for the eject comment:
// required checks (an aggregate gate repeating its jobs' findings) last, and
// each finding only under the first job that reports it.
func (e *Engine) failedChecks(ctx context.Context, b *pg.Batch) []forge.FailedCheck {
	fr, ok := e.Forge.(forge.FailureReporter)
	if !ok {
		return nil
	}
	checks, err := fr.FailedChecks(ctx, e.Owner, e.Repo, b.BranchSha.String)
	if err != nil {
		slog.Warn("list failed checks for eject comment", "batch", b.ID, "sha", b.BranchSha.String, "error", err)
		return nil
	}
	required, err := monitor.ResolveRequiredChecks(ctx, e.Forge, e.Owner, e.Repo, b.TargetBranch, e.FallbackChecks)
	if err != nil {
		slog.Warn("resolve required checks for eject comment", "batch", b.ID, "error", err)
	}
	slices.SortStableFunc(checks, func(a, b forge.FailedCheck) int {
		return cmp.Compare(boolInt(slices.Contains(required, a.Name)), boolInt(slices.Contains(required, b.Name)))
	})
	seen := map[string]bool{}
	for i := range checks {
		checks[i].Findings = slices.DeleteFunc(slices.Clone(checks[i].Findings), func(f string) bool {
			dup := seen[f]
			seen[f] = true
			return dup
		})
	}
	return checks
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

// checkOutput is a failed job's output title and the first line of its
// summary, kept to one short line.
func checkOutput(fc forge.FailedCheck) string {
	summary, _, _ := strings.Cut(strings.TrimSpace(fc.Summary), "\n")
	parts := slices.DeleteFunc([]string{strings.TrimSpace(fc.Title), summary}, func(s string) bool { return s == "" })
	out := strings.Join(parts, ": ")
	if r := []rune(out); len(r) > 200 {
		out = string(r[:200]) + "…"
	}
	return out
}

// timeoutCheck stands for the failed check of a build whose CI never finished.
const timeoutCheck = "timeout"

// HandleFail finds the PR that broke b: each one is tested alone on what failed
// (startBlame), else b is bisected. A failing singleton is ejected with the
// failed check attributed.
func (e *Engine) HandleFail(ctx context.Context, b *pg.Batch, failedCheck, targetURL string) error {
	if b.State != pg.BatchStateTesting {
		return nil
	}
	if awaitsPredecessor(b) {
		return nil
	}
	if len(b.CurrentIds) == 1 {
		entries, _ := e.Queue.GetEntriesByIDs(ctx, b.CurrentIds)
		if len(entries) == 1 {
			// Too late to eject a stack the forge is merging already.
			merging, err := e.stackMergePending(ctx, b, entries[0].PrNumber)
			if err != nil || merging {
				return err
			}
			e.eject(ctx, b, &entries[0], metrics.ReasonCheckFailed, pg.CheckStateFailure,
				"Check failed: "+failedCheck,
				e.checkFailedComment(ctx, b, entries[0].PrNumber, failedCheck, targetURL))
		}
		b.CurrentIds = nil
		return e.next(ctx, b)
	}

	if started, err := e.startBlame(ctx, b, failedCheck); err != nil || started {
		return err
	}
	slog.Info("batch failed", "batch", b.ID, "build", b.Builds, "failed_check", failedCheck)
	return e.bisect(ctx, b)
}

// bisect splits current, pushes the second half and rebuilds the first.
func (e *Engine) bisect(ctx context.Context, b *pg.Batch) error {
	if e.BisectMaxSteps > 0 && int(b.Builds) >= e.BisectMaxSteps {
		// Cap is on builds, not splits: drain pending too so next() finishes
		// instead of popping another slice and rebuilding past the cap.
		for _, s := range loadPending(b.Pending) {
			b.CurrentIds = append(b.CurrentIds, s...)
		}
		b.Pending = nil
		e.ejectCurrent(ctx, b, metrics.ReasonError, pg.CheckStateError,
			"Bisection limit reached",
			fmt.Sprintf("⚠️ Removed from merge queue: batch bisection reached the configured limit of %d builds.", e.BisectMaxSteps))
		return e.next(ctx, b)
	}

	mid := len(b.CurrentIds) / 2
	left := slices.Clone(b.CurrentIds[:mid])
	right := slices.Clone(b.CurrentIds[mid:])
	pending := append(loadPending(b.Pending), right)
	b.Pending = pending.bytes()
	b.CurrentIds = left
	// Right-half members leave the branch; clear their routing so late events
	// for this build's SHA cannot reach them.
	logutil.WarnIfErr(e.Queue.ClearMergeBranch(ctx, right), "clear merge branch failed", "batch", b.ID)
	slog.Info("batch bisecting", "batch", b.ID, "build", b.Builds, "left", len(left), "right", len(right))
	return e.rebuild(ctx, b)
}

// HandleTimeout treats a CI timeout as a batch failure. The batch is reloaded
// under the lock so a poller snapshot that raced a webhook-driven rebuild
// cannot bisect a stale view.
func (e *Engine) HandleTimeout(ctx context.Context, targetBranch string, batchID int64) error {
	defer e.lock(targetBranch)()
	b, err := e.Queue.GetBatch(ctx, batchID)
	if err != nil || b == nil || b.State != pg.BatchStateTesting || Blaming(b) || !TimedOut(b, e.CheckTimeout) {
		return err
	}
	return e.HandleFail(ctx, b, timeoutCheck, "")
}

// ErrStackMerging means a stack can't leave its batch yet: the forge still
// runs the merge gitea-mq asked for. Releasing the target now would let that
// merge land beneath the next batch, a combination CI never ran.
var ErrStackMerging = errors.New("batch: the forge is still merging the stack")

// OnMemberRemoved drops an entry from the live batch (push/close/retarget/
// cancel). The caller is responsible for cancelling automerge / commenting on
// the PR; this function only adjusts batch bookkeeping and rebuilds when the
// removed entry was on the branch under test.
func (e *Engine) OnMemberRemoved(ctx context.Context, targetBranch string, batchID, entryID int64) error {
	defer e.lock(targetBranch)()
	b, err := e.Queue.GetBatch(ctx, batchID)
	if err != nil || b == nil {
		return err
	}
	if b.State != pg.BatchStateForming && b.State != pg.BatchStateTesting {
		return nil
	}
	id := entryID
	wasCurrent := slices.Contains(b.CurrentIds, id)
	// The merge is of the first member: those landed before it have left.
	if wasCurrent && b.StackMerge.Valid {
		entries, err := e.Queue.GetEntriesByIDs(ctx, b.CurrentIds)
		if err != nil {
			return err
		}
		if len(entries) > 0 {
			merging, err := e.stackMergePending(ctx, b, entries[0].PrNumber)
			if err != nil {
				return err
			}
			if merging {
				return ErrStackMerging
			}
		}
	}
	b.CurrentIds = slices.DeleteFunc(b.CurrentIds, func(v int64) bool { return v == id })
	b.Pending = loadPending(b.Pending).drop(id).bytes()
	b.EjectedIds = append(b.EjectedIds, id)
	if !wasCurrent {
		return e.Queue.SaveBatch(ctx, b, b.EjectedIds...)
	}
	if len(b.CurrentIds) == 0 {
		return e.next(ctx, b)
	}
	return e.rebuild(ctx, b)
}

// TimedOut reports whether the batch has been testing longer than timeout.
func TimedOut(b *pg.Batch, timeout time.Duration) bool {
	return timeout > 0 && b.TestingStartedAt.Valid &&
		time.Since(b.TestingStartedAt.Time) > timeout
}

// LiveBranchNames returns the branches of every live batch for the repo so
// the orphan-branch reaper can spare them.
func (e *Engine) LiveBranchNames(ctx context.Context) ([]string, error) {
	bs, err := e.Queue.ListLiveBatches(ctx, e.RepoID)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(bs))
	for _, b := range bs {
		if b.BranchName.Valid {
			out = append(out, b.BranchName.String)
		}
		for _, run := range loadBlame(&b).Runs {
			out = append(out, run.Branch)
		}
	}
	return out, nil
}

// ReconcileLive resumes batches found at startup: forming → rebuild;
// testing → re-sync each current entry's merge_branch_* from the batch row
// so a crash between Build's SaveBatch and SetMergeBranch cannot strand the
// batch with no entry routing the current SHA.
func (e *Engine) ReconcileLive(ctx context.Context) error {
	bs, err := e.Queue.ListLiveBatches(ctx, e.RepoID)
	if err != nil {
		return err
	}
	branches := map[string]bool{}
	for i := range bs {
		unlock := e.lock(bs[i].TargetBranch)
		branches[bs[i].TargetBranch] = true
		// Building a batch rebuilds the ones on top of it, so reread each row.
		b, err := e.Queue.GetBatch(ctx, bs[i].ID)
		if err != nil {
			unlock()
			return err
		}
		if !isLive(b) {
			unlock()
			continue
		}
		if b.State == pg.BatchStateForming {
			slog.Info("batch reconcile: rebuilding forming batch", "batch", b.ID)
			if err := e.Build(ctx, b); err != nil {
				slog.Warn("batch reconcile build failed", "batch", b.ID, "err", err)
			}
		}
		unlock()
	}
	for branch := range branches {
		unlock := e.lock(branch)
		err := e.promoteFollowers(ctx, branch)
		unlock()
		if err != nil {
			slog.Warn("batch reconcile: promote failed", "branch", branch, "err", err)
		}
	}
	return nil
}

// headIfUpToDate returns the lone head as tip when it already contains base;
// empty tip means a batch branch must be built.
func (e *Engine) headIfUpToDate(ctx context.Context, base string, heads []string) (string, []forge.MergeStep) {
	if !e.SkipIfUpToDate || len(heads) != 1 {
		return "", nil
	}
	up, err := e.Forge.IsUpToDate(ctx, e.Owner, e.Repo, base, heads[0])
	if err != nil {
		slog.Warn("up-to-date check failed, building batch branch", "sha", heads[0], "error", err)
		return "", nil
	}
	if !up {
		return "", nil
	}
	return heads[0], []forge.MergeStep{{}}
}

// buildLinear builds the batch branch as one commit per entry, in queue order.
func (e *Engine) buildLinear(ctx context.Context, base string, entries []pg.QueueEntry, branch string) (string, []forge.MergeStep, error) {
	lb, ok := e.Forge.(forge.LinearBuilder)
	if !ok {
		return "", nil, fmt.Errorf("%w (%s)", ErrNoLinearBuilder, e.Forge.Kind())
	}
	picks := make([]forge.Pick, len(entries))
	for i := range entries {
		picks[i] = forge.Pick{Head: entries[i].PrHeadSha, Number: entries[i].PrNumber, Title: entries[i].PrTitle}
	}
	return lb.BuildLinear(ctx, e.Owner, e.Repo, base, picks, branch)
}

// handlePushDenied bisects a batch whose branch push the forge refused, as a
// red build is bisected, until the PR it refuses is alone and ejected. A
// refusal that is not about one PR thus ejects them one by one, loudly,
// instead of stalling the queue on retries.
func (e *Engine) handlePushDenied(ctx context.Context, b *pg.Batch, entries []pg.QueueEntry, denied *forge.PushDeniedError) error {
	if len(entries) == 1 {
		e.eject(ctx, b, &entries[0], metrics.ReasonPushRejected, pg.CheckStateError, "Forge refused the batch push",
			fmt.Sprintf("❌ Removed from merge queue: the forge refused the push of `%s` with this PR on it:\n\n```\n%s\n```\n\n"+
				"If it names a missing permission (for example `workflows` for a GitHub App), grant it to gitea-mq, then re-schedule.",
				denied.Branch, denied.Message))
		b.CurrentIds = nil
		return e.next(ctx, b)
	}
	mid := len(entries) / 2
	left, right := ids(entries[:mid]), ids(entries[mid:])
	b.Pending = append(loadPending(b.Pending), right).bytes()
	b.CurrentIds = left
	logutil.WarnIfErr(e.Queue.ClearMergeBranch(ctx, right), "clear merge branch failed", "batch", b.ID)
	slog.Warn("batch push refused; bisecting", "batch", b.ID, "prs", prNumbers(entries),
		"left", len(left), "right", len(right), "reason", denied.Message)
	return e.rebuild(ctx, b)
}

// stack builds the batch branch, preferring a forge-native MergeStacker when
// available so Gitea uses one clone for the whole stack.
func (e *Engine) stack(ctx context.Context, base string, heads []string, branch string) (string, []forge.MergeStep, error) {
	if s, ok := e.Forge.(forge.MergeStacker); ok {
		return s.StackMerges(ctx, e.Owner, e.Repo, base, heads, branch)
	}
	steps := make([]forge.MergeStep, len(heads))
	var tip string
	for i, head := range heads {
		var (
			sha      string
			conflict bool
			err      error
		)
		if tip == "" {
			sha, conflict, err = e.Forge.CreateMergeBranch(ctx, e.Owner, e.Repo, base, head, branch)
		} else {
			sha, conflict, err = e.Forge.MergeInto(ctx, e.Owner, e.Repo, branch, head)
		}
		var refused *forge.MergeRefusedError
		if err != nil && !errors.As(err, &refused) {
			// Not attributable to this PR (GitHub answers 409 for clean merges
			// too): fail the whole build so it is retried, ejecting nobody.
			return "", nil, err
		}
		steps[i] = forge.MergeStep{Conflict: conflict, Err: err}
		if !conflict && err == nil {
			tip = sha
		}
	}
	return tip, steps, nil
}

// rebuild persists the batch as forming (so a crash before Build's own save
// is picked up by ReconcileLive, and a concurrent HandleCheck drops on the
// state guard) and then runs Build.
func (e *Engine) rebuild(ctx context.Context, b *pg.Batch) error {
	e.dropBlame(ctx, b)
	b.State = pg.BatchStateForming
	b.StackMerge = pgtype.Text{}
	if err := e.Queue.SaveBatch(ctx, b, b.EjectedIds...); err != nil {
		return err
	}
	return e.Build(ctx, b)
}

// popNext pops the pending stack into current or marks the batch done.
// Returns true when a build is needed.
func popNext(b *pg.Batch) bool {
	b.StackMerge = pgtype.Text{}
	pending := loadPending(b.Pending)
	if n := len(pending); n > 0 {
		b.CurrentIds = pending[n-1]
		b.Pending = pending[:n-1].bytes()
		b.State = pg.BatchStateForming
		return true
	}
	// Root failed but every member eventually landed and nobody was ejected →
	// flaky CI or a cross-PR interaction across halves.
	b.Flaky = len(b.EjectedIds) == 0 && b.Builds > 1 &&
		len(b.LandedIds) == len(b.MemberIds)
	b.State = pg.BatchStateDone
	b.CurrentIds = nil
	return false
}

// finish builds the popped slice or cleans up the finished batch; forming
// rows are retried by FormAndBuild.
func (e *Engine) finish(ctx context.Context, b *pg.Batch, build bool) error {
	if build {
		return e.Build(ctx, b)
	}
	logutil.WarnIfErr(e.Forge.DeleteBranch(ctx, e.Owner, e.Repo, b.BranchName.String), "delete batch branch failed", "branch", b.BranchName.String)
	slog.Info("batch done", "batch", b.ID, "landed", len(b.LandedIds),
		"ejected", len(b.EjectedIds), "builds", b.Builds, "flaky", b.Flaky)
	// The batch is done and saved; FormAndBuild promotes first on every poll,
	// so a failure here only delays the batch on top.
	if err := e.promoteFollowers(ctx, b.TargetBranch); err != nil {
		slog.Warn("promote batches after batch done failed; the next poll retries", "batch", b.ID, "error", err)
	}
	if e.Advance != nil {
		e.Advance()
	}
	return nil
}

// next pops the pending stack and rebuilds, or finishes the batch.
func (e *Engine) next(ctx context.Context, b *pg.Batch) error {
	e.dropBlame(ctx, b)
	build := popNext(b)
	if err := e.Queue.SaveBatch(ctx, b, b.EjectedIds...); err != nil {
		return err
	}
	return e.finish(ctx, b, build)
}

// eject marks a single member for removal: status, cancel automerge, comment.
func (e *Engine) eject(ctx context.Context, b *pg.Batch, ent *pg.QueueEntry, reason metrics.Reason, state pg.CheckState, statusDesc, comment string) {
	logutil.WarnIfErr(e.Forge.SetMQStatus(ctx, e.Owner, e.Repo, ent.PrHeadSha, forge.MQStatus{
		State: state, Description: statusDesc, TargetURL: e.prURL(ent.PrNumber),
	}), "set mq status failed", "pr", ent.PrNumber)
	merge.SkipPendingMirroredChecks(ctx, e.Forge, e.Owner, e.Repo, ent.PrHeadSha)
	logutil.WarnIfErr(forge.CancelMergeIntent(ctx, e.Forge, e.Owner, e.Repo, ent.PrNumber, e.MergeLabel), "cancel merge intent failed", "pr", ent.PrNumber)
	logutil.WarnIfErr(e.Forge.Comment(ctx, e.Owner, e.Repo, ent.PrNumber, comment), "post comment failed", "pr", ent.PrNumber)
	// The next SaveBatch deletes EjectedIds from the queue.
	b.EjectedIds = append(b.EjectedIds, ent.ID)
	metrics.Dequeued(e.Forge.Kind(), e.Owner, e.Repo, ent, reason)
	slog.Warn("batch member ejected", "batch", b.ID, "pr", ent.PrNumber, "reason", reason, "status", statusDesc)
}

func (e *Engine) ejectCurrent(ctx context.Context, b *pg.Batch, reason metrics.Reason, state pg.CheckState, statusDesc, comment string) {
	entries, _ := e.Queue.GetEntriesByIDs(ctx, b.CurrentIds)
	for i := range entries {
		e.eject(ctx, b, &entries[i], reason, state, statusDesc, comment)
	}
	b.CurrentIds = nil
}

// ensureMergedOrClose waits briefly for the forge to notice the PR's head is
// reachable from the target branch. If it does not, the PR is closed with a
// comment carrying the landing SHA. The forge's merge endpoint is never
// called: that could mint a second merge commit on top of the tested SHA.
func (e *Engine) ensureMergedOrClose(ctx context.Context, ent *pg.QueueEntry, sha string, batchID int64) {
	// A linear batch replays each PR, so its head never reaches the target
	// and the forge never marks it merged.
	if !e.Linear && e.waitMerged(ctx, ent.PrNumber, cmp.Or(e.MergedPollInterval, 200*time.Millisecond), cmp.Or(e.MergedPollAttempts, 50)) {
		return
	}
	if ctx.Err() != nil {
		return
	}
	logutil.WarnIfErr(e.Forge.Comment(ctx, e.Owner, e.Repo, ent.PrNumber,
		fmt.Sprintf("✅ Merged as `%s` via batch #%d.", sha, batchID)), "post comment failed", "pr", ent.PrNumber)
	logutil.WarnIfErr(e.Forge.ClosePR(ctx, e.Owner, e.Repo, ent.PrNumber), "close pr failed", "pr", ent.PrNumber)
}

// waitMerged polls until the PR is merged or closed, and reports whether it was.
func (e *Engine) waitMerged(ctx context.Context, number int64, interval time.Duration, attempts int) bool {
	for range attempts {
		pr, err := e.Forge.GetPR(ctx, e.Owner, e.Repo, number)
		if err == nil && pr != nil && (pr.Merged || pr.State == "closed") {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(interval):
		}
	}
	return false
}

func (e *Engine) prURL(n int64) string {
	return forge.DashboardPRURL(e.ExternalURL, e.Forge.Kind(), e.Owner, e.Repo, n)
}

// MemberBucket is a member's position within a live batch for UI display.
type MemberBucket string

const (
	BucketCurrent MemberBucket = "current"
	BucketPending MemberBucket = "pending"
	BucketLanded  MemberBucket = "landed"
	BucketEjected MemberBucket = "ejected"
)

// Bucket reports which slice of b the entry id is in.
func Bucket(b *pg.Batch, id int64) MemberBucket {
	switch {
	case slices.Contains(b.CurrentIds, id):
		return BucketCurrent
	case slices.Contains(b.LandedIds, id):
		return BucketLanded
	case slices.Contains(b.EjectedIds, id):
		return BucketEjected
	default:
		for _, s := range loadPending(b.Pending) {
			if slices.Contains(s, id) {
				return BucketPending
			}
		}
	}
	return ""
}

func ids(entries []pg.QueueEntry) []int64 {
	out := make([]int64, len(entries))
	for i, e := range entries {
		out[i] = e.ID
	}
	return out
}

// holdBlocked drops members with an open dependency but keeps their merge
// intent; the poller re-enqueues them once it closes. All lookups happen before
// any change, so a forge error leaves the batch untouched.
func (e *Engine) holdBlocked(ctx context.Context, b *pg.Batch, entries []pg.QueueEntry) (bool, error) {
	blocked := make(map[int64][]forge.Dependency)
	for i := range entries {
		deps, err := forge.OpenDependencies(ctx, e.Forge, e.Owner, e.Repo, entries[i].PrNumber)
		if err != nil {
			return false, fmt.Errorf("check dependencies of PR #%d: %w", entries[i].PrNumber, err)
		}
		if len(deps) > 0 {
			blocked[entries[i].ID] = deps
		}
	}
	if len(blocked) == 0 {
		return false, nil
	}

	for i := range entries {
		ent := &entries[i]
		deps, ok := blocked[ent.ID]
		if !ok {
			continue
		}
		logutil.WarnIfErr(e.Forge.SetMQStatus(ctx, e.Owner, e.Repo, ent.PrHeadSha, forge.MQStatus{
			State: pg.CheckStatePending, Description: forge.BlockedStatus(deps, e.Owner, e.Repo), TargetURL: e.prURL(ent.PrNumber),
		}), "set mq status failed", "pr", ent.PrNumber)
		merge.SkipPendingMirroredChecks(ctx, e.Forge, e.Owner, e.Repo, ent.PrHeadSha)
		logutil.WarnIfErr(e.Forge.Comment(ctx, e.Owner, e.Repo, ent.PrNumber, forge.BlockedComment(deps, e.Owner, e.Repo)),
			"post comment failed", "pr", ent.PrNumber)
		// The next SaveBatch deletes EjectedIds from the queue.
		b.EjectedIds = append(b.EjectedIds, ent.ID)
	}
	b.CurrentIds = slices.DeleteFunc(b.CurrentIds, func(id int64) bool {
		_, ok := blocked[id]
		return ok
	})
	slog.Info("batch members held back by open dependencies", "batch", b.ID, "held", len(blocked), "current", len(b.CurrentIds))
	return true, nil
}

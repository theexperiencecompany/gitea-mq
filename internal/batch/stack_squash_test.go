package batch_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/metrics"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// stackSquashSetup queues the top #30 of the stack #28 <- #29 <- #30 in
// squash-each mode. Like GitHub, the fake merges a member only once its base
// is main.
func stackSquashSetup(t *testing.T) (*batch.Engine, *squashFake, *[][]forge.Pick, context.Context) {
	t.Helper()
	e, f, builds, ctx := squashSetup(t, 30)
	stackFor(f.fakeForge, 30)
	e.StackMergedPollInterval, e.StackMergedPollAttempts = 1, 1
	base := map[int64]string{28: "main", 29: "b28", 30: "b29"}
	f.GetPRFn = func(_ context.Context, _, _ string, n int64) (*forge.PR, error) {
		return &forge.PR{
			Number: n, Title: fmt.Sprintf("feat: pr %d", n), State: "open", Merged: f.fakeForge.merged[n],
			HeadSHA: fmt.Sprintf("sha%d", n), BaseBranch: base[n],
		}, nil
	}
	f.SetPRBaseFn = func(_ context.Context, _, _ string, n int64, b string) error {
		base[n] = b
		return nil
	}
	squash := f.SquashMergeFn
	f.SquashMergeFn = func(ctx context.Context, o, r string, n int64, head string) (string, error) {
		if base[n] != "main" {
			return "", &forge.MergeRefusedError{Number: n, Status: 405, Message: "base is " + base[n]}
		}
		return squash(ctx, o, r, n, head)
	}
	return e, f, builds, ctx
}

func callAt(f *squashFake, method string, n int64) int {
	return callIndex(f.fakeForge, func(c forge.MockCall) bool { return c.Method == method && c.Args[2] == n })
}

// Production, GAIA batch 40: a stack landed by fast-forward, so master got the
// members' raw commits and a merge commit, and every member above the bottom
// showed closed, not merged.
func TestSquashEach_StackLandsBottomUpAsSquashMerges(t *testing.T) {
	e, f, builds, ctx := stackSquashSetup(t)

	b, err := e.FormAndBuild(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	if len(*builds) != 1 {
		t.Fatalf("stack not built by the linear replay: %d builds", len(*builds))
	}
	picks := (*builds)[0]
	if !slices.Equal(pickNumbers(picks), []int64{28, 29, 30}) || picks[0].Since != "" || picks[1].Since != "sha28" ||
		picks[2].Since != "sha29" || picks[1].Title != "feat: pr 29" {
		t.Fatalf("stack picks = %+v, want one per member, each from the member below", picks)
	}
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}

	if !slices.Equal(f.merged, []int64{28, 29, 30}) {
		t.Fatalf("squash merges = %v, want bottom-up", f.merged)
	}
	for _, n := range []int64{29, 30} {
		if rt, prev := callAt(f, "SetPRBase", n), callAt(f, "SquashMerge", n-1); rt < prev || rt > callAt(f, "SquashMerge", n) {
			t.Fatalf("#%d retargeted at call %d, the merge below at %d", n, rt, prev)
		}
	}
	if n := len(f.CallsTo("MergePR")) + len(f.CallsTo("FastForward")); n != 0 {
		t.Fatalf("stack merge or fast-forward used %d times in squash-each mode", n)
	}
	if n := len(f.CallsTo("Comment")); n != 0 {
		t.Fatalf("Comment called %d times: the tree check failed or something was ejected", n)
	}
	if b.State != pg.BatchStateDone || len(b.LandedIds) != 1 {
		t.Fatalf("batch = %+v", b)
	}
}

func TestSquashEach_StackStopsAtARefusedMember(t *testing.T) {
	e, f, _, ctx := stackSquashSetup(t)
	f.refuse[29] = &forge.MergeRefusedError{Number: 29, Status: 405, Message: "A conversation must be resolved before this pull request can be merged."}
	before := dequeued(t, metrics.ReasonMergeRefused)

	b, _ := e.FormAndBuild(ctx, "main")
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}

	if !slices.Equal(f.merged, []int64{28}) {
		t.Fatalf("squash merges = %v, want only the member below the refusal", f.merged)
	}
	if callAt(f, "SetPRBase", 30) >= 0 || callAt(f, "SquashMerge", 30) >= 0 {
		t.Fatal("the member above the refusal was touched")
	}
	cs := commentsTo(f.fakeForge, 30)
	if len(cs) != 1 || !strings.Contains(cs[0], "A conversation must be resolved") || !strings.Contains(cs[0], "#29") || !strings.Contains(cs[0], "#28") {
		t.Fatalf("comments on #30 = %q", cs)
	}
	if b.State != pg.BatchStateDone {
		t.Fatalf("batch = %+v", b)
	}
	if got := dequeued(t, metrics.ReasonMergeRefused) - before; got != 1 {
		t.Fatalf("merge_refused = %v, want 1", got)
	}
}

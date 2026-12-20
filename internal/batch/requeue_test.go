package batch_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// A push lands between the check and the merge: GitHub refuses the pinned
// head, the old head is never landed, and with requeue on the PR keeps its
// merge intent and leaves the batch like any pushed PR.
func TestSquashEach_PushDuringLandingRequeues(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10, 20, 30)
	e.RequeueOnPush = true
	f.refuse[20] = &forge.MergeRefusedError{Number: 20, Status: 409, Message: "Head branch was modified. Review and try the merge again."}
	getPR := f.GetPRFn
	f.GetPRFn = func(ctx context.Context, o, r string, n int64) (*forge.PR, error) {
		pr, err := getPR(ctx, o, r, n)
		if err == nil && n == 20 {
			pr.HeadSHA = "sha20b"
		}
		return pr, err
	}

	b, _ := e.FormAndBuild(ctx, "main")
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}

	if !slices.Equal(f.merged, []int64{10}) {
		t.Fatalf("merges = %v", f.merged)
	}
	for _, c := range f.CallsTo("SquashMerge") {
		if n := c.Args[2].(int64); c.Args[3] != fmt.Sprintf("sha%d", n) {
			t.Fatalf("SquashMerge(#%d, %v): not the tested head", n, c.Args[3])
		}
	}
	for _, m := range []string{"RemoveLabel", "CancelAutoMerge"} {
		for _, c := range f.CallsTo(m) {
			if c.Args[2].(int64) == 20 {
				t.Fatalf("%s called for the pushed PR", m)
			}
		}
	}
	cs := commentsTo(f.fakeForge, 20)
	if len(cs) != 1 || !strings.Contains(cs[0], "New commits pushed: this PR left batch #1") {
		t.Fatalf("comments on #20 = %q", cs)
	}
	if b.State != pg.BatchStateTesting || b.BranchSha.String != "l(s(main0,#10),sha30)" {
		t.Fatalf("#30 not retested on the new target: %+v", b)
	}
}

// Off, a refused merge withdraws the merge intent as before.
func TestSquashEach_PushDuringLandingWithoutRequeueEjects(t *testing.T) {
	e, f, _, ctx := squashSetup(t, 10)
	f.refuse[10] = &forge.MergeRefusedError{Number: 10, Status: 409, Message: "Head branch was modified. Review and try the merge again."}
	b, _ := e.FormAndBuild(ctx, "main")
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if len(f.CallsTo("CancelAutoMerge")) == 0 {
		t.Fatal("merge intent kept with requeue off")
	}
}

// The stack merge lands every member's current head, so a member pushed
// without a restack would land untested commits.
func TestHandlePass_StackMemberNotInTheBuildIsNotMerged(t *testing.T) {
	e, f, _, ctx := setup(t, 10)
	stackFor(f, 10)
	e.StackMergedPollInterval, e.StackMergedPollAttempts = 1, 1
	isUp := f.IsUpToDateFn
	f.IsUpToDateFn = func(ctx context.Context, o, r, base, head string) (bool, error) {
		if base == "sha9" {
			return false, nil
		}
		return isUp(ctx, o, r, base, head)
	}
	b, _ := e.FormAndBuild(ctx, "main")
	if err := e.HandlePass(ctx, b); err != nil {
		t.Fatal(err)
	}
	if n := len(f.CallsTo("MergePR")); n != 0 {
		t.Fatalf("MergePR called %d times with an untested member", n)
	}
	if cs := commentsTo(f, 10); len(cs) != 1 || !strings.Contains(cs[0], "#9") || !strings.Contains(cs[0], "Restack") {
		t.Fatalf("comments = %q", cs)
	}
}

package poller_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/poller"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// Production, GAIA #2451: the agent pushed, saw the label still on and did
// nothing, then the queue removed the label and the PR fell out silently.
func TestPushToABatchedPR(t *testing.T) {
	for _, requeue := range []bool{true, false} {
		t.Run(fmt.Sprintf("requeue=%v", requeue), func(t *testing.T) {
			deps, mock, svc, ctx, repoID := setupLabelTest(t)
			deps.RequeueOnPush = requeue
			deps.Batch = &batch.Engine{Forge: mock, Queue: svc, Owner: "org", Repo: "app", RepoID: repoID}
			heads := map[int64]string{7: "h7", 8: "h8"}
			green := map[string]bool{"h7": true, "h8": true}
			mock.ListOpenPRsFn = func(context.Context, string, string) ([]forge.PR, error) {
				return []forge.PR{
					{Number: 7, State: "open", HeadSHA: heads[7], BaseBranch: "main", Labels: []string{"merge-queue"}},
					{Number: 8, State: "open", HeadSHA: heads[8], BaseBranch: "main", Labels: []string{"merge-queue"}},
				}, nil
			}
			mock.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) {
				return []string{"ci"}, nil
			}
			mock.GetCheckStatesFn = func(_ context.Context, _, _, sha string) (map[string]forge.Check, error) {
				if green[sha] {
					return map[string]forge.Check{"ci": {State: pg.CheckStateSuccess}}, nil
				}
				return map[string]forge.Check{"ci": {State: pg.CheckStatePending}}, nil
			}
			mock.CreateMergeBranchFn = func(_ context.Context, _, _, base, head, _ string) (string, bool, error) {
				return fmt.Sprintf("m(%s,%s)", base, head), false, nil
			}
			mock.MergeIntoFn = func(_ context.Context, _, _, branch, head string) (string, bool, error) {
				return fmt.Sprintf("m(%s,%s)", branch, head), false, nil
			}
			poll := func() {
				t.Helper()
				if res, err := poller.PollOnce(ctx, deps); err != nil || len(res.Errors) > 0 {
					t.Fatalf("PollOnce: %v %v", err, res.Errors)
				}
			}
			poll()
			if b, _ := svc.GetLiveBatch(ctx, repoID, "main"); b == nil || len(b.CurrentIds) != 2 {
				t.Fatalf("batch = %+v", b)
			}

			heads[7] = "h7b" // new commits, checks still running
			poll()

			b, _ := svc.GetLiveBatch(ctx, repoID, "main")
			ent8, _ := svc.GetEntry(ctx, repoID, 8)
			if b == nil || len(b.CurrentIds) != 1 || b.CurrentIds[0] != ent8.ID || b.BranchSha.String != "m(main,h8)" {
				t.Fatalf("batch not rebuilt without #7: %+v", b)
			}
			removals := len(mock.CallsTo("RemoveLabel")) + len(mock.CallsTo("CancelAutoMerge"))
			var comment string
			for _, c := range mock.CallsTo("Comment") {
				if c.Args[2].(int64) == 7 {
					comment = c.Args[3].(string)
				}
			}
			if !requeue {
				if removals == 0 || !strings.Contains(comment, "Please re-schedule") {
					t.Fatalf("setting off: removals=%d comment=%q, want today's behaviour", removals, comment)
				}
				return
			}
			if removals != 0 {
				t.Fatalf("merge intent withdrawn %d times on a push", removals)
			}
			if want := "New commits pushed: this PR left batch #1 and re-enters the queue once the new commit's checks pass."; comment != want {
				t.Fatalf("comment = %q", comment)
			}
			if ent, _ := svc.GetEntry(ctx, repoID, 7); ent != nil {
				t.Fatalf("#7 re-enqueued before its new checks passed: %+v", ent)
			}

			green["h7b"] = true
			poll()
			ent, _ := svc.GetEntry(ctx, repoID, 7)
			if ent == nil || ent.PrHeadSha != "h7b" {
				t.Fatalf("#7 not back in the queue at its new head: %+v", ent)
			}
		})
	}
}

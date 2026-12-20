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

// The queue head is in a batch, so the poll that only started heads never
// formed a second one; with parallel batches it builds the next on top.
func TestPollFormsTheNextBatchWhileOneTests(t *testing.T) {
	for _, tc := range []struct {
		parallel, want int
	}{{1, 1}, {2, 2}} {
		t.Run(fmt.Sprintf("parallel=%d", tc.parallel), func(t *testing.T) {
			deps, mock, svc, ctx, repoID := setupLabelTest(t)
			deps.Batch = &batch.Engine{
				Forge: mock, Queue: svc, Owner: "org", Repo: "app", RepoID: repoID,
				BatchMax: 2, Parallel: tc.parallel,
			}
			mock.ListOpenPRsFn = func(context.Context, string, string) ([]forge.PR, error) {
				return []forge.PR{
					{Number: 7, State: "open", HeadSHA: "h7", BaseBranch: "main", Labels: []string{"merge-queue"}},
					{Number: 8, State: "open", HeadSHA: "h8", BaseBranch: "main", Labels: []string{"merge-queue"}},
					{Number: 9, State: "open", HeadSHA: "h9", BaseBranch: "main", Labels: []string{"merge-queue"}},
				}, nil
			}
			mock.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) {
				return []string{"ci"}, nil
			}
			// PR heads are green, so they enqueue; batch builds are still running.
			mock.GetCheckStatesFn = func(_ context.Context, _, _, sha string) (map[string]forge.Check, error) {
				if strings.HasPrefix(sha, "h") {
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
			for range 2 {
				if res, err := poller.PollOnce(ctx, deps); err != nil || len(res.Errors) > 0 {
					t.Fatalf("PollOnce: %v %v", err, res.Errors)
				}
			}
			lives, err := svc.ListLiveBatchesForBranch(ctx, repoID, "main")
			if err != nil || len(lives) != tc.want {
				t.Fatalf("live batches = %d (%v), want %d", len(lives), err, tc.want)
			}
			if tc.want == 2 && lives[1].BranchSha.String != "m(gitea-mq/batch/1,h9)" {
				t.Fatalf("second batch built on %q, want the first batch's branch", lives[1].BranchSha.String)
			}
		})
	}
}

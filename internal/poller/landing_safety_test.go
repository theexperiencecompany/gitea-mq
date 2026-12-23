package poller_test

import (
	"context"
	"testing"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/poller"
	"github.com/Mic92/gitea-mq/internal/store/pg"
)

// The batch [#7 #8] goes green just as the poller takes the pushed #7 out.
func TestPushToABatchedPR_GreenMeanwhileLandsNothingUntested(t *testing.T) {
	deps, mock, svc, ctx, repoID := setupLabelTest(t)
	deps.RequeueOnPush = true
	deps.Batch = &batch.Engine{Forge: mock, Queue: svc, Owner: "org", Repo: "app", RepoID: repoID, SquashEach: true}
	heads := map[int64]string{7: "h7", 8: "h8"}
	mock.ListOpenPRsFn = func(context.Context, string, string) ([]forge.PR, error) {
		return []forge.PR{
			{Number: 7, State: "open", HeadSHA: heads[7], BaseBranch: "main", Labels: []string{"merge-queue"}},
			{Number: 8, State: "open", HeadSHA: heads[8], BaseBranch: "main", Labels: []string{"merge-queue"}},
		}, nil
	}
	mock.GetPRFn = func(_ context.Context, _, _ string, n int64) (*forge.PR, error) {
		return &forge.PR{Number: n, State: "open", HeadSHA: heads[n], BaseBranch: "main"}, nil
	}
	mock.GetRequiredChecksFn = func(context.Context, string, string, string) ([]string, error) { return []string{"ci"}, nil }
	mock.GetCheckStatesFn = func(_ context.Context, _, _, sha string) (map[string]forge.Check, error) {
		if sha == "h7" || sha == "h8" {
			return map[string]forge.Check{"ci": {State: pg.CheckStateSuccess}}, nil
		}
		return map[string]forge.Check{"ci": {State: pg.CheckStatePending}}, nil
	}
	mock.BuildLinearFn = func(_ context.Context, _, _, _ string, picks []forge.Pick, _ string) (string, []forge.MergeStep, error) {
		sha := "build"
		for _, p := range picks {
			sha += "+" + p.Head
		}
		return sha, make([]forge.MergeStep, len(picks)), nil
	}
	// The queue's label check asks whether a head is in main; none is.
	mock.IsUpToDateFn = func(_ context.Context, _, _, base, _ string) (bool, error) { return base == "main", nil }
	if _, err := poller.PollOnce(ctx, deps); err != nil {
		t.Fatal(err)
	}
	ent8, err := svc.GetEntry(ctx, repoID, 8)
	if err != nil || ent8 == nil || ent8.MergeBranchSha.String != "build+h7+h8" {
		t.Fatalf("#8 = %+v, %v; want it tested with #7", ent8, err)
	}

	heads[7] = "h7b"
	reported := false
	mock.CommentFn = func(context.Context, string, string, int64, string) error {
		if !reported {
			reported = true
			return deps.Batch.HandleCheck(ctx, ent8, "ci", forge.Check{State: pg.CheckStateSuccess})
		}
		return nil
	}
	if _, err := poller.PollOnce(ctx, deps); err != nil {
		t.Fatal(err)
	}

	if !reported {
		t.Fatal("the check never arrived while #7 was leaving")
	}
	if merges := mock.CallsTo("SquashMerge"); len(merges) != 0 {
		t.Fatalf("landed %v alone; CI only ever ran #7 and #8 together", merges[0].Args[2])
	}
}

package queue_test

import (
	"testing"

	"github.com/Mic92/gitea-mq/internal/testutil"
)

// One live batch on the target and one on top of each batch: parallel=1
// keeps the old one-live-batch-per-branch guarantee in the database.
func TestFormBatchOn_OneHeadAndOneFollowerPerBatch(t *testing.T) {
	svc, ctx, repoID := testutil.TestQueueService(t)
	for _, n := range []int64{1, 2, 3, 4} {
		if _, err := svc.Enqueue(ctx, repoID, n, "sha", "main", false, "", ""); err != nil {
			t.Fatal(err)
		}
	}
	head, err := svc.FormBatch(ctx, repoID, "main", 1)
	if err != nil || head == nil || head.BaseBatchID.Valid {
		t.Fatalf("head = %+v, %v", head, err)
	}
	if _, err := svc.FormBatch(ctx, repoID, "main", 1); err == nil {
		t.Fatal("a second live batch on the target was allowed")
	}
	follower, err := svc.FormBatchOn(ctx, repoID, "main", 1, head.ID)
	if err != nil || follower == nil || follower.BaseBatchID.Int64 != head.ID {
		t.Fatalf("follower = %+v, %v", follower, err)
	}
	if _, err := svc.FormBatchOn(ctx, repoID, "main", 1, head.ID); err == nil {
		t.Fatal("a second batch on top of the same batch was allowed")
	}
	lives, err := svc.ListLiveBatchesForBranch(ctx, repoID, "main")
	if err != nil || len(lives) != 2 || lives[0].ID != head.ID || lives[1].ID != follower.ID {
		t.Fatalf("live batches = %+v, %v", lives, err)
	}
}

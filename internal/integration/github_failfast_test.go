package integration_test

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/Mic92/gitea-mq/internal/batch"
	githubpkg "github.com/Mic92/gitea-mq/internal/github"
	"github.com/Mic92/gitea-mq/internal/github/ghfake"
	"github.com/Mic92/gitea-mq/internal/monitor"
	"github.com/Mic92/gitea-mq/internal/poller"
	"github.com/Mic92/gitea-mq/internal/queue"
	"github.com/Mic92/gitea-mq/internal/store/pg"
	"github.com/Mic92/gitea-mq/internal/testutil"
	"github.com/Mic92/gitea-mq/internal/webhook"
)

// GAIA batch 32 end to end: a failed GitHub Actions job on the batch SHA
// bisects the batch at once, whether it arrives by webhook or by the poll
// that covers a missed webhook, and the build's other runs are cancelled.
func TestGithub_FailFastOnFirstFailedActionsJob(t *testing.T) {
	for _, path := range []string{"webhook", "poll"} {
		t.Run(path, func(t *testing.T) {
			srv := ghfake.New()
			t.Cleanup(srv.Close)
			srv.AddRepo("org", "app")
			srv.AddInstallation(100, "org/app")
			repo := srv.Repo("org", "app")
			repo.RequiredChecks["main"] = []string{"quality-gate"}
			for _, n := range []int64{1, 2} {
				sha := fmt.Sprintf("sha%d", n)
				srv.AddPR("org", "app", ghfake.PR{Number: n, BaseRef: "main", HeadSHA: sha, AutoMerge: true})
				repo.CheckRuns[sha] = []*ghfake.CheckRun{{Name: "quality-gate", Status: "completed", Conclusion: "success", App: "github-actions"}}
			}
			app, err := githubpkg.NewApp(1, testutil.GithubAppKey(), srv.URL+"/api/v3")
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			if err := app.Refresh(ctx); err != nil {
				t.Fatal(err)
			}
			f := githubpkg.NewForge(app, "")
			svc := queue.NewService(testutil.TestDB(t))
			dbRepo, _ := svc.GetOrCreateRepo(ctx, "github", "org", "app")
			eng := &batch.Engine{
				Forge: f, Queue: svc, Owner: "org", Repo: "app", RepoID: dbRepo.ID,
				MergedPollInterval: 1, MergedPollAttempts: 1, FailFast: true,
			}
			pollerDeps := &poller.Deps{
				Forge: f, Queue: svc, RepoID: dbRepo.ID, Owner: "org", Repo: "app",
				SuccessTimeout: 5 * time.Minute, CheckTimeout: time.Hour, Batch: eng,
			}
			monDeps := &monitor.Deps{
				Forge: f, Queue: svc, Owner: "org", Repo: "app", RepoID: dbRepo.ID,
				CheckTimeout: time.Hour, Batch: eng,
			}
			if _, err := poller.PollOnce(ctx, pollerDeps); err != nil {
				t.Fatal(err)
			}
			live, _ := svc.GetLiveBatch(ctx, dbRepo.ID, "main")
			if live == nil || live.State != pg.BatchStateTesting || len(live.CurrentIds) != 2 {
				t.Fatalf("live batch = %+v", live)
			}
			tested := live.BranchSha.String
			repo.Runs = []*ghfake.WorkflowRun{
				{ID: 7, HeadBranch: live.BranchName.String, HeadSHA: tested, Status: "in_progress"},
				{ID: 8, HeadBranch: live.BranchName.String, HeadSHA: tested, Status: "completed"},
			}

			switch path {
			case "webhook":
				const secret = "s"
				hooks := webhook.GithubHandler([]byte(secret),
					webhook.MapRepoLookup{"github:org/app": {Deps: monDeps}}, svc, nil)
				body := fmt.Sprintf(`{"action":"completed","check_run":{"name":"test-python (integration)","status":"completed",`+
					`"conclusion":"failure","head_sha":%q,"app":{"slug":"github-actions"}},"repository":{"name":"app","owner":{"login":"org"}}}`, tested)
				req := httptest.NewRequest(http.MethodPost, "/webhook/github", bytes.NewReader([]byte(body)))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-GitHub-Event", "check_run")
				req.Header.Set("X-Hub-Signature-256", "sha256="+webhook.ComputeSignature([]byte(body), secret))
				w := httptest.NewRecorder()
				hooks.ServeHTTP(w, req)
				if w.Code != http.StatusOK {
					t.Fatalf("webhook: %d %s", w.Code, w.Body.String())
				}
			case "poll":
				repo.CheckRuns[tested] = []*ghfake.CheckRun{
					{ID: 1, Name: "test-python (integration)", Status: "completed", Conclusion: "failure", App: "github-actions"},
					{ID: 2, Name: "selfhost-e2e", Status: "in_progress", App: "github-actions"},
				}
				if _, err := poller.PollOnce(ctx, pollerDeps); err != nil {
					t.Fatal(err)
				}
			}

			b, _ := svc.GetLiveBatch(ctx, dbRepo.ID, "main")
			if b == nil || b.Builds != 2 || len(b.CurrentIds) != 1 || b.BranchSha.String == tested {
				t.Fatalf("batch not bisected on the first failed job: %+v", b)
			}
			if !slices.Equal(repo.CancelledRuns, []int64{7}) {
				t.Fatalf("cancelled runs = %v, want the failed build's running one", repo.CancelledRuns)
			}
		})
	}
}

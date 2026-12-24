package standin

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/Mic92/gitea-mq/internal/batch"
	"github.com/Mic92/gitea-mq/internal/forge"
	"github.com/Mic92/gitea-mq/internal/merge"
	"github.com/Mic92/gitea-mq/internal/monitor"
	"github.com/Mic92/gitea-mq/internal/poller"
	"github.com/Mic92/gitea-mq/internal/queue"
	"github.com/Mic92/gitea-mq/internal/webhook"
)

const repoID = 1

var secret = []byte("secret")

// App is one running gitea-mq process, wired as internal/registry wires it,
// with the settings GAIA runs in production.
type App struct {
	engine  *batch.Engine
	poller  *poller.Deps
	handler http.Handler
	// Up is set once the start-up reconcile is done; until then no poll runs
	// and webhooks find no repository.
	Up bool
	// Troubles are errors a poll reported that no injected failure explains.
	Troubles []string
}

// NewApp wires the process. joinWindow is how long a PR may join a batch that
// already tests; the clock stands still, so it is either always or never.
func NewApp(db *DB, g *GitHub, joinWindow time.Duration) *App {
	return newApp(db, g, joinWindow, 2, "")
}

// NewBlamingApp wires it with GITEA_MQ_BLAME_WORKFLOW set and one batch at a
// time, as production runs.
func NewBlamingApp(db *DB, g *GitHub) *App {
	return newApp(db, blaming{g}, 0, 1, "ci.yml")
}

func newApp(db *DB, g forge.Forge, joinWindow time.Duration, parallel int, blameWorkflow string) *App {
	svc := queue.NewService(db)
	const checkTimeout = 75 * time.Minute
	e := &batch.Engine{
		Forge: g, Queue: svc, Owner: Owner, Repo: Repo, RepoID: repoID,
		BatchMax: 5, JoinWindow: joinWindow, SquashEach: true, Parallel: parallel, BlameWorkflow: blameWorkflow,
		FailFast: true, RequeueOnPush: true, CheckTimeout: checkTimeout, MergeLabel: Label,
		StackMergedPollAttempts: 1,
	}
	mon := &monitor.Deps{
		Forge: g, Queue: svc, Owner: Owner, Repo: Repo, RepoID: repoID, CheckTimeout: checkTimeout, MergeLabel: Label, Batch: e,
	}
	// The webhook asks for a poll by filling a channel; Poll may run at any
	// moment here, so the request itself decides nothing.
	repos := webhook.MapRepoLookup{
		forge.RepoRef{Forge: forge.KindGithub, Owner: Owner, Name: Repo}.String(): {Deps: mon, TriggerPoll: func() {}},
	}
	return &App{
		engine: e,
		poller: &poller.Deps{
			Forge: g, Queue: svc, RepoID: repoID, Owner: Owner, Repo: Repo, MergeLabel: Label,
			SuccessTimeout: 5 * time.Minute, CheckTimeout: checkTimeout, RequeueOnPush: true, Batch: e, IdleGating: true,
		},
		handler: webhook.GithubHandler(secret, repos, svc, nil),
	}
}

// Start is registry.Add's start-up sequence.
func (a *App) Start(ctx context.Context) {
	spare, _ := a.engine.LiveBranchNames(ctx)
	_ = merge.CleanupStaleBranches(ctx, a.engine.Forge, a.engine.Queue, Owner, Repo, repoID, spare)
	_ = a.engine.ReconcileLive(ctx)
	a.Up = true
}

// Poll is one reconcile of the poller's loop.
func (a *App) Poll(ctx context.Context) {
	res, err := poller.PollOnce(ctx, a.poller)
	if err == nil {
		err = errors.Join(res.Errors...)
	}
	if err != nil && !strings.Contains(err.Error(), "injected: ") {
		a.Troubles = append(a.Troubles, err.Error())
	}
}

type discard struct{ h http.Header }

func (d discard) Header() http.Header         { return d.h }
func (d discard) Write(b []byte) (int, error) { return len(b), nil }
func (d discard) WriteHeader(int)             {}

// Deliver sends a check_run webhook through the real HTTP handler.
func (a *App) Deliver(ctx context.Context, e Run) {
	body := fmt.Appendf(nil, `{"action":"completed","check_run":{"name":%q,"head_sha":%q,"status":"completed","conclusion":%q,`+
		`"app":{"id":%d,"slug":"github-actions"}},"repository":{"name":%q,"owner":{"login":%q}}}`,
		e.Check, e.SHA, e.Conclusion, appID, Repo, Owner)
	mac := hmac.New(sha256.New, secret)
	mac.Write(body)
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "/webhook/github", bytes.NewReader(body))
	if err != nil {
		panic(err)
	}
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-GitHub-Event", "check_run")
	r.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	a.handler.ServeHTTP(discard{http.Header{}}, r)
}

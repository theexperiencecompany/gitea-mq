// Package landing checks the promise a merge queue exists to keep: nothing
// reaches master that CI did not pass in exactly that combination.
//
// The batch engine, poller, webhook handler and queue service are the
// production code, unchanged. Postgres and GitHub are the stand-ins of
// ../standin. Two PRs are labelled; CI finishes, webhooks arrive, an author
// pushes, and the process restarts, each at any moment.
package landing

import (
	"context"
	"time"

	"github.com/Mic92/gitea-mq/verify/standin"
	"github.com/theexperiencecompany/tla-go/tla"
)

//tla:env
var db = &standin.DB{}

//tla:env
var github = standin.NewGitHub()

var (
	app *standin.App
	// joinWindow is over (0) in half the runs: a PR labelled while a batch
	// tests then forms the next batch, on top of the first, instead of joining.
	joinWindow time.Duration
)

// Init picks what breaks CI, and whether the second PR comes with the first.
func Init() {
	standin.Clock = time.Now
	a, b := standin.Change{PR: 1, Version: 1}, standin.Change{PR: 2, Version: 1}
	github.Broken = tla.Choose("what breaks CI", nil, [][]standin.Change{{a}}, [][]standin.Change{{a, b}})
	together := tla.Choose("both PRs are labelled together", true, false)
	github.PRs[1] = &standin.PR{Version: 1, Open: true, Labeled: true}
	github.PRs[2] = &standin.PR{Version: 1, Open: true, Labeled: together, Waits: !together}
	if together {
		joinWindow = time.Minute
	}
	github.PushesLeft = 1
	github.Refs = db.Refs
	app = standin.NewApp(db, github, joinWindow)
	app.Up = true
}

//tla:single
func Poll() {
	if app.Up {
		app.Poll(context.Background())
	}
}

// WebhookArrives delivers a check result GitHub still has to send. While the
// process is starting up it would be lost, which is the same as it coming
// later or never.
//
//tla:values slot 0 1
//tla:values check standin.Gate standin.Title
func WebhookArrives(check string, slot int) {
	if !app.Up {
		return
	}
	if r, ok := github.Webhook(check, slot, db.Watches); ok {
		app.Deliver(context.Background(), r)
	}
}

// Restart kills the process at any moment and starts it again.
//
//tla:calls 1
//tla:crash
func Restart() {
	app = standin.NewApp(db, github, joinWindow)
	app.Start(context.Background())
}

// MasterIsTested: after every merge, master is what a green batch build held.
func MasterIsTested() bool { return len(github.Untested) == 0 }

// OnlyTheCulpritIsBlamed: a PR ejected for a red build breaks CI by itself.
func OnlyTheCulpritIsBlamed() bool { return len(github.Blamed) == 0 }

// QueueCanEmpty: no state leaves a PR or a batch in the queue for good.
//
//tla:recoverable
func QueueCanEmpty() bool { return db.Empty() && github.Idle() }

// NoTrouble: a poll fails only when something it called failed.
func NoTrouble() bool { return len(app.Troubles) == 0 }

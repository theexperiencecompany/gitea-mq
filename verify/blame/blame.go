// Package blame checks how the queue finds the PR that broke a batch: it tests
// each one alone, twice, on the checks that failed.
//
// Two PRs are queued together. The first one breaks CI, or only both together
// do, or nothing does; one more run may fail for no reason. An author pushes
// and the process restarts, each at any moment.
package blame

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

var app *standin.App

func Init() {
	standin.Clock = time.Now
	a, b := standin.Change{PR: 1, Version: 1}, standin.Change{PR: 2, Version: 1}
	github.Broken = tla.Choose("what breaks CI", nil, [][]standin.Change{{a}}, [][]standin.Change{{a, b}})
	github.Flukes = tla.Choose("runs that fail for no reason", 0, 1)
	for n := int64(1); n <= 2; n++ {
		github.PRs[n] = &standin.PR{Version: 1, Open: true, Labeled: true}
	}
	github.PushesLeft = tla.Choose("commits authors push meanwhile", 0, 1)
	github.Refs = db.Refs
	app = standin.NewBlamingApp(db, github)
	app.Up = true
}

//tla:single
func Poll() {
	if app.Up {
		app.Poll(context.Background())
	}
}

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
	app = standin.NewBlamingApp(db, github)
	app.Start(context.Background())
}

// MasterIsTested: after every merge, master is what a green batch build held.
func MasterIsTested() bool { return len(github.Untested) == 0 }

// OnlyTheCulpritIsBlamed: a PR ejected for a red build breaks CI by itself,
// whatever failed for no reason.
func OnlyTheCulpritIsBlamed() bool { return len(github.Blamed) == 0 }

// QueueCanEmpty: no state leaves a PR or a batch in the queue for good.
//
//tla:recoverable
func QueueCanEmpty() bool { return db.Empty() && github.Idle() }

// NoTrouble: a poll fails only when something it called failed.
func NoTrouble() bool { return len(app.Troubles) == 0 }

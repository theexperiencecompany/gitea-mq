// Package linked checks PRs that are put in a stack while they are queued.
package linked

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

// Init labels #1 and #2; #3 is open and nobody queued it.
func Init() {
	standin.Clock = time.Now
	github.Refs = db.Refs
	github.PRs[1] = &standin.PR{Version: 1, Open: true, Labeled: true}
	github.PRs[2] = &standin.PR{Version: 1, Open: true, Labeled: true}
	github.PRs[3] = &standin.PR{Version: 1, Open: true}
	github.Slow = tla.Choose("the background merge may outlast the queue's wait", false, true)
	app = standin.NewApp(db, github, time.Minute)
}

//tla:single
func Poll() { app.Poll(context.Background()) }

//tla:values slot 0 1
//tla:values check standin.Gate standin.Title
func WebhookArrives(check string, slot int) {
	if r, ok := github.Webhook(check, slot, db.Watches); ok {
		app.Deliver(context.Background(), r)
	}
}

// AuthorLinks puts #3 on top of #1 or under it, at any moment.
//
//tla:calls 1
func AuthorLinks() {
	if tla.Choose("#3 goes on top of #1", true, false) {
		github.Link(1, 3)
	} else {
		github.Link(3, 1)
	}
}

// Restart kills the process at any moment and starts it again.
//
//tla:calls 1
//tla:crash
func Restart() {
	github.Ticket = 0
	app = standin.NewApp(db, github, time.Minute)
	app.Start(context.Background())
}

func MasterIsTested() bool { return len(github.Untested) == 0 }

// NobodyQueuedIt: #3 has no label, so it never lands.
func NobodyQueuedIt() bool { return !github.PRs[3].Merged }

// EveryPRCanMerge: a PR under #3 lands like any other. One put on top of #3
// goes back to its author, and so does a stack merge GitHub refuses.
//
//tla:recoverable
func EveryPRCanMerge() bool {
	return github.PRs[2].Merged && (github.PRs[1].Merged || github.PRs[1].On != 0 || github.Refused)
}

//tla:recoverable
func QueueCanEmpty() bool { return db.Empty() && github.Idle() }

// NoTrouble: a poll fails only when something it called failed.
func NoTrouble() bool { return len(app.Troubles) == 0 }

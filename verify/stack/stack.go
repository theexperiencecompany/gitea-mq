// Package stack checks a stack of two PRs queued with a plain one.
package stack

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

// Init labels the top of the stack #1 <- #2 and the plain #3.
func Init() {
	standin.Clock = time.Now
	github.Refs = db.Refs
	github.PRs[1] = &standin.PR{Version: 1, Open: true}
	github.PRs[2] = &standin.PR{Version: 1, Open: true, On: 1, Holds: 1, Labeled: true}
	github.PRs[3] = &standin.PR{Version: 1, Open: true, Labeled: true}
	github.PushesLeft = tla.Choose("commits authors push meanwhile", 0, 1)
	github.Slow = tla.Choose("the background merge may outlast the queue's wait", false, true)
	app = standin.NewApp(db, github, 0)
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

// Restart kills the process at any moment and starts it again.
//
//tla:calls 1
//tla:crash
func Restart() {
	github.Ticket = 0
	app = standin.NewApp(db, github, 0)
	app.Start(context.Background())
}

func MasterIsTested() bool { return len(github.Untested) == 0 }

// NobodyWaitsForAStack: CI is never red here, so no PR outside the stack has a
// reason to wait for the stack's verdict.
func NobodyWaitsForAStack() bool { return len(db.Waiting()) == 0 }

// EveryPRCanMerge: nothing is wrong with any of them, so none may be thrown
// out for good. A push to the lower PR alone leaves the stack to its author:
// GitHub merges it only once it is rebased. So
// does a stack merge GitHub itself refuses.
//
//tla:recoverable
func EveryPRCanMerge() bool {
	stack := github.PRs[1].Merged && github.PRs[2].Merged || github.PRs[1].Version != github.PRs[2].Holds || github.Refused
	return github.PushesLeft > 0 || stack && github.PRs[3].Merged
}

//tla:recoverable
func QueueCanEmpty() bool { return db.Empty() && github.Idle() }

// NoTrouble: a poll fails only when something it called failed.
func NoTrouble() bool { return len(app.Troubles) == 0 }

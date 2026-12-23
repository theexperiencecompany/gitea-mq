// Package holds checks that the queue tells authors the truth about why their
// PR is not queued.
package holds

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

// Init has a PR that conflicts with master: a plain one, or the bottom of a
// stack whose checks passed before the conflict appeared.
func Init() {
	standin.Clock = time.Now
	github.Refs = db.Refs
	github.PRs[1] = &standin.PR{Version: 1, Open: true, Conflict: true}
	if tla.Choose("the PR that conflicts is", "a plain one", "the bottom of a stack") == "a plain one" {
		github.PRs[1].Labeled, github.PRs[1].NoChecks = true, true
	} else {
		github.PRs[2] = &standin.PR{Version: 1, Open: true, On: 1, Holds: 1, NoChecks: true}
		github.PRs[3] = &standin.PR{Version: 1, Open: true, On: 2, Holds: 1, NoChecks: true, Labeled: true}
	}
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

// StatusIsTrue: "checks are running" is only said when some are.
func StatusIsTrue() bool { return len(github.Untrue) == 0 }

func NothingLands() bool { return github.MasterAt == "m0" }

// NoTrouble: a poll fails only when something it called failed.
func NoTrouble() bool { return len(app.Troubles) == 0 }

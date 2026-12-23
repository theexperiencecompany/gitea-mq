// Package rules checks that the queue enforces what master's rules forbid. Its
// App bypasses them, so GitHub merges whatever it is asked to.
package rules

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

// Init starts with two labelled PRs, the first objected to already or not yet.
func Init() {
	standin.Clock = time.Now
	github.Refs = db.Refs
	for n := int64(1); n <= 2; n++ {
		github.PRs[n] = &standin.PR{Version: 1, Open: true, Labeled: true}
	}
	github.PRs[1].Thread = tla.Choose("PR 1 already has an open review thread", false, true)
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

// SomeoneObjects opens a review thread, or edits the title so its check fails.
//
//tla:calls 1
//tla:external
//tla:values pr 1 2
func SomeoneObjects(pr int64, thread bool) { github.Object(pr, thread) }

// NothingForbiddenLands: a PR with an open thread or a red check never merges.
func NothingForbiddenLands() bool { return len(github.Forbidden) == 0 }

func MasterIsTested() bool { return len(github.Untested) == 0 }

// QueueCanEmpty: a PR objected to stays labelled until a person deals with it,
// but it must not stay in the queue.
//
//tla:recoverable
func QueueCanEmpty() bool { return db.Empty() }

// NoTrouble: a poll fails only when something it called failed.
func NoTrouble() bool { return len(app.Troubles) == 0 }

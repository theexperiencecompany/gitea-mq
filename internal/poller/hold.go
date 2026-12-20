package poller

import (
	"sync"
	"time"
)

// Hold is why the queue holds a PR that asked to be merged, as last posted
// in its gitea-mq status.
type Hold struct {
	Reason string
	Since  time.Time
}

// HoldBoard keeps the current hold of every PR per repository for the
// dashboard. Each poll replaces a repository's holds, so a PR that no longer
// asks to merge drops off. Safe for concurrent use; a nil board records
// nothing.
type HoldBoard struct {
	mu    sync.Mutex
	holds map[string]map[int64]Hold // repo key -> PR -> hold
}

// NewHoldBoard returns an empty board.
func NewHoldBoard() *HoldBoard {
	return &HoldBoard{holds: map[string]map[int64]Hold{}}
}

// Get returns the hold of a PR, if it is held.
func (b *HoldBoard) Get(repo string, pr int64) (Hold, bool) {
	if b == nil {
		return Hold{}, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	h, ok := b.holds[repo][pr]
	return h, ok
}

// Replace sets a repository's holds to reasons (PR -> reason), keeping Since
// for a reason that did not change.
func (b *HoldBoard) Replace(repo string, reasons map[int64]string, now time.Time) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	prev := b.holds[repo]
	next := make(map[int64]Hold, len(reasons))
	for pr, reason := range reasons {
		h := Hold{Reason: reason, Since: now}
		if old, ok := prev[pr]; ok && old.Reason == reason {
			h.Since = old.Since
		}
		next[pr] = h
	}
	b.holds[repo] = next
}

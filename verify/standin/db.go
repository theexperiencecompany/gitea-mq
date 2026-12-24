// Package standin holds the queue's two dependencies as small in-memory
// machines: Postgres, answering the queries in internal/store/pg/query.sql,
// and GitHub with its Actions runs.
package standin

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/Mic92/gitea-mq/internal/store/pg"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/theexperiencecompany/tla-go/tla"
)

// DB answers the queue's queries. A transaction runs in one step: its row
// locks keep every other writer of those rows out until it commits.
//
// Finished batches are dropped: every query that could return one filters it
// out, except GetBatch, whose callers treat "finished" and "gone" alike.
type DB struct {
	Entries []pg.QueueEntry
	Batches []pg.Batch
	Checks  []pg.CheckStatus
	EntryID int64
	BatchID int64
}

// Watches reports whether a check result for sha would reach a batch.
func (db *DB) Watches(sha string) bool {
	return slices.ContainsFunc(db.Entries, func(e pg.QueueEntry) bool { return e.MergeBranchSha.String == sha })
}

// Empty reports whether nothing is queued or tested.
func (db *DB) Empty() bool { return len(db.Entries) == 0 && len(db.Batches) == 0 }

// Waiting lists, for each live batch, the PR it tests first and the PRs that
// wait for its verdict without being in the build.
func (db *DB) Waiting() map[int64][]int64 {
	pr := map[int64]int64{}
	for _, e := range db.Entries {
		pr[e.ID] = e.PrNumber
	}
	out := map[int64][]int64{}
	for _, b := range db.Batches {
		var pending [][]int64
		if err := json.Unmarshal(b.Pending, &pending); err != nil {
			panic(err)
		}
		for _, id := range slices.Concat(pending...) {
			if len(b.CurrentIds) > 0 {
				out[pr[b.CurrentIds[0]]] = append(out[pr[b.CurrentIds[0]]], pr[id])
			}
		}
	}
	return out
}

// Refs lists the commits the live batches name.
func (db *DB) Refs() []string {
	var out []string
	for _, b := range db.Batches {
		out = append(out, b.BranchSha.String, b.BaseSha.String)
	}
	return out
}

type row struct {
	cols []any
	err  error
}

type rows struct {
	all []row
	i   int
}

type result struct {
	rows []row
	n    int
}

func queryName(sql string) string {
	name, _, _ := strings.Cut(strings.TrimPrefix(sql, "-- name: "), " ")
	return name
}

func isRead(name string) bool {
	return strings.HasPrefix(name, "Get") && name != "GetOrCreateRepo" || strings.HasPrefix(name, "List") ||
		strings.HasPrefix(name, "Count") || strings.HasPrefix(name, "Take")
}

func (db *DB) call(sql string, args []any) (result, error) {
	name := queryName(sql)
	op := tla.Write("db "+name, args...)
	if isRead(name) {
		op = tla.Read("db "+name, args...)
	}
	return tla.Call(op, func() (result, error) { return db.run(name, args) })
}

func (db *DB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	_, err := db.call(sql, args)
	return pgconn.CommandTag{}, err
}

func (db *DB) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	r, err := db.call(sql, args)
	if err != nil {
		return nil, err
	}
	return &rows{all: r.rows, i: -1}, nil
}

func (db *DB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	r, err := db.call(sql, args)
	return one(r, err)
}

func one(r result, err error) pgx.Row {
	switch {
	case err != nil:
		return row{err: err}
	case len(r.rows) == 0:
		return row{err: pgx.ErrNoRows}
	}
	return r.rows[0]
}

func (r row) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != len(r.cols) {
		return fmt.Errorf("stand-in: scan %d columns into %d", len(r.cols), len(dest))
	}
	for i, d := range dest {
		reflect.ValueOf(d).Elem().Set(reflect.ValueOf(r.cols[i]))
	}
	return nil
}

func (r *rows) Next() bool                                   { r.i++; return r.i < len(r.all) }
func (r *rows) Scan(dest ...any) error                       { return r.all[r.i].Scan(dest...) }
func (r *rows) Close()                                       {}
func (r *rows) Err() error                                   { return nil }
func (r *rows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *rows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *rows) Values() ([]any, error)                       { return r.all[r.i].cols, nil }
func (r *rows) RawValues() [][]byte                          { return nil }
func (r *rows) Conn() *pgx.Conn                              { return nil }
func (r *rows) TypeMap() *pgtype.Map                         { return nil }

// Begin runs a transaction. Nothing else runs until it ends.
func (db *DB) Begin(context.Context) (pgx.Tx, error) {
	return tla.Call(tla.Read("db transaction"), func() (pgx.Tx, error) {
		return &tx{db: db, before: db.clone()}, nil
	})
}

func (db *DB) clone() DB {
	c := *db
	c.Entries, c.Checks = slices.Clone(db.Entries), slices.Clone(db.Checks)
	c.Batches = slices.Clone(db.Batches)
	return c
}

type tx struct {
	pgx.Tx
	db     *DB
	before DB
	ended  bool
}

func (t *tx) Commit(context.Context) error {
	t.ended = true
	return nil
}

func (t *tx) Rollback(context.Context) error {
	if t.ended {
		return pgx.ErrTxClosed
	}
	*t.db = t.before
	t.ended = true
	return nil
}

func (t *tx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	_, err := t.db.run(queryName(sql), args)
	return pgconn.CommandTag{}, err
}

func (t *tx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	r, err := t.db.run(queryName(sql), args)
	if err != nil {
		return nil, err
	}
	return &rows{all: r.rows, i: -1}, nil
}

func (t *tx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	return one(t.db.run(queryName(sql), args))
}

func columns(v any) row {
	s := reflect.ValueOf(v)
	r := row{cols: make([]any, s.NumField())}
	for i := range r.cols {
		r.cols[i] = s.Field(i).Interface()
	}
	return r
}

func table[T any](items []T) result {
	r := result{rows: make([]row, len(items))}
	for i := range items {
		r.rows[i] = columns(items[i])
	}
	return r
}

func filter[T any](items []T, keep func(*T) bool) []T {
	var out []T
	for i := range items {
		if keep(&items[i]) {
			out = append(out, items[i])
		}
	}
	return out
}

func timestamp() pgtype.Timestamptz { return pgtype.Timestamptz{Time: Clock(), Valid: true} }

// Clock is NOW(); the model points it at the virtual clock.
var Clock = func() time.Time { return time.Time{} }

func live(b *pg.Batch) bool {
	return b.State == pg.BatchStateForming || b.State == pg.BatchStateTesting
}

func queueOrder(a, b pg.QueueEntry) int {
	return cmp.Or(
		cmp.Compare(btoi(a.State == pg.EntryStateQueued), btoi(b.State == pg.EntryStateQueued)),
		cmp.Compare(btoi(b.Priority), btoi(a.Priority)),
		a.EnqueuedAt.Time.Compare(b.EnqueuedAt.Time),
		cmp.Compare(a.ID, b.ID),
	)
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (db *DB) update(match func(*pg.QueueEntry) bool, change func(*pg.QueueEntry)) result {
	for i := range db.Entries {
		if match(&db.Entries[i]) {
			change(&db.Entries[i])
		}
	}
	return result{}
}

// remove deletes entries and, by cascade, their check statuses.
func (db *DB) remove(match func(*pg.QueueEntry) bool) result {
	gone := map[int64]bool{}
	db.Entries = filter(db.Entries, func(e *pg.QueueEntry) bool {
		if match(e) {
			gone[e.ID] = true
			return false
		}
		return true
	})
	db.Checks = filter(db.Checks, func(c *pg.CheckStatus) bool { return !gone[c.QueueEntryID] })
	return result{}
}

func byIDs(v any) func(*pg.QueueEntry) bool {
	ids := v.([]int64)
	return func(e *pg.QueueEntry) bool { return slices.Contains(ids, e.ID) }
}

func byPR(args []any) func(*pg.QueueEntry) bool {
	return func(e *pg.QueueEntry) bool { return e.RepoID == args[0].(int64) && e.PrNumber == args[1].(int64) }
}

// run executes one query of query.sql.
func (db *DB) run(name string, a []any) (result, error) {
	switch name {
	case "EnqueuePR":
		if slices.ContainsFunc(db.Entries, func(e pg.QueueEntry) bool { return byPR(a)(&e) }) {
			return result{}, nil
		}
		db.EntryID++
		e := pg.QueueEntry{
			ID: db.EntryID, RepoID: a[0].(int64), PrNumber: a[1].(int64), PrHeadSha: a[2].(string), TargetBranch: a[3].(string),
			State: pg.EntryStateQueued, EnqueuedAt: timestamp(), Priority: a[4].(bool), PrAuthor: a[5].(string), PrTitle: a[6].(string),
		}
		db.Entries = append(db.Entries, e)
		return table([]pg.QueueEntry{e}), nil
	case "DequeuePR":
		return db.remove(byPR(a)), nil
	case "ListActiveEntriesByRepo":
		out := filter(db.Entries, func(e *pg.QueueEntry) bool { return e.RepoID == a[0].(int64) })
		slices.SortStableFunc(out, func(x, y pg.QueueEntry) int {
			return cmp.Or(strings.Compare(x.TargetBranch, y.TargetBranch), queueOrder(x, y))
		})
		return table(out), nil
	case "GetQueueEntry":
		return table(filter(db.Entries, byPR(a))), nil
	case "UpdateEntryMergeBranch":
		return db.update(byPR(a), func(e *pg.QueueEntry) {
			e.MergeBranchName, e.MergeBranchSha = a[2].(pgtype.Text), a[3].(pgtype.Text)
		}), nil
	case "SetEntryPriority":
		return db.update(byPR(a), func(e *pg.QueueEntry) {
			if e.State == pg.EntryStateQueued {
				e.Priority = a[2].(bool)
			}
		}), nil
	case "SaveCheckStatus":
		return db.saveCheck(a[0].(string), a[1].(pg.CheckState), a[2].(string), a[3].(int64)), nil
	case "GetCheckStatuses":
		return table(filter(db.Checks, func(c *pg.CheckStatus) bool { return c.QueueEntryID == a[0].(int64) })), nil
	case "GetHeadOfQueue":
		out := filter(db.Entries, func(e *pg.QueueEntry) bool { return e.RepoID == a[0].(int64) && e.TargetBranch == a[1].(string) })
		slices.SortStableFunc(out, queueOrder)
		return table(out[:min(len(out), 1)]), nil
	case "CountQueuePosition":
		n := int64(0)
		for _, me := range filter(db.Entries, byPR([]any{a[0], a[2]})) {
			for _, e := range db.Entries {
				if e.RepoID == a[0].(int64) && e.TargetBranch == a[1].(string) && queueOrder(e, me) <= 0 {
					n++
				}
			}
		}
		return result{rows: []row{{cols: []any{n}}}}, nil
	case "TakeQueuedHead":
		return table(db.takeQueued(a[0].(int64), a[1].(string), int(a[2].(int32)))), nil
	case "GetEntriesByIDs":
		return table(filter(db.Entries, byIDs(a[0]))), nil
	case "DeleteEntriesByIDs":
		return db.remove(byIDs(a[0])), nil
	case "SetEntryActiveBatch":
		return db.update(byIDs(a[1]), func(e *pg.QueueEntry) {
			e.ActiveBatchID, e.State = a[0].(pgtype.Int8), pg.EntryStateTesting
			if !e.TestingStartedAt.Valid {
				e.TestingStartedAt = timestamp()
			}
		}), nil
	case "ReleaseEntries":
		return db.update(byIDs(a[0]), func(e *pg.QueueEntry) {
			e.State, e.ActiveBatchID, e.TestingStartedAt = pg.EntryStateQueued, pgtype.Int8{}, pgtype.Timestamptz{}
			e.MergeBranchName, e.MergeBranchSha = pgtype.Text{}, pgtype.Text{}
		}), nil
	case "ClearEntryMergeBranch":
		return db.update(byIDs(a[0]), func(e *pg.QueueEntry) {
			e.MergeBranchName, e.MergeBranchSha = pgtype.Text{}, pgtype.Text{}
		}), nil
	case "ClearCheckStatuses":
		ids := a[0].([]int64)
		db.Checks = filter(db.Checks, func(c *pg.CheckStatus) bool { return !slices.Contains(ids, c.QueueEntryID) })
		return result{}, nil
	}
	return db.runBatch(name, a)
}

func (db *DB) runBatch(name string, a []any) (result, error) {
	id := func(b *pg.Batch) bool { return b.ID == a[0].(int64) }
	switch name {
	case "CreateBatch":
		on := a[3].(pgtype.Int8)
		if db.taken(0, a[0].(int64), a[1].(string), on) {
			return result{}, errTaken
		}
		db.BatchID++
		b := pg.Batch{
			ID: db.BatchID, RepoID: a[0].(int64), TargetBranch: a[1].(string), State: pg.BatchStateForming,
			MemberIds: slices.Clone(a[2].([]int64)), CurrentIds: slices.Clone(a[2].([]int64)), Pending: []byte("[]"),
			LandedIds: []int64{}, EjectedIds: []int64{}, CreatedAt: timestamp(), BaseBatchID: on,
		}
		db.Batches = append(db.Batches, b)
		return table([]pg.Batch{own(b)}), nil
	case "AppendBatchMembers":
		return db.updateBatch(func(b *pg.Batch) bool { return b.ID == a[1].(int64) }, func(b *pg.Batch) {
			b.State = pg.BatchStateForming
			b.MemberIds = slices.Concat(b.MemberIds, a[0].([]int64))
			b.CurrentIds = slices.Concat(b.CurrentIds, a[0].([]int64))
		}), nil
	case "RemoveBatchMembers":
		return db.updateBatch(func(b *pg.Batch) bool { return b.ID == a[1].(int64) }, func(b *pg.Batch) {
			drop := func(id int64) bool { return slices.Contains(a[0].([]int64), id) }
			b.MemberIds = slices.DeleteFunc(slices.Clone(b.MemberIds), drop)
			b.CurrentIds = slices.DeleteFunc(slices.Clone(b.CurrentIds), drop)
		}), nil
	case "GetBatch":
		return batches(filter(db.Batches, id)), nil
	case "GetLiveBatch", "ListLiveBatchesForBranch":
		out := filter(db.Batches, func(b *pg.Batch) bool { return b.RepoID == a[0].(int64) && b.TargetBranch == a[1].(string) })
		if name == "GetLiveBatch" {
			out = out[:min(len(out), 1)]
		}
		return batches(out), nil
	case "ListLiveBatchesByRepo":
		return batches(filter(db.Batches, func(b *pg.Batch) bool { return b.RepoID == a[0].(int64) })), nil
	case "SaveBatch":
		return db.saveBatch(a)
	}
	return result{}, fmt.Errorf("stand-in: no query %s", name)
}

// own gives a returned row its own slices, as a scan from the wire would.
func own(b pg.Batch) pg.Batch {
	b.MemberIds, b.CurrentIds = slices.Clone(b.MemberIds), slices.Clone(b.CurrentIds)
	b.LandedIds, b.EjectedIds = slices.Clone(b.LandedIds), slices.Clone(b.EjectedIds)
	b.Pending, b.Blame = slices.Clone(b.Pending), slices.Clone(b.Blame)
	return b
}

func batches(bs []pg.Batch) result {
	for i := range bs {
		bs[i] = own(bs[i])
	}
	return table(bs)
}

func (db *DB) updateBatch(match func(*pg.Batch) bool, change func(*pg.Batch)) result {
	for i := range db.Batches {
		if match(&db.Batches[i]) {
			change(&db.Batches[i])
			return batches([]pg.Batch{db.Batches[i]})
		}
	}
	return result{}
}

var errTaken = &pgconn.PgError{Code: "23505", Message: "duplicate key value violates unique constraint ux_batches_live"}

// taken is the unique index ux_batches_live: one live batch per base. id is
// the row being updated, 0 for a new one.
func (db *DB) taken(id, repo int64, branch string, on pgtype.Int8) bool {
	return slices.ContainsFunc(db.Batches, func(b pg.Batch) bool {
		return b.ID != id && b.RepoID == repo && b.TargetBranch == branch && b.BaseBatchID.Int64 == on.Int64
	})
}

func (db *DB) saveBatch(a []any) (result, error) {
	id, state, on := a[0].(int64), a[1].(pg.BatchState), a[12].(pgtype.Int8)
	for _, b := range db.Batches {
		if b.ID == id && live(&pg.Batch{State: state}) && db.taken(id, b.RepoID, b.TargetBranch, on) {
			return result{}, errTaken
		}
	}
	r := db.updateBatch(func(b *pg.Batch) bool { return b.ID == id }, func(b *pg.Batch) {
		b.State, b.CurrentIds, b.Pending = state, a[2].([]int64), a[3].([]byte)
		b.LandedIds, b.EjectedIds = a[4].([]int64), a[5].([]int64)
		b.BranchName, b.BranchSha = a[6].(pgtype.Text), a[7].(pgtype.Text)
		b.Builds, b.FfRetries, b.Flaky = a[8].(int32), a[9].(int32), a[10].(bool)
		b.TestingStartedAt, b.BaseBatchID, b.BaseSha = a[11].(pgtype.Timestamptz), on, a[13].(pgtype.Text)
		b.StackMerge, b.Blame = a[14].(pgtype.Text), a[15].([]byte)
		*b = own(*b)
	})
	db.Batches = filter(db.Batches, live)
	return r, nil
}

func (db *DB) takeQueued(repo int64, branch string, limit int) []pg.QueueEntry {
	out := filter(db.Entries, func(e *pg.QueueEntry) bool {
		return e.RepoID == repo && e.TargetBranch == branch && e.State == pg.EntryStateQueued
	})
	if slices.ContainsFunc(out, func(e pg.QueueEntry) bool { return e.Priority }) {
		out = filter(out, func(e *pg.QueueEntry) bool { return e.Priority })
	}
	slices.SortFunc(out, func(a, b pg.QueueEntry) int { return cmp.Compare(a.ID, b.ID) })
	return out[:min(len(out), limit)]
}

func (db *DB) saveCheck(name string, state pg.CheckState, url string, entry int64) result {
	if !slices.ContainsFunc(db.Entries, func(e pg.QueueEntry) bool { return e.ID == entry }) {
		return result{}
	}
	for i := range db.Checks {
		if c := &db.Checks[i]; c.QueueEntryID == entry && c.Context == name {
			c.State, c.TargetUrl = state, url
			return result{}
		}
	}
	db.Checks = append(db.Checks, pg.CheckStatus{QueueEntryID: entry, Context: name, State: state, TargetUrl: url})
	slices.SortFunc(db.Checks, func(a, b pg.CheckStatus) int {
		return cmp.Or(cmp.Compare(a.QueueEntryID, b.QueueEntryID), strings.Compare(a.Context, b.Context))
	})
	return result{}
}

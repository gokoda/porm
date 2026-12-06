# Gokoda porm

**Gokoda** = **Go** + **okada**, the motorbike taxi that gets you anywhere in Salone (Sierra Leone): quick, light, and through any traffic.

`github.com/gokoda/porm` is a light, explicit ORM for Postgres on top of [`plug/pg`](https://github.com/gokoda/plug/tree/main/pg): typed repositories, a small query builder with bound parameters only, transactions carried in the context, optimistic locking for aggregates, a transactional outbox with a relay, and an in-memory backend for unit tests.

```sh
go get github.com/gokoda/porm
```

## Quick start

```go
payruns := porm.NewRepo[PayRun](db)    // PayRun embeds ddd.Root (id + version); db from pg.Open
err := porm.Tx(ctx, db, func(ctx context.Context) error {
	p, err := payruns.Find(ctx, id)
	if err != nil { return err }
	if err := p.Approve(by); err != nil { return err }
	return payruns.Save(ctx, p)        // WHERE version = $n, events into the outbox
})
a.Add(porm.NewRelay(db, publisher))    // publishes the outbox, in order, one replica at a time
```

## Repositories

| Method | What it does |
| --- | --- |
| `Find(ctx, id)` | the row, or `errs.KindNotFound` |
| `Insert(ctx, m)` | adds the row; a versioned model starts at version 1; duplicates are `errs.KindConflict` |
| `Update(ctx, m)` | `UPDATE … WHERE version = $n`; a stale model is `errs.KindConflict` with code `version_conflict` |
| `Upsert(ctx, m)` | insert or overwrite, no version check |
| `Save(ctx, m)` | insert (version 0) or update, plus the aggregate's recorded events into the outbox, in one transaction |
| `SaveAll(ctx, ms...)` | several aggregates and their events in one transaction: all or nothing |
| `InsertAll(ctx, ms...)` | bulk insert in as few statements as possible (no events) |
| `Delete(ctx, id)` | removes the row, or sets its `soft_delete` column; `errs.KindNotFound` if missing |
| `Purge(ctx, id)` / `Restore(ctx, id)` | always remove the row / undo a soft delete |

## Queries

```go
rows, err := payruns.Where("status = ? AND created_at > ?", "draft", since).
	Order("created_at DESC").Limit(50).All(ctx)          // also First, Count, Exists

page, err := payruns.Where("status = ?", "draft").Order("created_at DESC").Page(ctx)
next, err := payruns.Where("status = ?", "draft").Order("created_at DESC").After(page.Next).Page(ctx)

totals, err := porm.Raw[Total](ctx, db, `SELECT status, count(*) AS n FROM pay_runs GROUP BY status`)
```

`?` placeholders are always bound parameters. Use `id = ANY(?)` with a slice for lists. `Order` accepts mapped column names only. Pages use keyset pagination (no `OFFSET`) with the primary key as tie-breaker.

## Mapping

Mapping is automatic, so aggregates keep their state private and need no conversion code: every field, exported or not, maps to the snake_case of its name (`financialAccountID` → `financial_account_id`), embedded structs are flattened, and functions, channels and sync primitives are skipped. `ddd.Root` brings `id` (primary key), `version` (optimistic lock), `create_time` and `update_time` (stamped on insert and on every write) and `delete_time` (soft delete). Tags refine the rest: `db:"column"` renames, `db:"column,pk"`, `db:"column,version"`, `db:"column,created"`, `db:"column,updated"`, `db:"column,soft_delete"` (a `*time.Time`; queries skip deleted rows unless `.WithDeleted()`, `Purge` removes them), `db:"column,unique"` (checked by memdb; declare the constraint in your migration), and `db:"-"` skips a field. The table is `TableName()` or the snake_case plural of the type (`PayRun` → `pay_runs`).

## Outbox

Add `porm.OutboxSQL` to a migration (or call `porm.CreateOutbox`). `Save` writes events there in the aggregate's transaction; `porm.AddToOutbox` writes other messages. Events carry their ID, aggregate type and version, and the request (correlation) and causing-event IDs from the context. The `Relay` wakes on `LISTEN/NOTIFY` as soon as a transaction with events commits and publishes them at least once and in order through any `event.Publisher`: one replica leads via an advisory lock, retryable failures are retried with backoff without letting later messages overtake, and messages rejected as invalid are marked failed and skipped.

## Tests without a database

```go
db := memdb.New()
payruns := memdb.Repo[PayRun](db)   // the same *porm.Repo
_ = porm.Tx(ctx, db, …)             // transactions roll back
db.Messages()                       // what Save wrote to the outbox
```

`memdb` passes the same conformance tests as Postgres. Its `Where` understands `col op ?`, `IS [NOT] NULL`, `= ANY(?)`, `<> ALL(?)` and `[NOT] [I]LIKE ?` joined by `AND`, and says so when it meets anything else.

## License

MIT

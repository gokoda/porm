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

Mapping is automatic, so aggregates keep their state private and need no conversion code: every field, exported or not, maps to the snake_case of its name (`financialAccountID` → `financial_account_id`), embedded structs are flattened, and functions, channels and sync primitives are skipped. `ddd.Root`, which porm recognises by its type (it has no tags), brings `id` (primary key), `version` (optimistic lock), `create_time` and `update_time` (stamped on insert and on every write) and `delete_time` (soft delete). Tags refine the rest: `db:"column"` renames, `db:"column,pk"`, `db:"column,version"`, `db:"column,created"`, `db:"column,updated"`, `db:"column,soft_delete"` (a `*time.Time`; queries skip deleted rows unless `.WithDeleted()`, `Purge` removes them), `db:"column,unique"` (checked by memdb, and a unique index from `Migrate`), `db:"column,index"` (an index from `Migrate`), `db:"column,type=numeric(20,2)"` (the column type `Migrate` uses), and `db:"-"` skips a field; an empty name such as `db:",unique"` keeps the derived one. The table is `TableName()` or the snake_case plural of the type (`PayRun` → `pay_runs`).

## Persistence records: pure domain models

Storing aggregates directly is the shortest path. To keep the domain free of persistence (no tags, no porm import), give the repository a record type that lives in your infrastructure package; porm copies between the two by itself:

```go
// domain/payrun: no tags, no porm
type PayRun struct {
	ddd.Root
	period   string
	status   Status
	payslips []Payslip
}

// infrastructure/records: the table
type PayRun struct {
	porm.Aggregate                    // id, version, create_time, update_time, delete_time
	Period   string `db:",unique"`
	Status   string
	Payslips []Payslip                // jsonb; records.Payslip mirrors payrun.Payslip
}

func (PayRun) TableName() string { return "pay_runs" }

payruns := porm.NewRepo[payrun.PayRun](db, porm.Via[records.PayRun]())          // or memdb.Repo[…](mem, porm.Via[…]())
porm.WithRepo[payrun.PayRun](porm.Via[records.PayRun](), porm.Index("status", "create_time")) // in porm.Module
```

The repository still takes and returns `*payrun.PayRun`; queries, ordering and cursors use the record's columns, and `Migrate` creates the record's table. Fields pair up by name, ignoring case and underscores (`totalMinor` ↔ `TotalMinor`, `ddd.Root` ↔ `porm.Aggregate`). Values convert between named types of the same kind (`Status` ↔ `string`), through pointers, slices, arrays and maps, and between structs field by field; nothing is shared between the two. Every field must have its counterpart, or the repository refuses to start and names it, so a field added to the aggregate can't be dropped silently. For shapes that don't line up, the record may implement `FromDomain(*payrun.PayRun) error` (fills the record after porm's copy) and `ToDomain(*payrun.PayRun) error` (restores the domain through its own API); the `error` results are optional.

## Migrations from the models

There's no need to write SQL for the tables: porm can create them from the models and keep them up to date.

```go
porm.Module(
	porm.WithRepo[employee.Employee](),
	porm.WithRepo[payrun.PayRun](porm.Index("status", "create_time")),
	porm.WithRelay(),
	porm.AutoMigrate(), // at start-up, before anything uses the repositories
)

// or without modules:
err := porm.Migrate(ctx, db, porm.TableOf[employee.Employee](), porm.TableOf[payrun.PayRun](), porm.Outbox())
```

`Migrate` runs in one transaction under an advisory lock, so replicas that start together migrate once. It creates missing tables (and the schema in `POSTGRES_SCHEMA`), adds the columns a model gains (`NOT NULL` with the zero value as default, so existing rows stay valid) and creates missing indexes. It never drops, renames or retypes anything: a column whose type differs from the model's, or that is `NOT NULL` where the model holds a pointer, stops the start-up with an error that says what to change by hand, and a leftover `NOT NULL` column the model no longer has is logged as a warning.

| Go type | Column |
| --- | --- |
| `string` | `text` (`COLLATE "C"` for a primary key, so cursors order as Go does) |
| `bool` | `boolean` |
| `int8`, `int16`, `uint8` / `int32`, `uint16` / `int`, `int64`, `uint32` | `smallint` / `integer` / `bigint` |
| `uint`, `uint64` | `numeric(20)` |
| `float32` / `float64` | `real` / `double precision` |
| `time.Time` | `timestamptz` |
| `[]byte` / `json.RawMessage` | `bytea` / `jsonb` |
| a `driver.Valuer` such as `ids.ID` | `text`, nullable |
| other structs, slices, maps, arrays | `jsonb` (slices and maps nullable) |
| `*T` | as `T`, nullable |

Other types need a `type=` tag. `porm.Diff` returns the same statements without running them (`plan.SQL()`), for review or to commit as a goose migration; `AutoMigrate` also works next to `pg.WithMigrations`, which runs first, for what a model can't describe, such as data backfills.

## Outbox

Add `porm.OutboxSQL` to a migration, call `porm.CreateOutbox`, or let `Migrate` create it (`porm.Outbox()`, automatic with `AutoMigrate` and `WithRelay`). `Save` writes events there in the aggregate's transaction; `porm.AddToOutbox` writes other messages. Events carry their ID, aggregate type and version, and the request (correlation) and causing-event IDs from the context. The `Relay` wakes on `LISTEN/NOTIFY` as soon as a transaction with events commits and publishes them at least once and in order through any `event.Publisher`: one replica leads via an advisory lock, retryable failures are retried with backoff without letting later messages overtake, and messages rejected as invalid are marked failed and skipped.

Events are written as JSON unless the service says otherwise. `porm.WithEncoder(e)` encodes them with any `event.Encoder`, and `WithRepo` uses the service's own when it has one, such as the catalog of [`plug/events`](https://github.com/gokoda/plug/tree/main/events), which writes each topic's events as JSON or as a protobuf envelope. An event the encoder skips (`event.ErrSkip`) isn't written. One it can't encode fails the save, so the aggregate isn't stored without its events.

## Tests without a database

```go
db := memdb.New()
payruns := memdb.Repo[PayRun](db)   // the same *porm.Repo
_ = porm.Tx(ctx, db, …)             // transactions roll back
db.Messages()                       // what Save wrote to the outbox
```

`memdb` passes the same conformance tests as Postgres. Its `Where` understands `col op ?`, `IS [NOT] NULL`, `= ANY(?)`, `<> ALL(?)` and `[NOT] [I]LIKE ?` joined by `AND`, and says so when it meets anything else.

## Changes

See [CHANGELOG.md](CHANGELOG.md).

## License

MIT

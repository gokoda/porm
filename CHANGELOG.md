# Changelog

All notable changes to `github.com/gokoda/porm`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.2.0 (2026-12-07)

Tables from the models: a service no longer needs SQL migration files for its repositories.

### Added

- `Migrate(ctx, db, tables...)` creates missing tables, columns and indexes from the models, in one transaction under an advisory lock, so replicas that start together migrate once. It also creates the `POSTGRES_SCHEMA` schema when it is missing.
- `TableOf[T](opts...)` describes a model's table; `Index(cols...)` and `UniqueIndex(cols...)` add composite indexes; `Outbox()` is the outbox table.
- `Diff(ctx, db, tables...)` returns the same changes as a `*Plan` without running them; `plan.SQL()` is a script for review or a goose migration.
- `AutoMigrate()` module option: runs `Migrate` at start-up for every `WithRepo` model (and the outbox with `WithRelay`), before anything that uses a repository or the relay starts.
- Field tag options `index` (an index on the column) and `type=…` (the column type, such as `type=numeric(20,2)`). `unique` now also gives a unique index from `Migrate`. A tag may leave the column name empty to keep the derived one: `db:",unique"`.

### Changed

- `WithRepo[T]` takes `TableOption`s, for the indexes of `T`'s table.
- `ModuleOption` is now `func(*moduleConfig)` instead of `func(*gokoda.Binder)`: options are collected before the module registers anything. Code that only passes porm's own options is unaffected.

### Safety

`Migrate` only adds. It never drops, renames or changes the type of a column: a column whose type differs from the model's, or that is `NOT NULL` where the model holds a pointer, is an error naming the column, and a leftover `NOT NULL` column the model no longer has is reported as a warning. New `NOT NULL` columns get the zero value as their default, so existing rows stay valid.

## v0.1.0 (2026-12-06)

First release.

- `Repo[T]`: `Find`, `Insert`, `Update` (optimistic locking on a `version` column), `Upsert`, `Save` and `SaveAll` (with the aggregate's events into the outbox, in one transaction), `InsertAll`, `Delete` (soft when the model has a `soft_delete` column), `Purge`, `Restore`.
- Query builder with bound parameters only: `Where`, `Order`, `Limit`, keyset pagination with opaque cursors (`After`, `Page`), `All`, `First`, `Count`, `Exists`, `WithDeleted`.
- Automatic mapping of every field, exported or not, to its snake_case column, so aggregates keep their state private; `ddd.Root`'s id, version and create, update and delete times are stamped by porm.
- Transactions carried in the context (`Tx`), shared with `plug/pg`.
- Transactional outbox (`OutboxSQL`, `CreateOutbox`, `AddToOutbox`) and the `Relay` component: woken by `LISTEN/NOTIFY`, one leader per database, ordered, retried with backoff, invalid messages dead-lettered, trace context carried to the broker.
- `Raw[T]` to scan any SQL into structs.
- `memdb`: an in-memory backend for unit tests that passes the same conformance suite as Postgres.
- `Module` with `WithRepo` and `WithRelay` for gokoda services.

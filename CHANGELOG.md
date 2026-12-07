# Changelog

All notable changes to `github.com/gokoda/porm`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.4.0 (2026-12-07)

### Added

- `WithEncoder(e)` (a `RepoOption`): `Save` encodes the outbox events with an `event.Encoder` instead of as JSON. Events it skips (`event.ErrSkip`) aren't written; an encoding error fails the save, which stores nothing.
- `WithRepo` uses the service's `event.Encoder` when one is provided, such as the catalog from `github.com/gokoda/plug/events`; an explicit `WithEncoder` wins.

### Changed

- Requires core v0.4.0.

## v0.3.1 (2026-12-07)

### Changed

- Requires core v0.3.0 (pretty terminal logs and the start-up banner); no API change.

## v0.3.0 (2026-12-07)

Persistence records: domain models with no tags and no porm import.

### Added

- `Via[R]()` stores a domain type through a persistence record `R` in the infrastructure layer. The repository keeps taking and returning the domain type; the record is the table (its tags, its columns in queries, its table for `Migrate`). porm copies between the two by field name (ignoring case and underscores), converting named types, pointers, slices, arrays, maps and nested structs, and always copying. Unmatched fields stop the repository from being made, naming each one. Optional `FromDomain(*D) [error]` and `ToDomain(*D) [error]` methods on `*R` handle fields that don't line up.
- `Aggregate`: the record side of `ddd.Root` (id, version, create, update and delete times).
- `RepoOption` for `NewRepo`, `memdb.Repo` and `WithRepo`: `Via`, and with `WithRepo` the `Index` and `UniqueIndex` table options.
- `Store` and `StoreOpener`: the type-erased storage interface porm's Postgres store and memdb implement; `NewRepoOn[T](opener, opts...)` makes a repository on any opener.
- `ddd.Root` and `ddd.Entity` are recognised by their type, so they need no tags (core v0.2.0 drops them).

### Changed

- `WithRepo[T]` takes `RepoOption`s instead of `TableOption`s; `TableOption`s still pass as they are. A model that can't be mapped is now a start-up error from the module instead of a panic.
- `NewRepo[T]` and `memdb.Repo[T]` take optional `RepoOption`s.
- Requires core v0.2.0, whose `ddd.Root` has no tags.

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

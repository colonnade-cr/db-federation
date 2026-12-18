# querious-db-federation

Federated SQLite and PostgreSQL `TableProvider`s, auto-discovered schema/catalog providers, and whole-subplan SQL pushdown optimizer rules for Querious—the Crystal counterpart to Rust's `datafusion-table-providers` / `datafusion-federation`.

## Features

- **SQLite & PostgreSQL table providers (`SqliteTable`, `PostgresTable`, `FederatedQueryTable`):** Query remote SQLite and PostgreSQL tables or custom parameterized SQL queries (`Session#register_sqlite`, `register_postgres`, `register_sqlite_query`, `register_postgres_query`) alongside Parquet, Vortex, or streaming tables.
- **Whole-subplan SQL pushdown (`FederationOptimizerRule`, `FederationRewriter`, `SqlPushdown`):** Automatically translates projections, filters (`?` for SQLite, `$1..$n` for PostgreSQL), aggregates, same-source joins, sorts, `DISTINCT`, and `LIMIT`/`OFFSET` into a single remote SQL query per database.
- **Auto-discovered catalogs & schemas:** `Session#register_sqlite_schema`, `register_sqlite_catalog`, `register_postgres_schema`, and `register_postgres_catalog` introspect remote tables and views automatically via `SqliteSchemaProvider`, `PostgresSchemaProvider`, and `DatabaseCatalogProvider`.
- **Cross-source federation:** Join live PostgreSQL/SQLite tables with local files, S3 data lakes, or streaming connectors inside a single Querious SQL query.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-db-federation:
    github: querious-cr/db-federation
    branch: main
```

**Native prerequisites:** `libsqlite3-dev` (for `crystal-sqlite3`) and `libssl-dev` (for `crystal-pg` TLS connections).

## Quick Example

```crystal
require "querious-db-federation"

session = Querious::Session.new
session.register_sqlite("users", "sqlite3:///path/to/app.db", "users")
session.register_postgres("billing", "postgres://user:pass@localhost/billing", "invoices")

plan = session.sql(<<-SQL)
  SELECT u.id, SUM(b.total) AS spend
  FROM users u
  JOIN billing b ON u.id = b.user_id
  GROUP BY u.id
SQL

batches = session.collect(plan)
batches.each(&.release)
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

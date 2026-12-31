# queryflow-db-federation

Federated SQLite and PostgreSQL `TableProvider`s, auto-discovered schema/catalog providers, and whole-subplan SQL pushdown optimizer rules for QueryFlow—the Crystal counterpart to Rust's `datafusion-table-providers` / `datafusion-federation`.

Built on [`queryflow-cr/engine`](https://github.com/queryflow-cr/engine), [`crystal-lang/crystal-db`](https://github.com/crystal-lang/crystal-db), [`crystal-lang/crystal-sqlite3`](https://github.com/crystal-lang/crystal-sqlite3), and [`will/crystal-pg`](https://github.com/will/crystal-pg).

## Features

- **SQLite & PostgreSQL table providers (`SqliteTable`, `PostgresTable`, `FederatedQueryTable`):** Query remote SQLite and PostgreSQL tables or custom parameterized SQL queries (`Session#register_sqlite`, `register_postgres`, `register_sqlite_query`, `register_postgres_query`) alongside Parquet, Vortex, or streaming tables.
- **Whole-subplan SQL pushdown (`FederationOptimizerRule`, `FederationRewriter`, `SqlPushdown`):** Automatically translates projections, filters (`?` for SQLite, `$1..$n` for PostgreSQL), aggregates (`GROUP BY`, `COUNT`, `SUM`, `MIN`, `MAX`, `AVG`, `HAVING`), same-source joins, sorts, `DISTINCT`, and `LIMIT`/`OFFSET` into a single remote SQL query per database.
- **Auto-discovered catalogs & schemas (`SqliteSchemaProvider`, `PostgresSchemaProvider`, `DatabaseCatalogProvider`):** `Session#register_sqlite_schema`, `register_sqlite_catalog`, `register_postgres_schema`, and `register_postgres_catalog` introspect remote tables and views automatically while sharing a `source_id` for same-database join pushdown.
- **Cross-source federation:** Join live PostgreSQL/SQLite tables with local files, S3 data lakes, or streaming connectors inside a single QueryFlow SQL query.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  queryflow-db-federation:
    github: queryflow-cr/db-federation
    branch: main
```

**Native prerequisites:** `libsqlite3-dev` (for `crystal-sqlite3`) and `libssl-dev` (for `crystal-pg` TLS connections).

## Quick Example

```crystal
require "queryflow-db-federation"

DB.open("sqlite3://%3Amemory%3A") do |db|
  db.exec("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, spend REAL)")
  db.exec("INSERT INTO users VALUES (1, 'alice', 42.5), (2, 'bob', 15.0)")

  session = QueryFlow::Session.new
  session.register_sqlite("users", db, "users")

  plan = session.sql("SELECT name, SUM(spend) AS total FROM users GROUP BY name ORDER BY total DESC")
  batches = session.collect(plan)
  puts "Returned #{batches.sum(&.row_count)} federated row(s)"
  batches.each(&.release)
end
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT

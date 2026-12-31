require "queryflow-engine"
require "db"
require "sqlite3"
require "pg"
require "./queryflow/federation/sql_pushdown"
require "./queryflow/federation/db_table"
require "./queryflow/federation/federated_plan"
require "./queryflow/federation/catalog"

module QueryFlow
  # Federated SQLite and PostgreSQL `TableProvider`s, auto-discovered
  # `SchemaProvider` / `CatalogProvider` implementations, and whole-subplan
  # SQL pushdown (`FederationOptimizerRule`, `FederationRewriter`, `SqlPushdown`)
  # for QueryFlow.
  #
  # ```
  # require "queryflow-db-federation"
  #
  # DB.open("sqlite3://%3Amemory%3A") do |db|
  #   db.exec("CREATE TABLE items (id INTEGER, price REAL)")
  #   db.exec("INSERT INTO items VALUES (1, 10.0), (2, 25.5)")
  #
  #   session = QueryFlow::Session.new
  #   session.register_sqlite("items", db, "items")
  #   batches = session.collect(session.sql("SELECT SUM(price) AS total FROM items"))
  #   batches.each(&.release)
  # end
  # ```
  module Federation
  end

  class Session
    # Ensures `Federation::FederationOptimizerRule` is registered on this session's
    # `LogicalOptimizer` so aggregates, same-source joins, sorts, distinct, and
    # limits/offsets are pushed down into a single remote SQL query per database.
    def enable_federation_pushdown : Nil
      unless @optimizer.rules.any?(&.is_a?(Federation::FederationOptimizerRule))
        @optimizer.add_rule(Federation::FederationOptimizerRule.new)
      end
    end

    # Optimizes a `LogicalPlan` (or `LogicalPlanBuilder`) with standard logical
    # optimization plus federated subplan pushdown.
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_sqlite("items", db, "items")
    # plan = session.optimize_federated(session.sql("SELECT COUNT(*) FROM items"))
    # ```
    def optimize_federated(plan : LogicalPlan | LogicalPlanBuilder) : LogicalPlan
      logical = plan.is_a?(LogicalPlanBuilder) ? plan.build : plan
      optimized = optimize(logical)
      Federation::FederationRewriter.new.rewrite(optimized)
    end

    # Registers a federated SQLite table with projection, filter, limit, and subplan pushdown.
    #
    # Automatically enables `Federation::FederationOptimizerRule` on this session.
    # Pass a shared `source_id` (or reuse the same `DB::Database` handle) across tables
    # in the same SQLite database to allow same-source join pushdown.
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_sqlite("users", "sqlite3:///path/to/app.db", "users")
    # batches = session.collect(session.sql("SELECT id, name FROM users WHERE id > 10 LIMIT 5"))
    # batches.each(&.release)
    # ```
    def register_sqlite(
      name : String,
      db_or_uri : DB::Database | String,
      remote_table : String,
      schema : Arrow::Schema? = nil,
      batch_size : Int32 = 8_192,
      source_id : String? = nil,
    ) : Federation::SqliteTable
      enable_federation_pushdown
      tbl = Federation::SqliteTable.new(db_or_uri, remote_table, schema, batch_size, source_id: source_id)
      register_table(name, tbl)
      tbl
    end

    # Registers a federated PostgreSQL table with projection, filter, limit, and subplan pushdown.
    #
    # Automatically enables `Federation::FederationOptimizerRule` on this session.
    # Set `numeric_as_float: true` to map PostgreSQL `NUMERIC`/`DECIMAL` columns to
    # Arrow `Float64` instead of `Decimal128`.
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_postgres("orders", "postgres://user:pass@localhost/app", "public.orders")
    # batches = session.collect(session.sql("SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id"))
    # batches.each(&.release)
    # ```
    def register_postgres(
      name : String,
      db_or_uri : DB::Database | String,
      remote_table : String,
      schema : Arrow::Schema? = nil,
      batch_size : Int32 = 8_192,
      source_id : String? = nil,
      numeric_as_float : Bool = false,
    ) : Federation::PostgresTable
      enable_federation_pushdown
      tbl = Federation::PostgresTable.new(
        db_or_uri,
        remote_table,
        schema,
        batch_size,
        source_id: source_id,
        numeric_as_float: numeric_as_float,
      )
      register_table(name, tbl)
      tbl
    end

    # Registers a custom SQLite SQL query as a federated `TableProvider`.
    #
    # Outer projections, filters, and limits applied against `name` are wrapped
    # around the custom SQL query and pushed down to SQLite.
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_sqlite_query(
    #   "active_users",
    #   db,
    #   "SELECT id, name FROM users WHERE active = ?",
    #   params: [1_i64] of DB::Any,
    # )
    # ```
    def register_sqlite_query(
      name : String,
      db_or_uri : DB::Database | String,
      sql : String,
      params : Array(DB::Any) = [] of DB::Any,
      schema : Arrow::Schema? = nil,
      batch_size : Int32 = 8_192,
      source_id : String? = nil,
    ) : Federation::FederatedQueryTable
      enable_federation_pushdown
      tbl = Federation::FederatedQueryTable.new(
        db_or_uri,
        sql,
        Federation::SqlDialectKind::Sqlite,
        params: params,
        schema: schema,
        batch_size: batch_size,
        source_id: source_id,
      )
      register_table(name, tbl)
      tbl
    end

    # Registers a custom PostgreSQL SQL query as a federated `TableProvider`.
    #
    # Outer projections, filters, and limits applied against `name` are wrapped
    # around the custom SQL query with renumbered `$1, $2, ...` bind parameters.
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_postgres_query(
    #   "recent_orders",
    #   "postgres://user:pass@localhost/app",
    #   "SELECT id, total FROM public.orders WHERE status = $1",
    #   params: ["paid"] of DB::Any,
    # )
    # ```
    def register_postgres_query(
      name : String,
      db_or_uri : DB::Database | String,
      sql : String,
      params : Array(DB::Any) = [] of DB::Any,
      schema : Arrow::Schema? = nil,
      batch_size : Int32 = 8_192,
      source_id : String? = nil,
      numeric_as_float : Bool = false,
    ) : Federation::FederatedQueryTable
      enable_federation_pushdown
      tbl = Federation::FederatedQueryTable.new(
        db_or_uri,
        sql,
        Federation::SqlDialectKind::Postgres,
        params: params,
        schema: schema,
        batch_size: batch_size,
        source_id: source_id,
        numeric_as_float: numeric_as_float,
      )
      register_table(name, tbl)
      tbl
    end

    # Auto-discovers and registers all tables in a SQLite database under `schema_name`.
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_sqlite_schema("app", "sqlite3:///path/to/app.db")
    # batches = session.collect(session.sql("SELECT * FROM app.users LIMIT 10"))
    # batches.each(&.release)
    # ```
    def register_sqlite_schema(
      schema_name : String,
      db_or_uri : DB::Database | String,
      sqlite_schema : String = "main",
      batch_size : Int32 = 8_192,
      include_views : Bool = true,
    ) : Federation::SqliteSchemaProvider
      enable_federation_pushdown
      sp = Federation::SqliteSchemaProvider.new(
        db_or_uri,
        sqlite_schema: sqlite_schema,
        batch_size: batch_size,
        include_views: include_views,
      )
      register_schema(schema_name, sp)
      sp
    end

    # Registers a SQLite database as a named federated catalog with auto-discovered tables.
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_sqlite_catalog("app_db", "sqlite3:///path/to/app.db")
    # batches = session.collect(session.sql("SELECT * FROM app_db.public.users LIMIT 10"))
    # batches.each(&.release)
    # ```
    def register_sqlite_catalog(
      catalog_name : String,
      db_or_uri : DB::Database | String,
      default_schema : String = "public",
      sqlite_schema : String = "main",
      batch_size : Int32 = 8_192,
      include_views : Bool = true,
    ) : Federation::DatabaseCatalogProvider
      enable_federation_pushdown
      cat = Federation::DatabaseCatalogProvider.sqlite(
        db_or_uri,
        default_schema: default_schema,
        sqlite_schema: sqlite_schema,
        batch_size: batch_size,
        include_views: include_views,
      )
      register_catalog(catalog_name, cat)
      cat
    end

    # Auto-discovers and registers all tables in a PostgreSQL schema under `schema_name`.
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_postgres_schema("pg_app", "postgres://user:pass@localhost/app", pg_schema: "public")
    # ```
    def register_postgres_schema(
      schema_name : String,
      db_or_uri : DB::Database | String,
      pg_schema : String = "public",
      batch_size : Int32 = 8_192,
      include_views : Bool = true,
      numeric_as_float : Bool = false,
    ) : Federation::PostgresSchemaProvider
      enable_federation_pushdown
      sp = Federation::PostgresSchemaProvider.new(
        db_or_uri,
        pg_schema: pg_schema,
        batch_size: batch_size,
        include_views: include_views,
        numeric_as_float: numeric_as_float,
      )
      register_schema(schema_name, sp)
      sp
    end

    # Registers a PostgreSQL database as a named federated catalog with auto-discovered schemas/tables.
    #
    # When `schemas` is `nil`, all non-system schemas in `information_schema.schemata`
    # are discovered lazily on first access.
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_postgres_catalog("warehouse", "postgres://user:pass@localhost/warehouse")
    # ```
    def register_postgres_catalog(
      catalog_name : String,
      db_or_uri : DB::Database | String,
      schemas : Array(String)? = nil,
      batch_size : Int32 = 8_192,
      include_views : Bool = true,
      numeric_as_float : Bool = false,
    ) : Federation::DatabaseCatalogProvider
      enable_federation_pushdown
      cat = Federation::DatabaseCatalogProvider.postgres(
        db_or_uri,
        schemas: schemas,
        batch_size: batch_size,
        include_views: include_views,
        numeric_as_float: numeric_as_float,
      )
      register_catalog(catalog_name, cat)
      cat
    end
  end
end

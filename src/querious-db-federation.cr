require "querious-engine"
require "db"
require "sqlite3"
require "pg"
require "./querious/federation/sql_pushdown"
require "./querious/federation/db_table"
require "./querious/federation/federated_plan"
require "./querious/federation/catalog"

module Querious
  # Federated SQLite and PostgreSQL `TableProvider`s, auto-discovered
  # `SchemaProvider` / `CatalogProvider` implementations, and whole-subplan
  # SQL pushdown (`FederationOptimizerRule`, `FederationRewriter`, `SqlPushdown`)
  # for Querious.
  #
  # ```
  # require "querious-db-federation"
  #
  # DB.open("sqlite3://%3Amemory%3A") do |db|
  #   db.exec("CREATE TABLE items (id INTEGER, price REAL)")
  #   db.exec("INSERT INTO items VALUES (1, 10.0), (2, 25.5)")
  #
  #   session = Querious::Session.new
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
    def optimize_federated(plan : LogicalPlan | LogicalPlanBuilder) : LogicalPlan
      logical = plan.is_a?(LogicalPlanBuilder) ? plan.build : plan
      optimized = optimize(logical)
      Federation::FederationRewriter.new.rewrite(optimized)
    end

    # Registers a federated SQLite table with projection, filter, limit, and subplan pushdown.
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

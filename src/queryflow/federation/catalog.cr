require "db"
require "sqlite3"
require "pg"
require "sync"
require "queryflow-engine"
require "./sql_pushdown"
require "./db_table"
require "./federated_plan"

module QueryFlow
  module Federation
    # Auto-discovering `SchemaProvider` backed by a SQLite database.
    #
    # Introspects `sqlite_master` on demand to discover all tables (and optionally views).
    # All tables share a single `DB::Database` connection and `source_id`, enabling
    # automatic same-source `JOIN`, `GROUP BY`, `ORDER BY`, `DISTINCT`, and `LIMIT`/`OFFSET`
    # federation pushdown across any discovered tables!
    #
    # ```
    # provider = QueryFlow::Federation::SqliteSchemaProvider.new("sqlite3:///path/to/app.db")
    # session = QueryFlow::Session.new
    # session.register_schema("app", provider)
    # ```
    class SqliteSchemaProvider
      include SchemaProvider

      # SQLite attached schema name to introspect (defaults to `"main"`).
      getter sqlite_schema : String
      # Maximum number of rows buffered per emitted `Arrow::RecordBatch` for discovered tables.
      getter batch_size : Int32
      # Whether SQLite views are included alongside base tables during discovery.
      getter? include_views : Bool
      # Shared logical database source identifier assigned to all discovered `SqliteTable`s.
      getter source_id : String

      @mutex = Sync::RWLock.new
      @db : DB::Database?
      @uri : String?
      @owns_db : Bool
      @closed = false
      @tables = {} of String => SqliteTable
      @discovered = false

      # Creates a `SqliteSchemaProvider` backed by an open `DB::Database` handle or SQLite URI string.
      #
      # Raises `ArgumentError` if `batch_size < 1`.
      def initialize(
        db_or_uri : DB::Database | String,
        @sqlite_schema : String = "main",
        @batch_size : Int32 = 8_192,
        @include_views : Bool = true,
        source_id : String? = nil,
      )
        raise ArgumentError.new("batch_size must be >= 1, got #{@batch_size}") if @batch_size < 1
        if db_or_uri.is_a?(DB::Database)
          @db = db_or_uri
          @uri = nil
          @owns_db = false
          @source_id = source_id || "db:#{SqlDialectKind::Sqlite}:#{db_or_uri.object_id}"
        else
          @db = nil
          @uri = db_or_uri
          @owns_db = true
          @source_id = source_id || "uri:#{SqlDialectKind::Sqlite}:#{db_or_uri}"
        end
      end

      # Returns the active `DB::Database`, lazily opening the URI connection if needed.
      #
      # Raises `QueryFlow::Error` if this provider has already been closed.
      def database : DB::Database
        @mutex.read do
          raise QueryFlow::Error.new("SqliteSchemaProvider has been closed") if @closed
          if db = @db
            return db
          end
        end
        @mutex.write do
          raise QueryFlow::Error.new("SqliteSchemaProvider has been closed") if @closed
          if db = @db
            db
          else
            uri = @uri || raise QueryFlow::Error.new("SqliteSchemaProvider has neither a DB::Database nor a URI")
            opened = DB.open(uri)
            @db = opened
            opened
          end
        end
      end

      # Closes the underlying `DB::Database` if it was opened from a URI by this provider.
      # Safe to call multiple times; does not close caller-owned `DB::Database` handles.
      def close : Nil
        @mutex.write do
          return if @closed
          @closed = true
          if @owns_db
            @db.try(&.close)
            @db = nil
          end
        end
      end

      # Re-scans `sqlite_master` to pick up newly created or dropped tables.
      def refresh : Nil
        names = discover_table_names
        db = database
        @mutex.write do
          new_tables = {} of String => SqliteTable
          names.each do |tname|
            remote = @sqlite_schema == "main" ? tname : "#{@sqlite_schema}.#{tname}"
            new_tables[tname] = @tables[tname]? || SqliteTable.new(
              db,
              remote,
              batch_size: @batch_size,
              source_id: @source_id
            )
          end
          @tables = new_tables
          @discovered = true
        end
      end

      def table_names : Array(String)
        ensure_discovered
        @mutex.read { @tables.keys.sort! }
      end

      def table?(name : String) : TableProvider?
        ensure_discovered
        @mutex.read { @tables[name]? }
      end

      private def ensure_discovered : Nil
        return if @mutex.read { @discovered }
        refresh
      end

      private def discover_table_names : Array(String)
        master = if @sqlite_schema == "main"
                   "sqlite_master"
                 else
                   "#{SqlPushdown.quote_identifier(@sqlite_schema, SqlDialectKind::Sqlite)}.sqlite_master"
                 end
        types_sql = @include_views ? "('table', 'view')" : "('table')"
        sql = "SELECT name FROM #{master} WHERE type IN #{types_sql} AND name NOT LIKE 'sqlite_%' ORDER BY name"

        names = [] of String
        database.query(sql) do |rs|
          rs.each do
            names << rs.read(String)
          end
        end
        names
      end
    end

    # Auto-discovering `SchemaProvider` backed by a PostgreSQL schema (`information_schema.tables`).
    #
    # All tables share a single `DB::Database` handle and `source_id`, enabling
    # same-source join and aggregate pushdown across all tables in the remote database.
    #
    # ```
    # provider = QueryFlow::Federation::PostgresSchemaProvider.new(
    #   "postgres://user:pass@localhost/app",
    #   pg_schema: "public",
    # )
    # session = QueryFlow::Session.new
    # session.register_schema("pg_app", provider)
    # ```
    class PostgresSchemaProvider
      include SchemaProvider

      # Remote PostgreSQL schema name to introspect (defaults to `"public"`).
      getter pg_schema : String
      # Maximum number of rows buffered per emitted `Arrow::RecordBatch` for discovered tables.
      getter batch_size : Int32
      # Whether PostgreSQL views are included alongside base tables during discovery.
      getter? include_views : Bool
      # Whether PostgreSQL `NUMERIC`/`DECIMAL` columns map to `Float64` instead of `Decimal128`.
      getter? numeric_as_float : Bool
      # Shared logical database source identifier assigned to all discovered `PostgresTable`s.
      getter source_id : String

      @mutex = Sync::RWLock.new
      @db : DB::Database?
      @uri : String?
      @owns_db : Bool
      @closed = false
      @tables = {} of String => PostgresTable
      @discovered = false

      # Creates a `PostgresSchemaProvider` backed by an open `DB::Database` handle or PostgreSQL URI string.
      #
      # Raises `ArgumentError` if `batch_size < 1`.
      def initialize(
        db_or_uri : DB::Database | String,
        @pg_schema : String = "public",
        @batch_size : Int32 = 8_192,
        @include_views : Bool = true,
        @numeric_as_float : Bool = false,
        source_id : String? = nil,
      )
        raise ArgumentError.new("batch_size must be >= 1, got #{@batch_size}") if @batch_size < 1
        if db_or_uri.is_a?(DB::Database)
          @db = db_or_uri
          @uri = nil
          @owns_db = false
          @source_id = source_id || "db:#{SqlDialectKind::Postgres}:#{db_or_uri.object_id}"
        else
          @db = nil
          @uri = db_or_uri
          @owns_db = true
          @source_id = source_id || "uri:#{SqlDialectKind::Postgres}:#{db_or_uri}"
        end
      end

      # Returns the active `DB::Database`, lazily opening the URI connection if needed.
      #
      # Raises `QueryFlow::Error` if this provider has already been closed.
      def database : DB::Database
        @mutex.read do
          raise QueryFlow::Error.new("PostgresSchemaProvider has been closed") if @closed
          if db = @db
            return db
          end
        end
        @mutex.write do
          raise QueryFlow::Error.new("PostgresSchemaProvider has been closed") if @closed
          if db = @db
            db
          else
            uri = @uri || raise QueryFlow::Error.new("PostgresSchemaProvider has neither a DB::Database nor a URI")
            opened = DB.open(uri)
            @db = opened
            opened
          end
        end
      end

      # Closes the underlying `DB::Database` if it was opened from a URI by this provider.
      # Safe to call multiple times; does not close caller-owned `DB::Database` handles.
      def close : Nil
        @mutex.write do
          return if @closed
          @closed = true
          if @owns_db
            @db.try(&.close)
            @db = nil
          end
        end
      end

      # Re-queries `information_schema.tables` to pick up newly created or dropped tables.
      def refresh : Nil
        names = discover_table_names
        db = database
        @mutex.write do
          new_tables = {} of String => PostgresTable
          names.each do |tname|
            remote = "#{@pg_schema}.#{tname}"
            new_tables[tname] = @tables[tname]? || PostgresTable.new(
              db,
              remote,
              batch_size: @batch_size,
              source_id: @source_id,
              numeric_as_float: @numeric_as_float,
            )
          end
          @tables = new_tables
          @discovered = true
        end
      end

      def table_names : Array(String)
        ensure_discovered
        @mutex.read { @tables.keys.sort! }
      end

      def table?(name : String) : TableProvider?
        ensure_discovered
        @mutex.read { @tables[name]? }
      end

      private def ensure_discovered : Nil
        return if @mutex.read { @discovered }
        refresh
      end

      private def discover_table_names : Array(String)
        types_sql = @include_views ? "('BASE TABLE', 'VIEW')" : "('BASE TABLE')"
        query = <<-SQL
          SELECT table_name
          FROM information_schema.tables
          WHERE table_schema = $1 AND table_type IN #{types_sql}
          ORDER BY table_name
        SQL

        names = [] of String
        database.query(query, @pg_schema) do |rs|
          rs.each do
            names << rs.read(String)
          end
        end
        names
      end
    end

    # Federated `CatalogProvider` exposing remote SQLite or PostgreSQL schemas
    # and auto-discovered tables under a named QueryFlow catalog (e.g. `SELECT * FROM sqlite_db.public.users`).
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_sqlite_catalog("app_db", "sqlite3:///path/to/app.db")
    # batches = session.collect(session.sql("SELECT * FROM app_db.public.users LIMIT 10"))
    # batches.each(&.release)
    # ```
    class DatabaseCatalogProvider
      include CatalogProvider

      # SQL dialect of the remote database backing this catalog.
      getter dialect : SqlDialectKind
      # Shared logical database source identifier propagated to every schema and table in this catalog.
      getter source_id : String

      @mutex = Sync::RWLock.new
      @db : DB::Database?
      @uri : String?
      @owns_db : Bool
      @closed = false
      @schemas = {} of String => SchemaProvider
      @auto_discover_pg : Bool
      @batch_size : Int32
      @include_views : Bool
      @numeric_as_float : Bool
      @pg_discovered = false

      # Builds a SQLite-backed `DatabaseCatalogProvider` exposing `sqlite_schema`
      # under `default_schema` (and also under `sqlite_schema` when the two differ).
      #
      # ```
      # catalog = QueryFlow::Federation::DatabaseCatalogProvider.sqlite("sqlite3:///path/to/app.db")
      # ```
      def self.sqlite(
        db_or_uri : DB::Database | String,
        default_schema : String = "public",
        sqlite_schema : String = "main",
        batch_size : Int32 = 8_192,
        include_views : Bool = true,
      ) : DatabaseCatalogProvider
        cat = new(
          db_or_uri,
          SqlDialectKind::Sqlite,
          batch_size: batch_size,
          include_views: include_views,
          auto_discover_pg: false,
        )
        sp = SqliteSchemaProvider.new(
          cat.database,
          sqlite_schema: sqlite_schema,
          batch_size: batch_size,
          include_views: include_views,
          source_id: cat.source_id,
        )
        cat.register_schema(default_schema, sp)
        if sqlite_schema != default_schema
          cat.register_schema(sqlite_schema, sp)
        end
        cat
      end

      # Builds a PostgreSQL-backed `DatabaseCatalogProvider`.
      #
      # When `schemas` is provided, only those PostgreSQL schemas are registered.
      # When `schemas` is `nil`, all non-system schemas are auto-discovered lazily
      # from `information_schema.schemata`.
      #
      # ```
      # catalog = QueryFlow::Federation::DatabaseCatalogProvider.postgres(
      #   "postgres://user:pass@localhost/warehouse",
      #   schemas: ["public", "analytics"],
      # )
      # ```
      def self.postgres(
        db_or_uri : DB::Database | String,
        schemas : Array(String)? = nil,
        batch_size : Int32 = 8_192,
        include_views : Bool = true,
        numeric_as_float : Bool = false,
      ) : DatabaseCatalogProvider
        cat = new(
          db_or_uri,
          SqlDialectKind::Postgres,
          batch_size: batch_size,
          include_views: include_views,
          numeric_as_float: numeric_as_float,
          auto_discover_pg: schemas.nil?,
        )
        if explicit = schemas
          explicit.each do |sch_name|
            cat.register_schema(
              sch_name,
              PostgresSchemaProvider.new(
                db_or_uri,
                pg_schema: sch_name,
                batch_size: batch_size,
                include_views: include_views,
                numeric_as_float: numeric_as_float,
                source_id: cat.source_id,
              )
            )
          end
        end
        cat
      end

      # Creates a `DatabaseCatalogProvider` for `dialect` backed by an open
      # `DB::Database` handle or connection URI string.
      def initialize(
        db_or_uri : DB::Database | String,
        @dialect : SqlDialectKind,
        @batch_size : Int32 = 8_192,
        @include_views : Bool = true,
        @numeric_as_float : Bool = false,
        @auto_discover_pg : Bool = false,
        source_id : String? = nil,
      )
        if db_or_uri.is_a?(DB::Database)
          @db = db_or_uri
          @uri = nil
          @owns_db = false
          @source_id = source_id || "db:#{@dialect}:#{db_or_uri.object_id}"
        else
          @db = nil
          @uri = db_or_uri
          @owns_db = true
          @source_id = source_id || "uri:#{@dialect}:#{db_or_uri}"
        end
      end

      # Returns the active `DB::Database`, lazily opening the URI connection if needed.
      #
      # Raises `QueryFlow::Error` if this catalog provider has already been closed.
      def database : DB::Database
        @mutex.read do
          raise QueryFlow::Error.new("DatabaseCatalogProvider has been closed") if @closed
          if db = @db
            return db
          end
        end
        @mutex.write do
          raise QueryFlow::Error.new("DatabaseCatalogProvider has been closed") if @closed
          if db = @db
            db
          else
            uri = @uri || raise QueryFlow::Error.new("DatabaseCatalogProvider has neither a DB::Database nor a URI")
            opened = DB.open(uri)
            @db = opened
            opened
          end
        end
      end

      # Closes the underlying `DB::Database` if it was opened from a URI by this catalog.
      # Safe to call multiple times; does not close caller-owned `DB::Database` handles.
      def close : Nil
        @mutex.write do
          return if @closed
          @closed = true
          if @owns_db
            @db.try(&.close)
            @db = nil
          end
        end
      end

      def register_schema(name : String, provider : SchemaProvider) : Nil
        @mutex.write { @schemas[name] = provider }
      end

      def schema_names : Array(String)
        ensure_pg_schemas_discovered if @auto_discover_pg
        @mutex.read { @schemas.keys.sort! }
      end

      def schema?(name : String) : SchemaProvider?
        ensure_pg_schemas_discovered if @auto_discover_pg
        @mutex.read { @schemas[name]? }
      end

      # Refreshes discovered schemas (for auto-discovering PostgreSQL catalogs) or
      # refreshes the table list of every registered schema provider.
      def refresh : Nil
        if @dialect.postgres? && @auto_discover_pg
          discover_pg_schemas
        else
          providers = @mutex.read { @schemas.values.dup }
          providers.each do |sp|
            case sp
            when SqliteSchemaProvider   then sp.refresh
            when PostgresSchemaProvider then sp.refresh
            end
          end
        end
      end

      private def ensure_pg_schemas_discovered : Nil
        return if @mutex.read { @pg_discovered }
        discover_pg_schemas
      end

      private def discover_pg_schemas : Nil
        query = <<-SQL
          SELECT schema_name
          FROM information_schema.schemata
          WHERE schema_name NOT IN ('pg_catalog', 'information_schema')
            AND schema_name NOT LIKE 'pg_toast%'
            AND schema_name NOT LIKE 'pg_temp%'
          ORDER BY schema_name
        SQL

        names = [] of String
        db = database
        db.query(query) do |rs|
          rs.each do
            names << rs.read(String)
          end
        end

        @mutex.write do
          names.each do |sch_name|
            @schemas[sch_name] ||= PostgresSchemaProvider.new(
              db,
              pg_schema: sch_name,
              batch_size: @batch_size,
              include_views: @include_views,
              numeric_as_float: @numeric_as_float,
              source_id: @source_id,
            )
          end
          @pg_discovered = true
        end
      end
    end
  end
end

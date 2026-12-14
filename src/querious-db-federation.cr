require "querious-engine"
require "db"
require "sqlite3"
require "pg"
require "./querious/federation/sql_pushdown"
require "./querious/federation/db_table"

module Querious
  class Session
    # Registers a federated SQLite table with projection, filter, and limit pushdown.
    def register_sqlite(
      name : String,
      db_or_uri : DB::Database | String,
      remote_table : String,
      schema : Columnar::Schema? = nil,
      batch_size : Int32 = 8_192,
    ) : Federation::SqliteTable
      tbl = Federation::SqliteTable.new(db_or_uri, remote_table, schema, batch_size)
      register_table(name, tbl)
      tbl
    end

    # Registers a federated PostgreSQL table with projection, filter, and limit pushdown.
    def register_postgres(
      name : String,
      db_or_uri : DB::Database | String,
      remote_table : String,
      schema : Columnar::Schema? = nil,
      batch_size : Int32 = 8_192,
    ) : Federation::PostgresTable
      tbl = Federation::PostgresTable.new(db_or_uri, remote_table, schema, batch_size)
      register_table(name, tbl)
      tbl
    end
  end
end

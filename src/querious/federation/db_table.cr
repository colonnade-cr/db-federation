require "db"
require "sqlite3"
require "pg"
require "querious-engine"
require "./sql_pushdown"

module Querious
  module Federation
    # Federated relational `TableProvider` backed by any `crystal-db` `DB::Database`
    # (SQLite3 or PostgreSQL) with projection, filter, and limit pushdown.
    class DbTableProvider
      include TableProvider

      getter remote_table : String
      getter dialect : SqlDialectKind
      getter batch_size : Int32
      getter last_pushed_sql : String?
      getter last_pushed_params : Array(DB::Any)

      @db : DB::Database?
      @uri : String?
      @owns_db : Bool
      @schema : Columnar::Schema?
      @closed = false

      def initialize(
        db_or_uri : DB::Database | String,
        @remote_table : String,
        @dialect : SqlDialectKind,
        schema : Columnar::Schema? = nil,
        @batch_size : Int32 = 8_192,
      )
        raise ArgumentError.new("batch_size must be >= 1, got #{@batch_size}") if @batch_size < 1
        if db_or_uri.is_a?(DB::Database)
          @db = db_or_uri
          @uri = nil
          @owns_db = false
        else
          @db = nil
          @uri = db_or_uri
          @owns_db = true
        end
        @schema = schema
        @last_pushed_sql = nil
        @last_pushed_params = [] of DB::Any
      end

      # Returns the active `DB::Database`, lazily opening the URI connection if needed.
      def database : DB::Database
        raise Querious::Error.new("DbTableProvider for #{@remote_table.inspect} has been closed") if @closed
        if db = @db
          db
        else
          uri = @uri || raise Querious::Error.new("DbTableProvider has neither a DB::Database nor a URI")
          opened = DB.open(uri)
          @db = opened
          opened
        end
      end

      # Closes the underlying `DB::Database` if it was opened from a URI by this provider.
      # Safe to call multiple times; does not close caller-owned `DB::Database` handles.
      def close : Nil
        return if @closed
        @closed = true
        if @owns_db
          @db.try(&.close)
          @db = nil
        end
      end

      # Returns the explicit schema if supplied, or auto-introspects the remote table schema.
      def schema : Columnar::Schema
        @schema ||= introspect_schema
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |expr|
          SqlPushdown.can_push?(expr) ? FilterPushdown::Exact : FilterPushdown::Unsupported
        end
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        full_schema = self.schema
        out_schema = if proj = projection
                       full_schema.project(proj)
                     else
                       full_schema
                     end

        sql, params, fully_pushed = SqlPushdown.build_select(
          @remote_table,
          out_schema.column_names,
          filters,
          fetch,
          @dialect
        )
        @last_pushed_sql = sql
        @last_pushed_params = params

        DbScanExec.new(
          self,
          out_schema,
          sql,
          params,
          @batch_size,
          projection,
          filters,
          fully_pushed ? fetch : nil
        )
      end

      private def introspect_schema : Columnar::Schema
        case @dialect
        when .sqlite?
          introspect_sqlite_schema
        when .postgres?
          introspect_postgres_schema
        else
          raise UnsupportedError.new("Unsupported SQL dialect: #{@dialect}")
        end
      end

      private def introspect_sqlite_schema : Columnar::Schema
        parts = @remote_table.split('.', 2)
        pragma_sql = if parts.size == 2
                       "PRAGMA #{SqlPushdown.quote_identifier(parts[0], @dialect)}.table_info(#{SqlPushdown.quote_identifier(parts[1], @dialect)})"
                     else
                       "PRAGMA table_info(#{SqlPushdown.quote_identifier(@remote_table, @dialect)})"
                     end

        fields = [] of Columnar::Field
        database.query(pragma_sql) do |rs|
          rs.each do
            _cid = rs.read(Int64)
            col_name = rs.read(String)
            col_type = rs.read(String?) || ""
            notnull = rs.read(Int64)
            _dflt = rs.read
            _pk = rs.read(Int64)

            dt = map_sqlite_type(col_type)
            fields << Columnar::Field.new(col_name, dt, nullable: notnull == 0)
          end
        end

        if fields.empty?
          raise SchemaError.new("SQLite table #{@remote_table.inspect} not found or has no columns")
        end
        Columnar::Schema.new(fields)
      end

      private def introspect_postgres_schema : Columnar::Schema
        parts = @remote_table.split('.', 2)
        pg_schema, pg_table = if parts.size == 2
                                {parts[0], parts[1]}
                              else
                                {"public", @remote_table}
                              end

        query = <<-SQL
          SELECT column_name, data_type, udt_name, is_nullable
          FROM information_schema.columns
          WHERE table_schema = $1 AND table_name = $2
          ORDER BY ordinal_position
        SQL

        fields = [] of Columnar::Field
        database.query(query, pg_schema, pg_table) do |rs|
          rs.each do
            col_name = rs.read(String)
            data_type = rs.read(String)
            udt_name = rs.read(String?) || ""
            is_nullable = rs.read(String)

            dt = map_postgres_type(data_type, udt_name)
            fields << Columnar::Field.new(col_name, dt, nullable: is_nullable.upcase != "NO")
          end
        end

        if fields.empty?
          raise SchemaError.new("PostgreSQL table #{@remote_table.inspect} not found or has no columns")
        end
        Columnar::Schema.new(fields)
      end

      private def map_sqlite_type(raw_type : String) : Columnar::DataType
        upper = raw_type.strip.upcase
        return Columnar::DataType.utf8_view if upper.empty?

        if upper.includes?("BOOL")
          Columnar::DataType.boolean
        elsif upper == "INT4" || upper == "INT32"
          Columnar::DataType.int32
        elsif upper.includes?("INT")
          Columnar::DataType.int64
        elsif upper == "FLOAT4" || upper == "FLOAT32"
          Columnar::DataType.float32
        elsif upper.includes?("REAL") || upper.includes?("FLOA") || upper.includes?("DOUB") ||
              upper.includes?("NUM") || upper.includes?("DEC")
          Columnar::DataType.float64
        elsif upper.includes?("CHAR") || upper.includes?("CLOB") || upper.includes?("TEXT") || upper.includes?("STR")
          Columnar::DataType.utf8_view
        else
          Columnar::DataType.utf8_view
        end
      end

      private def map_postgres_type(data_type : String, udt_name : String) : Columnar::DataType
        dt = data_type.strip.downcase
        udt = udt_name.strip.downcase

        if dt == "boolean" || udt == "bool"
          Columnar::DataType.boolean
        elsif dt == "smallint" || dt == "integer" || udt == "int2" || udt == "int4"
          Columnar::DataType.int32
        elsif dt == "bigint" || udt == "int8"
          Columnar::DataType.int64
        elsif dt == "real" || udt == "float4"
          Columnar::DataType.float32
        elsif dt == "double precision" || dt == "numeric" || dt == "decimal" || dt == "money" || udt == "float8"
          Columnar::DataType.float64
        elsif dt.starts_with?("timestamp") || udt == "timestamp" || udt == "timestamptz"
          Columnar::DataType.timestamp(Columnar::TimeUnit::Nanosecond)
        else
          Columnar::DataType.utf8_view
        end
      end
    end

    # Convenience federated SQLite `TableProvider`.
    class SqliteTable < DbTableProvider
      def initialize(
        db_or_uri : DB::Database | String,
        remote_table : String,
        schema : Columnar::Schema? = nil,
        batch_size : Int32 = 8_192,
      )
        super(db_or_uri, remote_table, SqlDialectKind::Sqlite, schema, batch_size)
      end
    end

    # Convenience federated PostgreSQL `TableProvider`.
    class PostgresTable < DbTableProvider
      def initialize(
        db_or_uri : DB::Database | String,
        remote_table : String,
        schema : Columnar::Schema? = nil,
        batch_size : Int32 = 8_192,
      )
        super(db_or_uri, remote_table, SqlDialectKind::Postgres, schema, batch_size)
      end
    end

    # Physical execution operator that runs a pushed-down SQL query against a
    # federated `DB::Database` and streams rows in off-GC `RecordBatch` chunks.
    class DbScanExec < ExecutionPlan
      getter provider : DbTableProvider
      getter schema : Columnar::Schema
      getter pushed_sql : String
      getter pushed_params : Array(DB::Any)
      getter batch_size : Int32
      getter projection : Array(Int32)?
      getter filters : Array(LogicalExpr)
      getter fetch : Int64?

      def initialize(
        @provider : DbTableProvider,
        @schema : Columnar::Schema,
        @pushed_sql : String,
        @pushed_params : Array(DB::Any),
        @batch_size : Int32 = 8_192,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
      )
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("DbScanExec only has 1 partition, got #{partition}") unless partition == 0

        DbResultStream.new(
          @provider,
          @schema,
          @pushed_sql,
          @pushed_params,
          @batch_size,
          @fetch,
          context.memory_pool,
          context.cancellation
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = [
          "DbScanExec: table=#{@provider.remote_table.inspect}",
          "dialect=#{@provider.dialect}",
          "sql=#{@pushed_sql.inspect}",
        ]
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      # Pull-based `RecordBatchStream` that executes the pushed-down SQL query
      # lazily, streams off-GC `RecordBatch`es on demand in `batch_size` chunks,
      # and synchronously closes the `DB::ResultSet` on completion, error, or
      # early cancellation.
      private class DbResultStream < RecordBatchStream
        getter schema : Columnar::Schema

        @provider : DbTableProvider
        @sql : String
        @params : Array(DB::Any)
        @batch_size : Int32
        @fetch : Int64?
        @pool : Columnar::MemoryPool
        @cancellation : CancellationToken

        @rs : DB::ResultSet? = nil
        @started = false
        @exhausted = false
        @emitted = 0_i64
        @watermark_sent = false
        @closed = false

        def initialize(
          @provider,
          @schema,
          @sql,
          @params,
          @batch_size,
          @fetch,
          @pool,
          @cancellation,
        )
        end

        def next_message : StreamMessage
          if @closed || @cancellation.cancelled?
            close
            return EndOfStream.new
          end

          if @exhausted
            return finish_stream
          end

          if (f = @fetch) && @emitted >= f
            close_result_set
            @exhausted = true
            return finish_stream
          end

          begin
            rs = ensure_result_set
            max_rows = @batch_size
            if f = @fetch
              rem = (f - @emitted).to_i32
              max_rows = Math.min(max_rows, rem)
            end

            if max_rows <= 0
              close_result_set
              @exhausted = true
              return finish_stream
            end

            batch, hit_end = DbScanExec.read_next_batch(rs, @schema, max_rows, @pool, @cancellation)
            if hit_end
              close_result_set
              @exhausted = true
            end

            if b = batch
              @emitted += b.row_count
              if (f = @fetch) && @emitted >= f
                close_result_set
                @exhausted = true
              end
              return b
            end

            close_result_set
            @exhausted = true
            finish_stream
          rescue ex
            close
            raise ex
          end
        end

        def close : Nil
          return if @closed
          @closed = true
          @exhausted = true
          close_result_set
        end

        private def ensure_result_set : DB::ResultSet
          if rs = @rs
            return rs
          end
          @started = true
          rs = @provider.database.query(@sql, args: @params)
          @rs = rs
          rs
        end

        private def close_result_set : Nil
          if rs = @rs
            @rs = nil
            rs.close
          end
        end

        private def finish_stream : StreamMessage
          unless @watermark_sent
            @watermark_sent = true
            return Watermark::MAX
          end
          @closed = true
          EndOfStream.new
        end
      end

      # :nodoc:
      # Reads up to `max_rows` rows from `rs` into a single `RecordBatch`.
      # Returns `{batch, exhausted}` where `exhausted` is `true` iff `rs.move_next`
      # returned `false` (so callers never invoke `move_next` again after EOF).
      protected def self.read_next_batch(
        rs : DB::ResultSet,
        schema : Columnar::Schema,
        max_rows : Int32,
        pool : Columnar::MemoryPool,
        cancellation : CancellationToken,
      ) : {Columnar::RecordBatch?, Bool}
        return {nil, true} if cancellation.cancelled? || max_rows <= 0
        return {nil, true} unless rs.move_next

        # Zero-column projection (e.g. `SELECT COUNT(*) FROM ...`) emits row counts only.
        if schema.empty?
          row_count = 1
          exhausted = false
          while row_count < max_rows
            return {nil, true} if cancellation.cancelled?
            unless rs.move_next
              exhausted = true
              break
            end
            row_count += 1
          end
          return {Columnar::RecordBatch.new(schema, [] of Columnar::ColumnArray, row_count), exhausted}
        end

        init_cap = Math.min(max_rows, 256)
        builders = Array(ColumnBuilder).new(schema.size)
        cols = Array(Columnar::ColumnArray).new(schema.size)

        begin
          schema.fields.each do |field|
            builders << ColumnBuilder.for_type(field.data_type, init_cap, pool)
          end

          row_count = 0
          exhausted = false
          loop do
            if cancellation.cancelled?
              builders.each(&.release)
              return {nil, true}
            end

            builders.each do |builder|
              builder.append_from(rs)
            end
            row_count += 1

            break if row_count >= max_rows
            unless rs.move_next
              exhausted = true
              break
            end
          end

          builders.each do |builder|
            cols << builder.finish(pool)
          end

          {Columnar::RecordBatch.new(schema, cols, row_count), exhausted}
        rescue ex
          cols.each(&.release)
          builders.each(&.release)
          raise ex
        end
      end

      # Ownership-safe per-column builder used while streaming `DB::ResultSet` rows.
      # Guarantees idempotent `#release` on error or cancellation so zero off-GC
      # memory leaks occur.
      private abstract class ColumnBuilder
        @finished = false
        @released = false

        abstract def append_from(rs : DB::ResultSet) : Nil
        abstract def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
        abstract def release_resources : Nil

        def finish(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          arr = finish_array(pool)
          @finished = true
          arr
        end

        def release : Nil
          return if @finished || @released
          @released = true
          release_resources
        end

        def self.for_type(
          dt : Columnar::DataType,
          initial_capacity : Int32,
          pool : Columnar::MemoryPool,
        ) : ColumnBuilder
          case dt.kind
          when .int64?, .timestamp?, .duration?
            Int64ColumnBuilder.new(initial_capacity, pool, dt)
          when .int32?
            Int32ColumnBuilder.new(initial_capacity, pool, dt)
          when .int16?
            Int16ColumnBuilder.new(initial_capacity, pool, dt)
          when .int8?
            Int8ColumnBuilder.new(initial_capacity, pool, dt)
          when .uint64?
            UInt64ColumnBuilder.new(initial_capacity, pool, dt)
          when .uint32?
            UInt32ColumnBuilder.new(initial_capacity, pool, dt)
          when .uint16?
            UInt16ColumnBuilder.new(initial_capacity, pool, dt)
          when .uint8?
            UInt8ColumnBuilder.new(initial_capacity, pool, dt)
          when .float64?
            Float64ColumnBuilder.new(initial_capacity, pool, dt)
          when .float32?
            Float32ColumnBuilder.new(initial_capacity, pool, dt)
          when .boolean?
            BooleanColumnBuilder.new(initial_capacity)
          when .utf8_view?
            Utf8ColumnBuilder.new(initial_capacity, pool)
          else
            raise UnsupportedError.new("DbScanExec does not support column type #{dt}")
          end
        end
      end

      private class Int64ColumnBuilder < ColumnBuilder
        @builder : Columnar::PrimitiveArrayBuilder(Int64)

        def initialize(cap : Int32, pool : Columnar::MemoryPool, dt : Columnar::DataType)
          @builder = Columnar::PrimitiveArrayBuilder(Int64).new(cap, pool: pool, data_type: dt)
        end

        def append_from(rs : DB::ResultSet) : Nil
          case v = rs.read
          when Nil
            @builder.append_null
          when Int64
            @builder.append(v)
          when Int32, Int16, Int8, UInt8, UInt16, UInt32
            @builder.append(v.to_i64)
          when Time
            @builder.append(v.to_unix_ns.to_i64)
          when Float64, Float32
            @builder.append(v.to_i64)
          when Bool
            @builder.append(v ? 1_i64 : 0_i64)
          when String
            @builder.append(v.to_i64)
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to Int64")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end

      private class Int32ColumnBuilder < ColumnBuilder
        @builder : Columnar::PrimitiveArrayBuilder(Int32)

        def initialize(cap : Int32, pool : Columnar::MemoryPool, dt : Columnar::DataType)
          @builder = Columnar::PrimitiveArrayBuilder(Int32).new(cap, pool: pool, data_type: dt)
        end

        def append_from(rs : DB::ResultSet) : Nil
          case v = rs.read
          when Nil
            @builder.append_null
          when Int32
            @builder.append(v)
          when Int64, Int16, Int8, UInt8, UInt16
            @builder.append(v.to_i32)
          when Float64, Float32
            @builder.append(v.to_i32)
          when Bool
            @builder.append(v ? 1_i32 : 0_i32)
          when String
            @builder.append(v.to_i32)
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to Int32")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end

      private class Int16ColumnBuilder < ColumnBuilder
        @builder : Columnar::PrimitiveArrayBuilder(Int16)

        def initialize(cap : Int32, pool : Columnar::MemoryPool, dt : Columnar::DataType)
          @builder = Columnar::PrimitiveArrayBuilder(Int16).new(cap, pool: pool, data_type: dt)
        end

        def append_from(rs : DB::ResultSet) : Nil
          case v = rs.read
          when Nil
            @builder.append_null
          when Int16
            @builder.append(v)
          when Int64, Int32, Int8, UInt8
            @builder.append(v.to_i16)
          when String
            @builder.append(v.to_i16)
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to Int16")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end

      private class Int8ColumnBuilder < ColumnBuilder
        @builder : Columnar::PrimitiveArrayBuilder(Int8)

        def initialize(cap : Int32, pool : Columnar::MemoryPool, dt : Columnar::DataType)
          @builder = Columnar::PrimitiveArrayBuilder(Int8).new(cap, pool: pool, data_type: dt)
        end

        def append_from(rs : DB::ResultSet) : Nil
          case v = rs.read
          when Nil
            @builder.append_null
          when Int8
            @builder.append(v)
          when Int64, Int32, Int16
            @builder.append(v.to_i8)
          when String
            @builder.append(v.to_i8)
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to Int8")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end

      private class UInt64ColumnBuilder < ColumnBuilder
        @builder : Columnar::PrimitiveArrayBuilder(UInt64)

        def initialize(cap : Int32, pool : Columnar::MemoryPool, dt : Columnar::DataType)
          @builder = Columnar::PrimitiveArrayBuilder(UInt64).new(cap, pool: pool, data_type: dt)
        end

        def append_from(rs : DB::ResultSet) : Nil
          case v = rs.read
          when Nil
            @builder.append_null
          when Int64, Int32, Int16, Int8, UInt64, UInt32, UInt16, UInt8
            @builder.append(v.to_u64)
          when String
            @builder.append(v.to_u64)
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to UInt64")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end

      private class UInt32ColumnBuilder < ColumnBuilder
        @builder : Columnar::PrimitiveArrayBuilder(UInt32)

        def initialize(cap : Int32, pool : Columnar::MemoryPool, dt : Columnar::DataType)
          @builder = Columnar::PrimitiveArrayBuilder(UInt32).new(cap, pool: pool, data_type: dt)
        end

        def append_from(rs : DB::ResultSet) : Nil
          case v = rs.read
          when Nil
            @builder.append_null
          when Int64, Int32, Int16, Int8, UInt32, UInt16, UInt8
            @builder.append(v.to_u32)
          when String
            @builder.append(v.to_u32)
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to UInt32")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end

      private class UInt16ColumnBuilder < ColumnBuilder
        @builder : Columnar::PrimitiveArrayBuilder(UInt16)

        def initialize(cap : Int32, pool : Columnar::MemoryPool, dt : Columnar::DataType)
          @builder = Columnar::PrimitiveArrayBuilder(UInt16).new(cap, pool: pool, data_type: dt)
        end

        def append_from(rs : DB::ResultSet) : Nil
          case v = rs.read
          when Nil
            @builder.append_null
          when Int64, Int32, Int16, Int8, UInt16, UInt8
            @builder.append(v.to_u16)
          when String
            @builder.append(v.to_u16)
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to UInt16")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end

      private class UInt8ColumnBuilder < ColumnBuilder
        @builder : Columnar::PrimitiveArrayBuilder(UInt8)

        def initialize(cap : Int32, pool : Columnar::MemoryPool, dt : Columnar::DataType)
          @builder = Columnar::PrimitiveArrayBuilder(UInt8).new(cap, pool: pool, data_type: dt)
        end

        def append_from(rs : DB::ResultSet) : Nil
          case v = rs.read
          when Nil
            @builder.append_null
          when Int64, Int32, Int16, Int8, UInt8
            @builder.append(v.to_u8)
          when String
            @builder.append(v.to_u8)
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to UInt8")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end

      private class Float64ColumnBuilder < ColumnBuilder
        @builder : Columnar::PrimitiveArrayBuilder(Float64)

        def initialize(cap : Int32, pool : Columnar::MemoryPool, dt : Columnar::DataType)
          @builder = Columnar::PrimitiveArrayBuilder(Float64).new(cap, pool: pool, data_type: dt)
        end

        def append_from(rs : DB::ResultSet) : Nil
          case v = rs.read
          when Nil
            @builder.append_null
          when Float64
            @builder.append(v)
          when Float32, Int64, Int32, Int16, Int8, UInt64, UInt32, UInt16, UInt8
            @builder.append(v.to_f64)
          when ::PG::Numeric
            @builder.append(v.to_f64)
          when String
            @builder.append(v.to_f64)
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to Float64")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end

      private class Float32ColumnBuilder < ColumnBuilder
        @builder : Columnar::PrimitiveArrayBuilder(Float32)

        def initialize(cap : Int32, pool : Columnar::MemoryPool, dt : Columnar::DataType)
          @builder = Columnar::PrimitiveArrayBuilder(Float32).new(cap, pool: pool, data_type: dt)
        end

        def append_from(rs : DB::ResultSet) : Nil
          case v = rs.read
          when Nil
            @builder.append_null
          when Float32
            @builder.append(v)
          when Float64, Int64, Int32, Int16, Int8, UInt64, UInt32, UInt16, UInt8
            @builder.append(v.to_f32)
          when ::PG::Numeric
            @builder.append(v.to_f64.to_f32)
          when String
            @builder.append(v.to_f32)
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to Float32")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end

      private class BooleanColumnBuilder < ColumnBuilder
        @values : Array(Bool?)

        def initialize(cap : Int32)
          @values = Array(Bool?).new(cap)
        end

        def append_from(rs : DB::ResultSet) : Nil
          case v = rs.read
          when Nil
            @values << nil
          when Bool
            @values << v
          when Int64, Int32, Int16, Int8
            @values << (v != 0)
          when String
            low = v.strip.downcase
            if low == "true" || low == "1" || low == "t" || low == "yes"
              @values << true
            elsif low == "false" || low == "0" || low == "f" || low == "no"
              @values << false
            else
              raise CastError.new("Cannot convert DB string #{v.inspect} to Bool")
            end
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to Bool")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          Columnar::BooleanArray.from_nullable(@values, pool: pool)
        end

        def release_resources : Nil
          @values.clear
        end
      end

      private class Utf8ColumnBuilder < ColumnBuilder
        @builder : Columnar::Utf8ViewArrayBuilder

        def initialize(cap : Int32, pool : Columnar::MemoryPool)
          @builder = Columnar::Utf8ViewArrayBuilder.new(cap, pool: pool)
        end

        def append_from(rs : DB::ResultSet) : Nil
          case v = rs.read
          when Nil
            @builder.append_null
          when String
            @builder.append(v)
          when Bytes
            @builder.append_bytes(v)
          else
            @builder.append(v.to_s)
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end
    end
  end
end

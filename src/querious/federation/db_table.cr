require "db"
require "sqlite3"
require "pg"
require "querious-engine"
require "./sql_pushdown"

module Querious
  module Federation
    # Shared SQL-to-Arrow type mapping helpers for SQLite and PostgreSQL.
    module TypeMapping
      extend self

      def map_sqlite_type(raw_type : String) : Columnar::DataType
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
        elsif upper.includes?("BLOB") || upper.includes?("BINARY")
          Columnar::DataType.binary_view
        elsif upper == "DATE"
          Columnar::DataType.date32
        elsif upper.includes?("TIMESTAMP") || upper.includes?("DATETIME")
          Columnar::DataType.timestamp(Columnar::TimeUnit::Nanosecond)
        elsif upper.includes?("CHAR") || upper.includes?("CLOB") || upper.includes?("TEXT") || upper.includes?("STR")
          Columnar::DataType.utf8_view
        else
          Columnar::DataType.utf8_view
        end
      end

      def map_postgres_type(
        data_type : String,
        udt_name : String,
        numeric_precision : Int32? = nil,
        numeric_scale : Int32? = nil,
        numeric_as_float : Bool = false,
      ) : Columnar::DataType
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
        elsif dt == "double precision" || dt == "money" || udt == "float8"
          Columnar::DataType.float64
        elsif dt == "numeric" || dt == "decimal" || udt == "numeric"
          if numeric_as_float
            Columnar::DataType.float64
          else
            prec = (numeric_precision || 38).clamp(1, 38)
            sc = (numeric_scale || 10).clamp(0, prec)
            Columnar::DataType.decimal128(prec, sc)
          end
        elsif dt == "date" || udt == "date"
          Columnar::DataType.date32
        elsif dt == "bytea" || udt == "bytea"
          Columnar::DataType.binary_view
        elsif dt.starts_with?("timestamp") || udt == "timestamp" || udt == "timestamptz"
          Columnar::DataType.timestamp(Columnar::TimeUnit::Nanosecond)
        else
          Columnar::DataType.utf8_view
        end
      end
    end

    # Federated relational `TableProvider` backed by any `crystal-db` `DB::Database`
    # (SQLite3 or PostgreSQL) with projection, filter, and limit pushdown.
    class DbTableProvider
      include TableProvider

      getter remote_table : String
      getter dialect : SqlDialectKind
      getter batch_size : Int32
      getter source_id : String
      getter? numeric_as_float : Bool

      @mutex = Mutex.new
      @db : DB::Database?
      @uri : String?
      @owns_db : Bool
      @schema : Columnar::Schema?
      @closed = false
      @last_pushed_sql : String? = nil
      @last_pushed_params : Array(DB::Any) = [] of DB::Any

      def initialize(
        db_or_uri : DB::Database | String,
        @remote_table : String,
        @dialect : SqlDialectKind,
        schema : Columnar::Schema? = nil,
        @batch_size : Int32 = 8_192,
        source_id : String? = nil,
        @numeric_as_float : Bool = false,
      )
        raise ArgumentError.new("batch_size must be >= 1, got #{@batch_size}") if @batch_size < 1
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
        @schema = schema
      end

      def last_pushed_sql : String?
        @mutex.synchronize { @last_pushed_sql }
      end

      def last_pushed_params : Array(DB::Any)
        @mutex.synchronize { @last_pushed_params.dup }
      end

      def record_pushed_sql(sql : String, params : Array(DB::Any)) : Nil
        @mutex.synchronize do
          @last_pushed_sql = sql
          @last_pushed_params = params.dup
        end
      end

      # Returns the active `DB::Database`, lazily opening the URI connection if needed.
      def database : DB::Database
        @mutex.synchronize do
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
      end

      # Closes the underlying `DB::Database` if it was opened from a URI by this provider.
      # Safe to call multiple times; does not close caller-owned `DB::Database` handles.
      def close : Nil
        @mutex.synchronize do
          return if @closed
          @closed = true
          if @owns_db
            @db.try(&.close)
            @db = nil
          end
        end
      end

      # Returns the explicit schema if supplied, or auto-introspects the remote table schema.
      def schema : Columnar::Schema
        if existing = @mutex.synchronize { @schema }
          return existing
        end
        introspected = introspect_schema
        @mutex.synchronize do
          @schema ||= introspected
        end
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |expr|
          SqlPushdown.can_push?(expr, @dialect) ? FilterPushdown::Exact : FilterPushdown::Unsupported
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
        record_pushed_sql(sql, params)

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

            dt = TypeMapping.map_sqlite_type(col_type)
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
          SELECT column_name, data_type, udt_name, is_nullable, numeric_precision, numeric_scale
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
            num_prec = rs.read(Int32?)
            num_scale = rs.read(Int32?)

            dt = TypeMapping.map_postgres_type(data_type, udt_name, num_prec, num_scale, @numeric_as_float)
            fields << Columnar::Field.new(col_name, dt, nullable: is_nullable.upcase != "NO")
          end
        end

        if fields.empty?
          raise SchemaError.new("PostgreSQL table #{@remote_table.inspect} not found or has no columns")
        end
        Columnar::Schema.new(fields)
      end
    end

    # Convenience federated SQLite `TableProvider`.
    class SqliteTable < DbTableProvider
      def initialize(
        db_or_uri : DB::Database | String,
        remote_table : String,
        schema : Columnar::Schema? = nil,
        batch_size : Int32 = 8_192,
        source_id : String? = nil,
      )
        super(db_or_uri, remote_table, SqlDialectKind::Sqlite, schema, batch_size, source_id: source_id)
      end
    end

    # Convenience federated PostgreSQL `TableProvider`.
    class PostgresTable < DbTableProvider
      def initialize(
        db_or_uri : DB::Database | String,
        remote_table : String,
        schema : Columnar::Schema? = nil,
        batch_size : Int32 = 8_192,
        source_id : String? = nil,
        numeric_as_float : Bool = false,
      )
        super(
          db_or_uri,
          remote_table,
          SqlDialectKind::Postgres,
          schema,
          batch_size,
          source_id: source_id,
          numeric_as_float: numeric_as_float,
        )
      end
    end

    # Pull-based `RecordBatchStream` that executes a parameterized SQL query
    # lazily against any `DB::Database` supplier, streams off-GC `RecordBatch`es
    # on demand in `batch_size` chunks, and synchronously closes `DB::ResultSet`
    # on completion, error, or early cancellation.
    class DbResultStream < RecordBatchStream
      getter schema : Columnar::Schema

      @db_proc : Proc(DB::Database)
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
        @db_proc : Proc(DB::Database),
        @schema : Columnar::Schema,
        @sql : String,
        @params : Array(DB::Any),
        @batch_size : Int32,
        @fetch : Int64?,
        @pool : Columnar::MemoryPool,
        @cancellation : CancellationToken,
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
        rs = @db_proc.call.query(@sql, args: @params)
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

        prov = @provider
        DbResultStream.new(
          -> { prov.database },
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

      # :nodoc:
      # Reads up to `max_rows` rows from `rs` into a single `RecordBatch`.
      # Returns `{batch, exhausted}` where `exhausted` is `true` iff `rs.move_next`
      # returned `false` (so callers never invoke `move_next` again after EOF).
      def self.read_next_batch(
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
      abstract class ColumnBuilder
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

        def self.pg_numeric_to_i64(v : ::PG::Numeric) : Int64
          s = v.to_s
          if dot = s.index('.')
            s = s[0...dot]
          end
          s.empty? || s == "-" ? 0_i64 : s.to_i64
        end

        def self.pg_numeric_to_u64(v : ::PG::Numeric) : UInt64
          s = v.to_s
          if dot = s.index('.')
            s = s[0...dot]
          end
          s.empty? ? 0_u64 : s.to_u64
        end

        def self.for_type(
          dt : Columnar::DataType,
          initial_capacity : Int32,
          pool : Columnar::MemoryPool,
        ) : ColumnBuilder
          case dt.kind
          when .int64?, .timestamp?, .duration?
            Int64ColumnBuilder.new(initial_capacity, pool, dt)
          when .date32?
            Date32ColumnBuilder.new(initial_capacity, pool, dt)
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
          when .decimal128?
            Decimal128ColumnBuilder.new(initial_capacity, pool, dt)
          when .boolean?
            BooleanColumnBuilder.new(initial_capacity, pool)
          when .utf8_view?
            Utf8ColumnBuilder.new(initial_capacity, pool)
          when .binary_view?
            BinaryViewColumnBuilder.new(initial_capacity, pool)
          else
            raise UnsupportedError.new("DbScanExec does not support column type #{dt}")
          end
        end
      end

      class Int64ColumnBuilder < ColumnBuilder
        @builder : Columnar::PrimitiveArrayBuilder(Int64)
        @data_type : Columnar::DataType

        def initialize(cap : Int32, pool : Columnar::MemoryPool, @data_type : Columnar::DataType)
          @builder = Columnar::PrimitiveArrayBuilder(Int64).new(cap, pool: pool, data_type: @data_type)
        end

        def append_from(rs : DB::ResultSet) : Nil
          append_value(rs.read)
        end

        def append_value(v) : Nil
          case v
          when Nil
            @builder.append_null
          when Int64
            @builder.append(v)
          when Int32, Int16, Int8, UInt8, UInt16, UInt32
            @builder.append(v.to_i64)
          when Time
            @builder.append(time_to_unit_i64(v))
          when Time::Span
            @builder.append(span_to_unit_i64(v))
          when Float64, Float32
            @builder.append(v.to_i64)
          when ::PG::Numeric
            @builder.append(ColumnBuilder.pg_numeric_to_i64(v))
          when Bool
            @builder.append(v ? 1_i64 : 0_i64)
          when String
            if @data_type.kind.timestamp?
              @builder.append(time_to_unit_i64(parse_timestamp_string(v)))
            else
              @builder.append(v.to_i64)
            end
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

        private def time_to_unit_i64(t : Time) : Int64
          unit = @data_type.time_unit || Columnar::TimeUnit::Nanosecond
          case unit
          when .second?
            t.to_unix
          when .millisecond?
            t.to_unix_ms
          when .microsecond?
            t.to_unix * 1_000_000_i64 + (t.nanosecond // 1_000).to_i64
          else
            t.to_unix_ns.to_i64
          end
        end

        private def span_to_unit_i64(s : Time::Span) : Int64
          unit = @data_type.time_unit || Columnar::TimeUnit::Nanosecond
          case unit
          when .second?
            s.total_seconds.to_i64
          when .millisecond?
            s.total_milliseconds.to_i64
          when .microsecond?
            s.total_microseconds.to_i64
          else
            s.total_nanoseconds.to_i64
          end
        end

        private def parse_timestamp_string(raw : String) : Time
          s = raw.strip
          if t = (Time.parse_rfc3339(s) rescue nil)
            return t
          end
          if s.includes?('.')
            Time.parse_utc(s, "%Y-%m-%d %H:%M:%S.%N")
          elsif s.includes?('T')
            Time.parse_utc(s, "%Y-%m-%dT%H:%M:%S")
          elsif s.includes?(' ')
            Time.parse_utc(s, "%Y-%m-%d %H:%M:%S")
          else
            Time.parse_utc(s, "%Y-%m-%d")
          end
        end
      end

      class Date32ColumnBuilder < ColumnBuilder
        SECS_PER_DAY = 86_400_i64

        @builder : Columnar::PrimitiveArrayBuilder(Int32)

        def initialize(cap : Int32, pool : Columnar::MemoryPool, dt : Columnar::DataType)
          @builder = Columnar::PrimitiveArrayBuilder(Int32).new(cap, pool: pool, data_type: dt)
        end

        def append_from(rs : DB::ResultSet) : Nil
          append_value(rs.read)
        end

        def append_value(v) : Nil
          case v
          when Nil
            @builder.append_null
          when Int32
            @builder.append(v)
          when Int64, Int16, Int8, UInt8, UInt16
            @builder.append(v.to_i32)
          when Time
            @builder.append((v.to_unix // SECS_PER_DAY).to_i32)
          when String
            s = v.strip
            if i = s.to_i32?
              @builder.append(i)
            else
              t = (Time.parse_utc(s, "%Y-%m-%d") rescue nil) ||
                  (Time.parse_rfc3339(s) rescue nil) ||
                  Time.parse_utc(s, "%Y-%m-%d %H:%M:%S")
              @builder.append((t.to_unix // SECS_PER_DAY).to_i32)
            end
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to Date32")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end

      class Decimal128ColumnBuilder < ColumnBuilder
        @builder : Columnar::Decimal128ArrayBuilder

        def initialize(cap : Int32, pool : Columnar::MemoryPool, dt : Columnar::DataType)
          @builder = Columnar::Decimal128ArrayBuilder.new(dt, initial_capacity: cap, pool: pool)
        end

        def append_from(rs : DB::ResultSet) : Nil
          append_value(rs.read)
        end

        def append_value(v) : Nil
          case v
          when Nil
            @builder.append_null
          when ::PG::Numeric
            @builder.append_parsed(v.to_s)
          when Int128
            @builder.append(v)
          when Int64, Int32, Int16, Int8, UInt64, UInt32, UInt16, UInt8
            @builder.append_parsed(v.to_s)
          when Float64, Float32
            sc = @builder.data_type.decimal_scale.to_i32
            if sc >= 0
              @builder.append_parsed(sprintf("%.#{sc}f", v.to_f64))
            else
              @builder.append_parsed(v.to_f64.round.to_i64.to_s)
            end
          when String
            @builder.append_parsed(v)
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to Decimal128")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end

      class Int32ColumnBuilder < ColumnBuilder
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
          when ::PG::Numeric
            @builder.append(ColumnBuilder.pg_numeric_to_i64(v).to_i32)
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

      class Int16ColumnBuilder < ColumnBuilder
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
          when ::PG::Numeric
            @builder.append(ColumnBuilder.pg_numeric_to_i64(v).to_i16)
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

      class Int8ColumnBuilder < ColumnBuilder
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
          when ::PG::Numeric
            @builder.append(ColumnBuilder.pg_numeric_to_i64(v).to_i8)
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

      class UInt64ColumnBuilder < ColumnBuilder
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
          when ::PG::Numeric
            @builder.append(ColumnBuilder.pg_numeric_to_u64(v))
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

      class UInt32ColumnBuilder < ColumnBuilder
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
          when ::PG::Numeric
            @builder.append(ColumnBuilder.pg_numeric_to_u64(v).to_u32)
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

      class UInt16ColumnBuilder < ColumnBuilder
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
          when ::PG::Numeric
            @builder.append(ColumnBuilder.pg_numeric_to_u64(v).to_u16)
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

      class UInt8ColumnBuilder < ColumnBuilder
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
          when ::PG::Numeric
            @builder.append(ColumnBuilder.pg_numeric_to_u64(v).to_u8)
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

      class Float64ColumnBuilder < ColumnBuilder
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

      class Float32ColumnBuilder < ColumnBuilder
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

      # Off-GC bit-packed boolean column builder (zero GC Array(Bool?) overhead).
      class BooleanColumnBuilder < ColumnBuilder
        @builder : Columnar::BooleanArrayBuilder

        def initialize(cap : Int32, pool : Columnar::MemoryPool)
          @builder = Columnar::BooleanArrayBuilder.new(cap, pool: pool)
        end

        def append_from(rs : DB::ResultSet) : Nil
          case v = rs.read
          when Nil
            @builder.append_null
          when Bool
            @builder.append(v)
          when Int64, Int32, Int16, Int8
            @builder.append(v != 0)
          when String
            low = v.strip.downcase
            if low == "true" || low == "1" || low == "t" || low == "yes"
              @builder.append(true)
            elsif low == "false" || low == "0" || low == "f" || low == "no"
              @builder.append(false)
            else
              raise CastError.new("Cannot convert DB string #{v.inspect} to Bool")
            end
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to Bool")
          end
        end

        def finish_array(pool : Columnar::MemoryPool) : Columnar::ColumnArray
          @builder.finish
        end

        def release_resources : Nil
          @builder.release
        end
      end

      class Utf8ColumnBuilder < ColumnBuilder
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

      class BinaryViewColumnBuilder < ColumnBuilder
        @builder : Columnar::BinaryViewArrayBuilder

        def initialize(cap : Int32, pool : Columnar::MemoryPool)
          @builder = Columnar::BinaryViewArrayBuilder.new(cap, pool: pool)
        end

        def append_from(rs : DB::ResultSet) : Nil
          append_value(rs.read)
        end

        def append_value(v) : Nil
          case v
          when Nil
            @builder.append_null
          when Bytes
            @builder.append(v)
          when String
            @builder.append(v.to_slice)
          else
            raise CastError.new("Cannot convert DB value #{v.inspect} (#{v.class}) to BinaryView")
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

require "db"
require "sqlite3"
require "pg"
require "sync"
require "queryflow-engine"
require "./sql_pushdown"
require "./db_table"

module QueryFlow
  module Federation
    # Physical execution operator for a whole pushed-down federated SQL subplan
    # (aggregates, same-source joins, sorts, limits/offsets, distinct, or custom SQL).
    class FederatedPlanExec < ExecutionPlan
      # Output Arrow schema of batches produced by `#pushed_sql`.
      getter schema : Arrow::Schema
      # Target SQL dialect of `#pushed_sql`.
      getter dialect : SqlDialectKind
      # Complete pushed-down parameterized SQL query executed on the remote database.
      getter pushed_sql : String
      # Ordered bind parameters corresponding to placeholders in `#pushed_sql`.
      getter pushed_params : Array(DB::Any)
      # Maximum number of rows buffered per emitted `Arrow::RecordBatch`.
      getter batch_size : Int32
      # Optional maximum row count enforced on the stream (`nil` for unbounded).
      getter fetch : Int64?

      @db_proc : Proc(DB::Database)

      # Creates a `FederatedPlanExec` executing `pushed_sql` with `pushed_params`
      # against the `DB::Database` returned by `db_proc`.
      def initialize(
        @db_proc : Proc(DB::Database),
        @schema : Arrow::Schema,
        @dialect : SqlDialectKind,
        @pushed_sql : String,
        @pushed_params : Array(DB::Any),
        @batch_size : Int32 = 8_192,
        @fetch : Int64? = nil,
      )
      end

      # Returns `Boundedness::Bounded` because federated SQL queries terminate cleanly.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty array because `FederatedPlanExec` is a leaf execution plan node.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes partition `0` by returning a lazy `DbResultStream` for `#pushed_sql`.
      #
      # Raises `ArgumentError` if `partition != 0`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("FederatedPlanExec only has 1 partition, got #{partition}") unless partition == 0

        DbResultStream.new(
          @db_proc,
          @schema,
          @pushed_sql,
          @pushed_params,
          @batch_size,
          @fetch,
          context.memory_pool,
          context.cancellation
        )
      end

      # Formats a human-readable `EXPLAIN` description showing dialect, pushed SQL,
      # and optional fetch limit.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = [
          "FederatedPlanExec: dialect=#{@dialect}",
          "sql=#{@pushed_sql.inspect}",
        ]
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end
    end

    # Federated `TableProvider` backed by an arbitrary parameterized SQL query.
    #
    # Used both for:
    # 1. Optimizer-rewritten federated subplans (pushed-down aggregates, same-source
    #    joins, sorts, offsets, distinct) produced by `FederationOptimizerRule`.
    # 2. User-registered custom SQL query tables (`Session#register_sqlite_query`,
    #    `Session#register_postgres_query`).
    #
    # ```
    # tbl = QueryFlow::Federation::FederatedQueryTable.new(
    #   "sqlite3:///path/to/app.db",
    #   "SELECT id, total FROM orders WHERE status = ?",
    #   QueryFlow::Federation::SqlDialectKind::Sqlite,
    #   params: ["paid"] of DB::Any,
    # )
    # session = QueryFlow::Session.new
    # session.register_table("paid_orders", tbl)
    # ```
    class FederatedQueryTable
      include TableProvider

      # Base parameterized SQL query backing this table provider.
      getter sql : String
      # Ordered bind parameters for `#sql`.
      getter params : Array(DB::Any)
      # Target SQL dialect used for schema probing and outer filter wrapping.
      getter dialect : SqlDialectKind
      # Maximum number of rows buffered per emitted `Arrow::RecordBatch`.
      getter batch_size : Int32
      # Logical database source identifier for this query's remote database.
      getter source_id : String
      # Whether PostgreSQL `NUMERIC`/`DECIMAL` values map to `Float64` instead of `Decimal128`.
      getter? numeric_as_float : Bool

      @mutex = Sync::RWLock.new
      @db : DB::Database?
      @uri : String?
      @owns_db : Bool
      @source_providers : Array(DbTableProvider)
      @schema : Arrow::Schema?
      @closed = false
      @last_pushed_sql : String? = nil
      @last_pushed_params : Array(DB::Any) = [] of DB::Any

      # Creates a `FederatedQueryTable` from a custom SQL query string and DB handle/URI.
      def initialize(
        db_or_uri : DB::Database | String,
        sql : String,
        @dialect : SqlDialectKind,
        @params : Array(DB::Any) = [] of DB::Any,
        schema : Arrow::Schema? = nil,
        @batch_size : Int32 = 8_192,
        source_id : String? = nil,
        @numeric_as_float : Bool = false,
      )
        raise ArgumentError.new("batch_size must be >= 1, got #{@batch_size}") if @batch_size < 1
        @sql = sql.strip.rstrip(';').strip
        raise ArgumentError.new("FederatedQueryTable SQL cannot be empty") if @sql.empty?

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
        @source_providers = [] of DbTableProvider
        @schema = schema
      end

      # Creates a `FederatedQueryTable` wrapping an optimizer-pushed subplan over
      # one or more `DbTableProvider`s from the same remote database source.
      def self.from_subplan(
        primary_provider : DbTableProvider,
        sql : String,
        params : Array(DB::Any),
        schema : Arrow::Schema,
        source_providers : Array(DbTableProvider),
      ) : FederatedQueryTable
        tbl = allocate
        tbl.init_from_subplan(primary_provider, sql, params, schema, source_providers)
        tbl
      end

      protected def init_from_subplan(
        primary_provider : DbTableProvider,
        sql : String,
        params : Array(DB::Any),
        schema : Arrow::Schema,
        source_providers : Array(DbTableProvider),
      ) : Nil
        @mutex = Sync::RWLock.new
        @sql = sql
        @params = params
        @dialect = primary_provider.dialect
        @batch_size = primary_provider.batch_size
        @source_id = primary_provider.source_id
        @numeric_as_float = primary_provider.numeric_as_float?
        @db = nil
        @uri = nil
        @owns_db = false
        @source_providers = source_providers
        @schema = schema
        @closed = false
        @last_pushed_sql = sql
        @last_pushed_params = params.dup
      end

      # Returns the SQL query most recently produced by `#scan` (or the rewritten subplan SQL).
      def last_pushed_sql : String?
        @mutex.read { @last_pushed_sql }
      end

      # Returns a copy of the bind parameters corresponding to `#last_pushed_sql`.
      def last_pushed_params : Array(DB::Any)
        @mutex.read { @last_pushed_params.dup }
      end

      # Returns the underlying `DbTableProvider`s folded into this subplan (empty for standalone custom queries).
      def source_providers : Array(DbTableProvider)
        @source_providers
      end

      # Returns the active `DB::Database`, delegating to the first source provider
      # for rewritten subplans or lazily opening the URI for standalone queries.
      def database : DB::Database
        unless @source_providers.empty?
          return @source_providers[0].database
        end
        @mutex.read do
          raise QueryFlow::Error.new("FederatedQueryTable has been closed") if @closed
          if db = @db
            return db
          end
        end
        @mutex.write do
          raise QueryFlow::Error.new("FederatedQueryTable has been closed") if @closed
          if db = @db
            db
          else
            uri = @uri || raise QueryFlow::Error.new("FederatedQueryTable has neither a DB::Database nor a URI")
            opened = DB.open(uri)
            @db = opened
            opened
          end
        end
      end

      # Closes the underlying `DB::Database` if it was opened from a URI by this provider.
      # Safe to call multiple times; does not close caller-owned handles or source providers.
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

      def schema : Arrow::Schema
        if existing = @mutex.read { @schema }
          return existing
        end
        inferred = infer_query_schema
        @mutex.write do
          @schema ||= inferred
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

      # Builds a `FederatedPlanExec` for this query, wrapping `#sql` in a derived
      # table when outer `projection`, `filters`, or `fetch` must be pushed down.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        full_schema = self.schema
        identity_proj = projection.nil? || (projection.size == full_schema.size && projection.each_with_index.all? { |c, i| c == i })

        if identity_proj && filters.empty? && fetch.nil?
          record_pushed(@sql, @params)
          return FederatedPlanExec.new(
            -> { self.database },
            full_schema,
            @dialect,
            @sql,
            @params,
            @batch_size,
            nil
          )
        end

        out_schema = if proj = projection
                       full_schema.project(proj)
                     else
                       full_schema
                     end

        # Build wrapped query using SqlFragment so parameter numbering stays exact
        # across both inner custom SQL params and outer filter params.
        inner_frag = fragment_from_sql(@sql, @params, @dialect)
        select_list = if out_schema.empty?
                        "1"
                      else
                        out_schema.column_names.map { |c| SqlPushdown.quote_identifier(c, @dialect) }.join(", ")
                      end

        sub_alias = SqlPushdown.quote_identifier("_fed_q", @dialect)
        query_frag = SqlFragment.raw("SELECT #{select_list} FROM (") + inner_frag + ") AS #{sub_alias}"

        fully_pushed = true
        filter_frags = [] of SqlFragment
        filters.each do |filter|
          filter.split_conjuncts.each do |conj|
            if f = SqlPushdown.translate_expr_fragment(conj, @dialect)
              filter_frags << f
            else
              fully_pushed = false
            end
          end
        end

        unless filter_frags.empty?
          query_frag = query_frag + " WHERE " + SqlFragment.join(filter_frags, " AND ")
        end

        if f = fetch
          if fully_pushed
            query_frag = query_frag + " LIMIT #{Math.max(f, 0_i64)}"
          end
        end

        final_sql, final_params = query_frag.render(@dialect)
        record_pushed(final_sql, final_params)

        FederatedPlanExec.new(
          -> { self.database },
          out_schema,
          @dialect,
          final_sql,
          final_params,
          @batch_size,
          fully_pushed ? fetch : nil
        )
      end

      private def record_pushed(sql : String, params : Array(DB::Any)) : Nil
        @mutex.write do
          @last_pushed_sql = sql
          @last_pushed_params = params.dup
        end
        @source_providers.each do |prov|
          prov.record_pushed_sql(sql, params)
        end
      end

      # Reconstructs a `SqlFragment` from raw SQL + params so outer filters can be
      # safely appended with sequential `$1, $2, ...` numbering on Postgres.
      private def fragment_from_sql(sql : String, params : Array(DB::Any), dialect : SqlDialectKind) : SqlFragment
        return SqlFragment.raw(sql) if params.empty?

        chunks = [] of String
        if dialect.postgres?
          # Replace $1, $2, ... placeholders with split points in order
          ordered_params = [] of DB::Any
          buf = String::Builder.new
          i = 0
          in_single = false
          in_double = false
          while i < sql.bytesize
            ch = sql.byte_at(i).chr
            if ch == '\'' && !in_double
              in_single = !in_single
              buf << ch
              i += 1
            elsif ch == '"' && !in_single
              in_double = !in_double
              buf << ch
              i += 1
            elsif ch == '$' && !in_single && !in_double && i + 1 < sql.bytesize && sql.byte_at(i + 1).chr.ascii_number?
              j = i + 1
              while j < sql.bytesize && sql.byte_at(j).chr.ascii_number?
                j += 1
              end
              idx = sql.byte_slice(i + 1, j - i - 1).to_i - 1
              if idx >= 0 && idx < params.size
                chunks << buf.to_s
                buf = String::Builder.new
                ordered_params << params[idx]
                i = j
              else
                buf << ch
                i += 1
              end
            else
              buf << ch
              i += 1
            end
          end
          chunks << buf.to_s
          SqlFragment.new(chunks, ordered_params)
        else
          # Split on unquoted `?` placeholders
          buf = String::Builder.new
          i = 0
          in_single = false
          in_double = false
          p_idx = 0
          while i < sql.bytesize
            ch = sql.byte_at(i).chr
            if ch == '\'' && !in_double
              in_single = !in_single
              buf << ch
            elsif ch == '"' && !in_single
              in_double = !in_double
              buf << ch
            elsif ch == '?' && !in_single && !in_double && p_idx < params.size
              chunks << buf.to_s
              buf = String::Builder.new
              p_idx += 1
            else
              buf << ch
            end
            i += 1
          end
          chunks << buf.to_s
          SqlFragment.new(chunks, params[0...p_idx])
        end
      end

      private def infer_query_schema : Arrow::Schema
        sub_alias = SqlPushdown.quote_identifier("_q_infer", @dialect)
        limit = @dialect.sqlite? ? 1 : 0
        probe_sql = "SELECT * FROM (#{@sql}) AS #{sub_alias} LIMIT #{limit}"

        fields = [] of Arrow::Field
        database.query(probe_sql, args: @params) do |rs|
          col_count = rs.column_count
          if col_count == 0
            raise SchemaError.new("Federated SQL query returned 0 columns")
          end

          col_names = Array(String).new(col_count) { |i| rs.column_name(i) }
          col_types = Array(Arrow::DataType).new(col_count, Arrow::DataType.utf8_view)

          if rs.is_a?(::PG::ResultSet)
            col_count.times do |i|
              col_types[i] = map_crystal_type(rs.column_type(i))
            end
          elsif rs.move_next
            col_count.times do |i|
              val = rs.read
              col_types[i] = infer_value_type(val)
            end
          end

          col_count.times do |i|
            fields << Arrow::Field.new(col_names[i], col_types[i], nullable: true)
          end
        end

        Arrow::Schema.new(fields)
      end

      private def infer_value_type(val) : Arrow::DataType
        case val
        when Bool          then Arrow::DataType.boolean
        when Int32         then Arrow::DataType.int32
        when Int64         then Arrow::DataType.int64
        when Float32       then Arrow::DataType.float32
        when Float64       then Arrow::DataType.float64
        when Bytes         then Arrow::DataType.binary_view
        when Time          then Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)
        when ::PG::Numeric then @numeric_as_float ? Arrow::DataType.float64 : Arrow::DataType.decimal128(38, 10)
        else                    Arrow::DataType.utf8_view
        end
      end

      private def map_crystal_type(klass) : Arrow::DataType
        if klass == Bool
          Arrow::DataType.boolean
        elsif klass == Int16 || klass == Int32
          Arrow::DataType.int32
        elsif klass == Int64
          Arrow::DataType.int64
        elsif klass == Float32
          Arrow::DataType.float32
        elsif klass == Float64
          Arrow::DataType.float64
        elsif klass == Bytes
          Arrow::DataType.binary_view
        elsif klass == Time
          Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)
        elsif klass == ::PG::Numeric
          @numeric_as_float ? Arrow::DataType.float64 : Arrow::DataType.decimal128(38, 10)
        else
          Arrow::DataType.utf8_view
        end
      end
    end

    # Optimizer-level subplan federation rewriter (`datafusion-federation` model).
    #
    # Inspects a `LogicalPlan` tree and collapses whole subtrees whose leaf tables
    # all belong to the **same remote database instance** (`source_id`) into a single
    # remote SQL query executed via `FederatedQueryTable` / `FederatedPlanExec`.
    #
    # Supports:
    # - Aggregate pushdown: `GROUP BY`, `COUNT(*)`, `COUNT(x)`, `COUNT(DISTINCT x)`,
    #   `SUM`, `MIN`, `MAX`, `AVG`, `HAVING`
    # - Same-source Join pushdown: `INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`
    # - Sort & Limit/Offset pushdown: `ORDER BY ... [ASC|DESC] [NULLS FIRST|LAST] LIMIT N OFFSET M`
    # - Distinct pushdown: `SELECT DISTINCT ...`
    # - Computed projections (`CAST`, `CASE`, arithmetic, pushable scalar UDFs)
    # - Automatic graceful fallback to QueryFlow whenever any operator, expression,
    #   or cross-source join cannot be safely pushed down.
    #
    # ```
    # rewriter = QueryFlow::Federation::FederationRewriter.new
    # federated_plan = rewriter.rewrite(logical_plan)
    # ```
    class FederationRewriter
      # Aggregate functions that can be pushed down directly into remote SQL `SELECT` clauses.
      SUPPORTED_AGG_FUNCS = {
        AggregateFunc::CountAll,
        AggregateFunc::Count,
        AggregateFunc::CountDistinct,
        AggregateFunc::Sum,
        AggregateFunc::Min,
        AggregateFunc::Max,
        AggregateFunc::Avg,
      }

      # Structured representation of a composable SQL `SELECT` block.
      private class SelectBlock
        property from : SqlFragment
        property from_is_bare_table : Bool
        property bare_table_name : String?
        property select_items : Array({SqlFragment, String})
        property column_map : Hash(String, SqlFragment)
        property where_clauses : Array(SqlFragment)
        property group_by : Array(SqlFragment)
        property having_clauses : Array(SqlFragment)
        property order_by : Array({SqlFragment, Bool, Bool}) # {expr, asc, nulls_first}
        property? distinct : Bool
        property? is_aggregate : Bool
        property? has_joins : Bool
        property? has_computed_select : Bool
        property limit : Int64?
        property offset : Int64?

        def initialize(
          @from : SqlFragment,
          @select_items : Array({SqlFragment, String}),
          @column_map : Hash(String, SqlFragment),
          @from_is_bare_table : Bool = false,
          @bare_table_name : String? = nil,
          @where_clauses : Array(SqlFragment) = [] of SqlFragment,
          @group_by : Array(SqlFragment) = [] of SqlFragment,
          @having_clauses : Array(SqlFragment) = [] of SqlFragment,
          @order_by : Array({SqlFragment, Bool, Bool}) = [] of {SqlFragment, Bool, Bool},
          @distinct : Bool = false,
          @is_aggregate : Bool = false,
          @has_joins : Bool = false,
          @has_computed_select : Bool = false,
          @limit : Int64? = nil,
          @offset : Int64? = nil,
        )
        end

        def simple_bare_table? : Bool
          @from_is_bare_table &&
            !@bare_table_name.nil? &&
            @where_clauses.empty? &&
            @group_by.empty? &&
            @having_clauses.empty? &&
            @order_by.empty? &&
            !@distinct &&
            !@is_aggregate &&
            !@has_joins &&
            !@has_computed_select &&
            @limit.nil? &&
            @offset.nil?
        end

        def to_fragment(dialect : SqlDialectKind) : SqlFragment
          frag = SqlFragment.raw(@distinct ? "SELECT DISTINCT " : "SELECT ")

          if @select_items.empty?
            frag = frag + "1"
          else
            proj_frags = @select_items.map do |expr_f, out_name|
              expr_f + " AS #{SqlPushdown.quote_identifier(out_name, dialect)}"
            end
            frag = frag + SqlFragment.join(proj_frags, ", ")
          end

          frag = frag + " FROM " + @from

          unless @where_clauses.empty?
            frag = frag + " WHERE " + SqlFragment.join(@where_clauses, " AND ")
          end

          unless @group_by.empty?
            frag = frag + " GROUP BY " + SqlFragment.join(@group_by, ", ")
          end

          unless @having_clauses.empty?
            frag = frag + " HAVING " + SqlFragment.join(@having_clauses, " AND ")
          end

          unless @order_by.empty?
            order_frags = @order_by.map do |expr_f, asc, nulls_first|
              dir = asc ? "ASC" : "DESC"
              case dialect
              when .my_sql?
                # MySQL lacks `NULLS FIRST` / `NULLS LAST`; default MySQL puts NULLs first on ASC, last on DESC.
                mysql_default_nulls_first = asc
                if nulls_first == mysql_default_nulls_first
                  expr_f + " #{dir}"
                else
                  null_ord = nulls_first ? "DESC" : "ASC"
                  expr_f.wrap("(", " IS NULL) #{null_ord}, ") + expr_f + " #{dir}"
                end
              else
                nulls = nulls_first ? "NULLS FIRST" : "NULLS LAST"
                expr_f + " #{dir} #{nulls}"
              end
            end
            frag = frag + " ORDER BY " + SqlFragment.join(order_frags, ", ")
          end

          lim = @limit
          off = @offset
          if lim && off && off > 0
            frag = frag + " LIMIT #{Math.max(lim, 0_i64)} OFFSET #{off}"
          elsif lim
            frag = frag + " LIMIT #{Math.max(lim, 0_i64)}"
          elsif off && off > 0
            case dialect
            when .sqlite?
              frag = frag + " LIMIT -1 OFFSET #{off}"
            when .my_sql?
              frag = frag + " LIMIT 18446744073709551615 OFFSET #{off}"
            else
              frag = frag + " OFFSET #{off}"
            end
          end

          frag
        end
      end

      # Annotated federated candidate for a `LogicalPlan` subtree.
      private class Candidate
        getter source_id : String
        getter dialect : SqlDialectKind
        getter primary_provider : DbTableProvider
        getter providers : Array(DbTableProvider)
        getter schema : Arrow::Schema
        getter block : SelectBlock
        property? has_federated_op : Bool

        def initialize(
          @source_id : String,
          @dialect : SqlDialectKind,
          @primary_provider : DbTableProvider,
          @providers : Array(DbTableProvider),
          @schema : Arrow::Schema,
          @block : SelectBlock,
          @has_federated_op : Bool = false,
        )
        end

        def materialize : Plan::TableScan
          sql, params = @block.to_fragment(@dialect).render(@dialect)
          fed_table = FederatedQueryTable.from_subplan(
            @primary_provider,
            sql,
            params,
            @schema,
            @providers
          )
          Plan::TableScan.new("federated_query", fed_table)
        end
      end

      @alias_counter = 0

      # Rewrites `plan`, collapsing every maximal same-source pushable subtree
      # into a single `Plan::TableScan` backed by `FederatedQueryTable`.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        @alias_counter = 0
        cand, rewritten = try_federate(plan)
        if cand && cand.has_federated_op?
          cand.materialize
        else
          rewritten
        end
      end

      private def next_alias : String
        @alias_counter += 1
        "_t#{@alias_counter}"
      end

      # Returns `{Candidate?, LogicalPlan}`:
      # - If the subtree rooted at `plan` is eligible for federation as a single
      #   remote SQL query, returns `{candidate, plan}` so its parent can continue
      #   folding more operators into the same query.
      # - If the node itself cannot be pushed down, materializes any eligible child
      #   subtrees and returns `{nil, updated_plan}` for seamless hybrid execution!
      private def try_federate(plan : LogicalPlan) : {Candidate?, LogicalPlan}
        case plan
        when Plan::TableScan
          try_table_scan(plan)
        when Plan::Filter
          try_filter(plan)
        when Plan::Projection
          try_projection(plan)
        when Plan::Aggregate
          try_aggregate(plan)
        when Plan::Join
          try_join(plan)
        when Plan::CrossJoin
          try_cross_join(plan)
        when Plan::Sort
          try_sort(plan)
        when Plan::Limit
          try_limit(plan)
        when Plan::Distinct
          try_distinct(plan)
        else
          # Unpushable operator (Window, Unnest, WatermarkAssign, SetOp, EmptyRelation, etc.)
          # Still rewrite its children so federated subplans beneath it get pushed!
          rewritten = OptimizerRules.rewrite_children(plan) do |child|
            child_cand, child_plan = try_federate(child)
            if child_cand && child_cand.has_federated_op?
              child_cand.materialize
            else
              child_plan
            end
          end
          {nil, rewritten}
        end
      end

      private def try_table_scan(plan : Plan::TableScan) : {Candidate?, LogicalPlan}
        prov = plan.provider
        return {nil, plan} unless prov.is_a?(DbTableProvider)

        dialect = prov.dialect
        return {nil, plan} unless plan.filters.all? { |f| SqlPushdown.can_push?(f, dialect) }

        # Build SelectBlock for this remote table scan
        col_names = plan.schema.column_names
        col_map = Hash(String, SqlFragment).new(initial_capacity: col_names.size)
        select_items = Array({SqlFragment, String}).new(col_names.size)
        col_names.each do |c|
          cf = SqlFragment.raw(SqlPushdown.quote_identifier(c, dialect))
          col_map[c] = cf
          select_items << {cf, c}
        end

        where_clauses = translate_filter_list(plan.filters, dialect, nil)
        return {nil, plan} unless where_clauses

        block = SelectBlock.new(
          from: SqlFragment.raw(SqlPushdown.quote_table(prov.remote_table, dialect)),
          select_items: select_items,
          column_map: col_map,
          from_is_bare_table: true,
          bare_table_name: prov.remote_table,
          where_clauses: where_clauses,
          limit: plan.fetch,
        )

        cand = Candidate.new(
          source_id: prov.source_id,
          dialect: dialect,
          primary_provider: prov,
          providers: [prov] of DbTableProvider,
          schema: plan.schema,
          block: block,
          has_federated_op: false,
        )
        {cand, plan}
      end

      private def try_filter(plan : Plan::Filter) : {Candidate?, LogicalPlan}
        child_cand, child_plan = try_federate(plan.input)
        unless child_cand
          return {nil, rebuild_single_child(plan, child_plan)}
        end

        dialect = child_cand.dialect
        block = child_cand.block

        # If child has DISTINCT, LIMIT, or OFFSET, wrap in a subquery before filtering
        if block.distinct? || !block.limit.nil? || !block.offset.nil?
          block = wrap_in_subquery(block, dialect)
        end

        pred_frags = translate_filter_list([plan.predicate], dialect, block.column_map)
        unless pred_frags
          # Filter predicate not pushable -> materialize child if federated and keep residual Filter!
          mat_child = child_cand.has_federated_op? ? child_cand.materialize : child_plan
          return {nil, rebuild_single_child(plan, mat_child)}
        end

        if block.is_aggregate?
          # Post-aggregation Filter -> HAVING clause!
          pred_frags.each { |pf| block.having_clauses << pf }
        else
          pred_frags.each { |pf| block.where_clauses << pf }
        end

        new_cand = Candidate.new(
          source_id: child_cand.source_id,
          dialect: dialect,
          primary_provider: child_cand.primary_provider,
          providers: child_cand.providers,
          schema: plan.schema,
          block: block,
          has_federated_op: child_cand.has_federated_op? || block.is_aggregate?,
        )
        {new_cand, plan}
      end

      private def try_projection(plan : Plan::Projection) : {Candidate?, LogicalPlan}
        child_cand, child_plan = try_federate(plan.input)
        unless child_cand
          return {nil, rebuild_single_child(plan, child_plan)}
        end

        dialect = child_cand.dialect
        block = child_cand.block

        # If child has DISTINCT, LIMIT, OFFSET, or ORDER BY on a non-projected expression, wrap in subquery
        if block.distinct? || !block.limit.nil? || !block.offset.nil? || !block.order_by.empty?
          block = wrap_in_subquery(block, dialect)
        end

        new_select_items = Array({SqlFragment, String}).new(plan.exprs.size)
        new_col_map = Hash(String, SqlFragment).new(initial_capacity: plan.exprs.size)
        is_pure_passthrough = true

        plan.exprs.each_with_index do |expr, idx|
          out_name = plan.schema[idx].name
          unless expr.is_a?(ColumnExpr) && expr.name == out_name
            is_pure_passthrough = false
          end

          frag = SqlPushdown.translate_expr_fragment(expr, dialect, block.column_map)
          unless frag
            mat_child = child_cand.has_federated_op? ? child_cand.materialize : child_plan
            return {nil, rebuild_single_child(plan, mat_child)}
          end

          new_select_items << {frag, out_name}
          new_col_map[out_name] = frag
        end

        block.select_items = new_select_items
        block.column_map = new_col_map
        block.has_computed_select = true unless is_pure_passthrough

        new_cand = Candidate.new(
          source_id: child_cand.source_id,
          dialect: dialect,
          primary_provider: child_cand.primary_provider,
          providers: child_cand.providers,
          schema: plan.schema,
          block: block,
          has_federated_op: child_cand.has_federated_op? || !is_pure_passthrough,
        )
        {new_cand, plan}
      end

      private def try_aggregate(plan : Plan::Aggregate) : {Candidate?, LogicalPlan}
        child_cand, child_plan = try_federate(plan.input)

        # Do not push windowed or streaming (EMIT CHANGES / ON WATERMARK) aggregations
        if !child_cand || !plan.window.nil? || !plan.emit_mode.final?
          mat_child = (child_cand && child_cand.has_federated_op?) ? child_cand.materialize : child_plan
          return {nil, rebuild_single_child(plan, mat_child)}
        end

        dialect = child_cand.dialect
        block = child_cand.block

        # If child already has aggregation, distinct, limit, offset, or order_by, wrap it as a derived table
        if block.is_aggregate? || block.distinct? || !block.limit.nil? || !block.offset.nil? || !block.order_by.empty?
          block = wrap_in_subquery(block, dialect)
        end

        group_frags = Array(SqlFragment).new(plan.group_exprs.size)
        new_select_items = Array({SqlFragment, String}).new(plan.group_exprs.size + plan.aggr_exprs.size)
        new_col_map = Hash(String, SqlFragment).new(initial_capacity: plan.schema.size)

        plan.group_exprs.each_with_index do |g_expr, idx|
          gf = SqlPushdown.translate_expr_fragment(g_expr, dialect, block.column_map)
          unless gf
            mat_child = child_cand.has_federated_op? ? child_cand.materialize : child_plan
            return {nil, rebuild_single_child(plan, mat_child)}
          end
          out_name = plan.schema[idx].name
          group_frags << gf
          new_select_items << {gf, out_name}
          new_col_map[out_name] = gf
        end

        agg_offset = plan.group_exprs.size
        plan.aggr_exprs.each_with_index do |a_expr, idx|
          af = translate_aggregate_fragment(a_expr, dialect, block.column_map)
          unless af
            mat_child = child_cand.has_federated_op? ? child_cand.materialize : child_plan
            return {nil, rebuild_single_child(plan, mat_child)}
          end
          out_name = plan.schema[agg_offset + idx].name
          new_select_items << {af, out_name}
          new_col_map[out_name] = af
        end

        block.group_by = group_frags
        block.select_items = new_select_items
        block.column_map = new_col_map
        block.is_aggregate = true

        new_cand = Candidate.new(
          source_id: child_cand.source_id,
          dialect: dialect,
          primary_provider: child_cand.primary_provider,
          providers: child_cand.providers,
          schema: plan.schema,
          block: block,
          has_federated_op: true,
        )
        {new_cand, plan}
      end

      private def try_join(plan : Plan::Join) : {Candidate?, LogicalPlan}
        left_cand, left_plan = try_federate(plan.left)
        right_cand, right_plan = try_federate(plan.right)

        join_sql = case plan.join_type
                   when .inner? then "INNER JOIN"
                   when .left?  then "LEFT JOIN"
                   when .right? then "RIGHT JOIN"
                   when .full?  then "FULL OUTER JOIN"
                   else              nil
                   end

        # Require same remote DB source_id, supported join type, and only equality predicates
        unless left_cand && right_cand && join_sql && plan.interval.nil? && plan.filter.nil? && left_cand.source_id == right_cand.source_id
          mat_left = (left_cand && left_cand.has_federated_op?) ? left_cand.materialize : left_plan
          mat_right = (right_cand && right_cand.has_federated_op?) ? right_cand.materialize : right_plan
          return {nil, rebuild_binary_child(plan, mat_left, mat_right)}
        end

        dialect = left_cand.dialect
        left_alias = next_alias
        right_alias = next_alias

        left_from = side_to_from_fragment(left_cand.block, left_alias, dialect)
        right_from = side_to_from_fragment(right_cand.block, right_alias, dialect)

        q_la = SqlPushdown.quote_identifier(left_alias, dialect)
        q_ra = SqlPushdown.quote_identifier(right_alias, dialect)

        on_parts = plan.on.map do |lk, rk|
          SqlFragment.raw(
            "#{q_la}.#{SqlPushdown.quote_identifier(lk, dialect)} = #{q_ra}.#{SqlPushdown.quote_identifier(rk, dialect)}"
          )
        end

        from_frag = left_from + " #{join_sql} " + right_from + " ON " + SqlFragment.join(on_parts, " AND ")

        select_items = Array({SqlFragment, String}).new(plan.schema.size)
        col_map = Hash(String, SqlFragment).new(initial_capacity: plan.schema.size)

        plan.left.schema.fields.each do |lf|
          cf = SqlFragment.raw("#{q_la}.#{SqlPushdown.quote_identifier(lf.name, dialect)}")
          select_items << {cf, lf.name}
          col_map[lf.name] = cf
        end

        plan.right.schema.fields.each_with_index do |rf, i|
          out_name = plan.right_output_names[i]
          cf = SqlFragment.raw("#{q_ra}.#{SqlPushdown.quote_identifier(rf.name, dialect)}")
          select_items << {cf, out_name}
          col_map[out_name] = cf
        end

        block = SelectBlock.new(
          from: from_frag,
          select_items: select_items,
          column_map: col_map,
          has_joins: true,
        )

        merged_providers = (left_cand.providers + right_cand.providers).uniq!
        new_cand = Candidate.new(
          source_id: left_cand.source_id,
          dialect: dialect,
          primary_provider: left_cand.primary_provider,
          providers: merged_providers,
          schema: plan.schema,
          block: block,
          has_federated_op: true,
        )
        {new_cand, plan}
      end

      private def try_cross_join(plan : Plan::CrossJoin) : {Candidate?, LogicalPlan}
        left_cand, left_plan = try_federate(plan.left)
        right_cand, right_plan = try_federate(plan.right)

        unless left_cand && right_cand && left_cand.source_id == right_cand.source_id
          mat_left = (left_cand && left_cand.has_federated_op?) ? left_cand.materialize : left_plan
          mat_right = (right_cand && right_cand.has_federated_op?) ? right_cand.materialize : right_plan
          return {nil, rebuild_binary_child(plan, mat_left, mat_right)}
        end

        dialect = left_cand.dialect
        left_alias = next_alias
        right_alias = next_alias

        left_from = side_to_from_fragment(left_cand.block, left_alias, dialect)
        right_from = side_to_from_fragment(right_cand.block, right_alias, dialect)

        q_la = SqlPushdown.quote_identifier(left_alias, dialect)
        q_ra = SqlPushdown.quote_identifier(right_alias, dialect)

        from_frag = left_from + " CROSS JOIN " + right_from

        select_items = Array({SqlFragment, String}).new(plan.schema.size)
        col_map = Hash(String, SqlFragment).new(initial_capacity: plan.schema.size)

        plan.left.schema.fields.each do |lf|
          cf = SqlFragment.raw("#{q_la}.#{SqlPushdown.quote_identifier(lf.name, dialect)}")
          select_items << {cf, lf.name}
          col_map[lf.name] = cf
        end

        plan.right.schema.fields.each_with_index do |rf, i|
          out_name = plan.right_output_names[i]
          cf = SqlFragment.raw("#{q_ra}.#{SqlPushdown.quote_identifier(rf.name, dialect)}")
          select_items << {cf, out_name}
          col_map[out_name] = cf
        end

        block = SelectBlock.new(
          from: from_frag,
          select_items: select_items,
          column_map: col_map,
          has_joins: true,
        )

        merged_providers = (left_cand.providers + right_cand.providers).uniq!
        new_cand = Candidate.new(
          source_id: left_cand.source_id,
          dialect: dialect,
          primary_provider: left_cand.primary_provider,
          providers: merged_providers,
          schema: plan.schema,
          block: block,
          has_federated_op: true,
        )
        {new_cand, plan}
      end

      private def try_sort(plan : Plan::Sort) : {Candidate?, LogicalPlan}
        child_cand, child_plan = try_federate(plan.input)
        unless child_cand
          return {nil, rebuild_single_child(plan, child_plan)}
        end

        dialect = child_cand.dialect
        block = child_cand.block

        # If child already has LIMIT or OFFSET, wrap in a subquery so sorting happens on the limited rows
        if !block.limit.nil? || !block.offset.nil?
          block = wrap_in_subquery(block, dialect)
        end

        order_items = Array({SqlFragment, Bool, Bool}).new(plan.exprs.size)
        plan.exprs.each do |se|
          ef = SqlPushdown.translate_expr_fragment(se.expr, dialect, block.column_map)
          unless ef
            mat_child = child_cand.has_federated_op? ? child_cand.materialize : child_plan
            return {nil, rebuild_single_child(plan, mat_child)}
          end
          order_items << {ef, se.asc?, se.nulls_first?}
        end

        block.order_by = order_items

        new_cand = Candidate.new(
          source_id: child_cand.source_id,
          dialect: dialect,
          primary_provider: child_cand.primary_provider,
          providers: child_cand.providers,
          schema: plan.schema,
          block: block,
          has_federated_op: true,
        )
        {new_cand, plan}
      end

      private def try_limit(plan : Plan::Limit) : {Candidate?, LogicalPlan}
        child_cand, child_plan = try_federate(plan.input)
        unless child_cand
          return {nil, rebuild_single_child(plan, child_plan)}
        end

        dialect = child_cand.dialect
        block = child_cand.block

        # If child already has a limit or offset, wrap in a subquery before applying outer limit/offset
        if !block.limit.nil? || !block.offset.nil?
          block = wrap_in_subquery(block, dialect)
        end

        block.limit = plan.fetch
        block.offset = plan.skip > 0 ? plan.skip : nil

        needs_federated = child_cand.has_federated_op? || plan.skip > 0
        new_cand = Candidate.new(
          source_id: child_cand.source_id,
          dialect: dialect,
          primary_provider: child_cand.primary_provider,
          providers: child_cand.providers,
          schema: plan.schema,
          block: block,
          has_federated_op: needs_federated,
        )
        {new_cand, plan}
      end

      private def try_distinct(plan : Plan::Distinct) : {Candidate?, LogicalPlan}
        child_cand, child_plan = try_federate(plan.input)
        unless child_cand
          return {nil, rebuild_single_child(plan, child_plan)}
        end

        dialect = child_cand.dialect
        block = child_cand.block

        if !block.limit.nil? || !block.offset.nil?
          block = wrap_in_subquery(block, dialect)
        end

        block.distinct = true

        new_cand = Candidate.new(
          source_id: child_cand.source_id,
          dialect: dialect,
          primary_provider: child_cand.primary_provider,
          providers: child_cand.providers,
          schema: plan.schema,
          block: block,
          has_federated_op: true,
        )
        {new_cand, plan}
      end

      private def side_to_from_fragment(block : SelectBlock, alias_name : String, dialect : SqlDialectKind) : SqlFragment
        q_alias = SqlPushdown.quote_identifier(alias_name, dialect)
        if block.simple_bare_table?
          table_name = block.bare_table_name.not_nil!
          SqlFragment.raw("#{SqlPushdown.quote_table(table_name, dialect)} AS #{q_alias}")
        else
          block.to_fragment(dialect).wrap("(", ") AS #{q_alias}")
        end
      end

      private def wrap_in_subquery(inner : SelectBlock, dialect : SqlDialectKind) : SelectBlock
        sub_alias = next_alias
        q_sub = SqlPushdown.quote_identifier(sub_alias, dialect)
        from_frag = inner.to_fragment(dialect).wrap("(", ") AS #{q_sub}")

        select_items = Array({SqlFragment, String}).new(inner.select_items.size)
        col_map = Hash(String, SqlFragment).new(initial_capacity: inner.select_items.size)
        inner.select_items.each do |_, out_name|
          cf = SqlFragment.raw("#{q_sub}.#{SqlPushdown.quote_identifier(out_name, dialect)}")
          select_items << {cf, out_name}
          col_map[out_name] = cf
        end

        SelectBlock.new(
          from: from_frag,
          select_items: select_items,
          column_map: col_map,
        )
      end

      private def translate_aggregate_fragment(
        expr : LogicalExpr,
        dialect : SqlDialectKind,
        column_map : Hash(String, SqlFragment),
      ) : SqlFragment?
        unwrapped = expr.is_a?(AliasExpr) ? expr.expr : expr
        return nil unless unwrapped.is_a?(AggregateExpr)
        return nil unless SUPPORTED_AGG_FUNCS.includes?(unwrapped.func)

        case unwrapped.func
        when .count_all?
          SqlFragment.raw("COUNT(*)")
        when .count_distinct?
          arg = unwrapped.expr
          return nil unless arg
          af = SqlPushdown.translate_expr_fragment(arg, dialect, column_map)
          return nil unless af
          af.wrap("COUNT(DISTINCT ", ")")
        else
          arg = unwrapped.expr
          return nil unless arg
          af = SqlPushdown.translate_expr_fragment(arg, dialect, column_map)
          return nil unless af
          af.wrap("#{unwrapped.func.sql_name}(", ")")
        end
      end

      private def translate_filter_list(
        filters : Array(LogicalExpr),
        dialect : SqlDialectKind,
        column_map : Hash(String, SqlFragment)?,
      ) : Array(SqlFragment)?
        conjuncts = [] of LogicalExpr
        filters.each { |f| f.split_conjuncts.each { |c| conjuncts << c } }

        out = [] of SqlFragment
        i = 0
        while i < conjuncts.size
          # Collapse adjacent `(x >= lo)` + `(x <= hi)` into `(x BETWEEN lo AND hi)`
          if i + 1 < conjuncts.size
            c1 = conjuncts[i]
            c2 = conjuncts[i + 1]
            if c1.is_a?(BinaryExpr) && c2.is_a?(BinaryExpr) && c1.left == c2.left
              if c1.op.gte? && c2.op.lte?
                tf = SqlPushdown.translate_expr_fragment(c1.left, dialect, column_map)
                lf = SqlPushdown.translate_expr_fragment(c1.right, dialect, column_map)
                hf = SqlPushdown.translate_expr_fragment(c2.right, dialect, column_map)
                return nil unless tf && lf && hf
                out << (tf + " BETWEEN " + lf + " AND " + hf).wrap("(", ")")
                i += 2
                next
              elsif c1.op.lte? && c2.op.gte?
                tf = SqlPushdown.translate_expr_fragment(c1.left, dialect, column_map)
                lf = SqlPushdown.translate_expr_fragment(c2.right, dialect, column_map)
                hf = SqlPushdown.translate_expr_fragment(c1.right, dialect, column_map)
                return nil unless tf && lf && hf
                out << (tf + " BETWEEN " + lf + " AND " + hf).wrap("(", ")")
                i += 2
                next
              end
            end
          end

          f = SqlPushdown.translate_expr_fragment(conjuncts[i], dialect, column_map)
          return nil unless f
          out << f
          i += 1
        end
        out
      end

      private def rebuild_single_child(plan : LogicalPlan, new_child : LogicalPlan) : LogicalPlan
        case plan
        when Plan::Filter
          new_child.same?(plan.input) ? plan : plan.with_input_preserving_schema(new_child)
        when Plan::Projection
          new_child.same?(plan.input) ? plan : plan.with_input_preserving_schema(new_child)
        when Plan::Aggregate
          new_child.same?(plan.input) ? plan : plan.with_input_preserving_schema(new_child)
        when Plan::Sort
          new_child.same?(plan.input) ? plan : Plan::Sort.new(new_child, plan.exprs)
        when Plan::Limit
          new_child.same?(plan.input) ? plan : Plan::Limit.new(new_child, plan.skip, plan.fetch)
        when Plan::Distinct
          new_child.same?(plan.input) ? plan : Plan::Distinct.new(new_child)
        else
          plan.with_new_children([new_child])
        end
      end

      private def rebuild_binary_child(plan : LogicalPlan, new_left : LogicalPlan, new_right : LogicalPlan) : LogicalPlan
        case plan
        when Plan::Join
          if new_left.same?(plan.left) && new_right.same?(plan.right)
            plan
          else
            plan.with_inputs_preserving_schema(new_left, new_right)
          end
        when Plan::CrossJoin
          if new_left.same?(plan.left) && new_right.same?(plan.right)
            plan
          else
            plan.with_inputs_preserving_schema(new_left, new_right)
          end
        else
          plan.with_new_children([new_left, new_right])
        end
      end
    end

    # `LogicalOptimizer` rule that pushes federated subplans (aggregates,
    # same-source joins, sorts, limits/offsets, distinct) down into a single
    # remote SQL query per database source.
    #
    # Automatically enabled when using `Session#register_sqlite`,
    # `Session#register_postgres`, or `Session#enable_federation_pushdown`.
    #
    # ```
    # session = QueryFlow::Session.new
    # session.enable_federation_pushdown
    # ```
    class FederationOptimizerRule
      include OptimizerRule

      # Returns the optimizer rule name (`"FederationOptimizerRule"`).
      def name : String
        "FederationOptimizerRule"
      end

      # Rewrites `plan` using `FederationRewriter` to push eligible subplans down to remote SQL.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        FederationRewriter.new.rewrite(plan)
      end
    end
  end
end

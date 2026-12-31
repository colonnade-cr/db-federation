require "db"
require "queryflow-engine"

module QueryFlow
  module Federation
    # Target SQL dialect for federated query generation and parameter placeholders.
    enum SqlDialectKind : UInt8
      # SQLite dialect (`"..."` identifiers, `?` bind parameters).
      Sqlite
      # PostgreSQL dialect (`"..."` identifiers, `$1, $2, ...` bind parameters).
      Postgres
      # MySQL dialect (`` `...` `` identifiers, `?` bind parameters).
      MySql
      # ClickHouse dialect (`` `...` `` identifiers, `?` bind parameters).
      ClickHouse
    end

    # Composable parameterized SQL fragment with deferred placeholder numbering.
    #
    # Stores `chunks` and `params` with invariant `chunks.size == params.size + 1`.
    # When rendered via `#render(dialect)`, parameter placeholders (`?` or `$1, $2, ...`)
    # are assigned sequentially in exact left-to-right SQL order across arbitrarily
    # composed queries, joins, subqueries, and clauses.
    #
    # ```
    # frag = QueryFlow::Federation::SqlFragment.raw("SELECT * FROM \"users\" WHERE \"age\" >= ") +
    #        QueryFlow::Federation::SqlFragment.param(21_i64) +
    #        " AND \"status\" = " +
    #        QueryFlow::Federation::SqlFragment.param("active")
    # sql, params = frag.render(QueryFlow::Federation::SqlDialectKind::Postgres)
    # # sql => "SELECT * FROM \"users\" WHERE \"age\" >= $1 AND \"status\" = $2"
    # # params => [21_i64, "active"]
    # ```
    struct SqlFragment
      # Static SQL text segments interleaved around bind parameter slots (`chunks.size == params.size + 1`).
      getter chunks : Array(String)
      # Ordered bind parameter values corresponding to each boundary between adjacent `#chunks`.
      getter params : Array(DB::Any)

      # Creates a `SqlFragment` from pre-split SQL `chunks` and bound `params`.
      #
      # Raises `ArgumentError` unless `chunks.size == params.size + 1`.
      def initialize(@chunks : Array(String), @params : Array(DB::Any))
        raise ArgumentError.new("Invalid SqlFragment invariant") unless @chunks.size == @params.size + 1
      end

      # Creates a fragment containing only static SQL text and no bind parameters.
      def self.raw(sql : String) : SqlFragment
        new([sql], [] of DB::Any)
      end

      # Creates a fragment representing a single bind parameter slot with value `value`.
      def self.param(value : DB::Any) : SqlFragment
        new(["", ""], [value] of DB::Any)
      end

      # Joins `parts` with `separator` between adjacent fragments, preserving all
      # bind parameters in left-to-right order.
      #
      # ```
      # a = QueryFlow::Federation::SqlFragment.raw("\"x\" = ") + QueryFlow::Federation::SqlFragment.param(1_i64)
      # b = QueryFlow::Federation::SqlFragment.raw("\"y\" = ") + QueryFlow::Federation::SqlFragment.param(2_i64)
      # combined = QueryFlow::Federation::SqlFragment.join([a, b], " AND ")
      # sql, _ = combined.render(QueryFlow::Federation::SqlDialectKind::Postgres)
      # # sql => "\"x\" = $1 AND \"y\" = $2"
      # ```
      def self.join(parts : Array(SqlFragment), separator : String) : SqlFragment
        return raw("") if parts.empty?
        return parts[0] if parts.size == 1

        total_params = 0
        parts.each { |p| total_params += p.params.size }

        out_chunks = Array(String).new(total_params + 1)
        out_params = Array(DB::Any).new(total_params)

        cur = String::Builder.new
        parts.each_with_index do |part, idx|
          cur << separator if idx > 0
          cur << part.chunks[0]
          part.params.each_with_index do |pv, pi|
            out_chunks << cur.to_s
            cur = String::Builder.new
            out_params << pv
            cur << part.chunks[pi + 1]
          end
        end
        out_chunks << cur.to_s
        new(out_chunks, out_params)
      end

      # Concatenates this fragment with `other`, preserving parameter order across both fragments.
      def +(other : SqlFragment) : SqlFragment
        out_chunks = Array(String).new(@chunks.size + other.chunks.size - 1)
        (0...(@chunks.size - 1)).each { |i| out_chunks << @chunks[i] }
        out_chunks << (@chunks.last + other.chunks.first)
        (1...other.chunks.size).each { |i| out_chunks << other.chunks[i] }

        out_params = Array(DB::Any).new(@params.size + other.params.size)
        @params.each { |p| out_params << p }
        other.params.each { |p| out_params << p }
        SqlFragment.new(out_chunks, out_params)
      end

      # Appends raw SQL text `raw_sql` directly to the trailing chunk of this fragment.
      def +(raw_sql : String) : SqlFragment
        return self if raw_sql.empty?
        out_chunks = @chunks.dup
        out_chunks[-1] = out_chunks[-1] + raw_sql
        SqlFragment.new(out_chunks, @params.dup)
      end

      # Wraps this fragment with `prefix` before the first chunk and `suffix` after the last chunk.
      def wrap(prefix : String, suffix : String) : SqlFragment
        out_chunks = @chunks.dup
        out_chunks[0] = prefix + out_chunks[0]
        out_chunks[-1] = out_chunks[-1] + suffix
        SqlFragment.new(out_chunks, @params.dup)
      end

      # Renders this fragment into a `{sql, params}` tuple using dialect-appropriate
      # parameter placeholders (`$1, $2, ...` for PostgreSQL; `?` for other dialects).
      def render(dialect : SqlDialectKind) : {String, Array(DB::Any)}
        out_params = Array(DB::Any).new(@params.size)
        sql = String.build do |io|
          @chunks.each_with_index do |chunk, i|
            io << chunk
            if i < @params.size
              out_params << @params[i]
              io << SqlPushdown.placeholder(out_params.size, dialect)
            end
          end
        end
        {sql, out_params}
      end
    end

    # Translates QueryFlow `LogicalExpr` predicates and expressions into
    # parameterized SQL across SQLite, PostgreSQL, MySQL, and ClickHouse dialects,
    # and builds complete federated `SELECT` queries.
    #
    # ```
    # sql, params, fully_pushed = QueryFlow::Federation::SqlPushdown.build_select(
    #   "public.users",
    #   ["id", "name"],
    #   dialect: QueryFlow::Federation::SqlDialectKind::Postgres,
    # )
    # ```
    module SqlPushdown
      extend self

      # Number of seconds per day (`86_400`) used when converting Arrow `Date32` day offsets.
      SECS_PER_DAY = 86_400_i64

      # Standard SQL scalar UDF names that can be safely pushed down to remote DBs.
      PUSHABLE_SCALAR_UDFS = {
        "lower"       => {1, 1},
        "upper"       => {1, 1},
        "coalesce"    => {1, 64},
        "nullif"      => {2, 2},
        "abs"         => {1, 1},
        "length"      => {1, 1},
        "char_length" => {1, 1},
        "trim"        => {1, 2},
        "ltrim"       => {1, 2},
        "rtrim"       => {1, 2},
        "round"       => {1, 2},
        "replace"     => {3, 3},
        "substr"      => {2, 3},
        "substring"   => {2, 3},
        "mod"         => {2, 2},
        "modulo"      => {2, 2},
      }

      # Quotes a single SQL identifier (column name or table name segment) using
      # dialect-appropriate quoting (`"..."` for SQLite/Postgres, `` `...` `` for MySQL/ClickHouse).
      def quote_identifier(ident : String, dialect : SqlDialectKind = SqlDialectKind::Sqlite) : String
        case dialect
        when .my_sql?, .click_house?
          "`#{ident.gsub('`', "``")}`"
        else
          "\"#{ident.gsub('"', "\"\"")}\""
        end
      end

      # Quotes a table reference, preserving schema qualification such as
      # `public.users` -> `"public"."users"` (or `` `public`.`users` `` for MySQL/ClickHouse).
      def quote_table(table : String, dialect : SqlDialectKind = SqlDialectKind::Sqlite) : String
        table.split('.').map { |part| quote_identifier(part, dialect) }.join('.')
      end

      # Returns the bind-parameter placeholder for a 1-based parameter index.
      def placeholder(index : Int32, dialect : SqlDialectKind) : String
        case dialect
        when .postgres? then "$#{index}"
        else                 "?"
        end
      end

      # Returns the dialect-specific SQL type name for `CAST(... AS <type>)`,
      # or `nil` if the type cannot be safely cast in SQL for this dialect.
      def sql_type_name(dt : Arrow::DataType, dialect : SqlDialectKind) : String?
        case dt.kind
        when .boolean?
          case dialect
          when .sqlite?      then "INTEGER"
          when .postgres?    then "BOOLEAN"
          when .my_sql?      then "UNSIGNED"
          when .click_house? then "Bool"
          end
        when .int8?
          case dialect
          when .sqlite?      then "INTEGER"
          when .postgres?    then "SMALLINT"
          when .my_sql?      then "SIGNED"
          when .click_house? then "Int8"
          end
        when .int16?
          case dialect
          when .sqlite?      then "INTEGER"
          when .postgres?    then "SMALLINT"
          when .my_sql?      then "SIGNED"
          when .click_house? then "Int16"
          end
        when .int32?
          case dialect
          when .sqlite?      then "INTEGER"
          when .postgres?    then "INTEGER"
          when .my_sql?      then "SIGNED"
          when .click_house? then "Int32"
          end
        when .int64?
          case dialect
          when .sqlite?      then "INTEGER"
          when .postgres?    then "BIGINT"
          when .my_sql?      then "SIGNED"
          when .click_house? then "Int64"
          end
        when .uint8?
          case dialect
          when .sqlite?      then "INTEGER"
          when .postgres?    then "SMALLINT"
          when .my_sql?      then "UNSIGNED"
          when .click_house? then "UInt8"
          end
        when .uint16?
          case dialect
          when .sqlite?      then "INTEGER"
          when .postgres?    then "INTEGER"
          when .my_sql?      then "UNSIGNED"
          when .click_house? then "UInt16"
          end
        when .uint32?
          case dialect
          when .sqlite?      then "INTEGER"
          when .postgres?    then "BIGINT"
          when .my_sql?      then "UNSIGNED"
          when .click_house? then "UInt32"
          end
        when .uint64?
          case dialect
          when .sqlite?      then "INTEGER"
          when .postgres?    then "BIGINT"
          when .my_sql?      then "UNSIGNED"
          when .click_house? then "UInt64"
          end
        when .float32?
          case dialect
          when .sqlite?      then "REAL"
          when .postgres?    then "REAL"
          when .my_sql?      then "FLOAT"
          when .click_house? then "Float32"
          end
        when .float64?
          case dialect
          when .sqlite?      then "REAL"
          when .postgres?    then "DOUBLE PRECISION"
          when .my_sql?      then "DOUBLE"
          when .click_house? then "Float64"
          end
        when .utf8_view?
          case dialect
          when .sqlite?      then "TEXT"
          when .postgres?    then "TEXT"
          when .my_sql?      then "CHAR"
          when .click_house? then "String"
          end
        when .binary_view?
          case dialect
          when .sqlite?      then "BLOB"
          when .postgres?    then "BYTEA"
          when .my_sql?      then "BINARY"
          when .click_house? then "String"
          end
        when .date32?
          case dialect
          when .sqlite?      then "TEXT"
          when .postgres?    then "DATE"
          when .my_sql?      then "DATE"
          when .click_house? then "Date32"
          end
        when .timestamp?
          case dialect
          when .sqlite?      then "TEXT"
          when .postgres?    then "TIMESTAMP"
          when .my_sql?      then "DATETIME"
          when .click_house? then "DateTime64(6)"
          end
        when .decimal128?
          p = dt.precision || 38_u8
          s = dt.scale || 0_i8
          return nil if s < 0
          case dialect
          when .sqlite?      then "REAL"
          when .postgres?    then "NUMERIC(#{p}, #{s})"
          when .my_sql?      then "DECIMAL(#{p}, #{s})"
          when .click_house? then "Decimal128(#{s})"
          end
        else
          nil
        end
      end

      # Returns `true` if `expr` can be translated completely and exactly to SQL.
      def can_push?(expr : LogicalExpr, dialect : SqlDialectKind = SqlDialectKind::Sqlite) : Bool
        case expr
        when ColumnExpr
          true
        when LiteralExpr
          scalar_pushable?(expr.value)
        when BinaryExpr
          !binary_op_sql(expr.op).nil? && can_push?(expr.left, dialect) && can_push?(expr.right, dialect)
        when NotExpr
          can_push?(expr.expr, dialect)
        when IsNullExpr
          can_push?(expr.expr, dialect)
        when AliasExpr
          can_push?(expr.expr, dialect)
        when InListExpr
          can_push?(expr.expr, dialect) && expr.list.all? { |item| can_push?(item, dialect) }
        when LikeExpr
          can_push?(expr.expr, dialect) && can_push?(expr.pattern, dialect)
        when CastExpr
          !sql_type_name(expr.target_type, dialect).nil? && can_push?(expr.expr, dialect)
        when CaseExpr
          expr.branches.all? { |cond, val| can_push?(cond, dialect) && can_push?(val, dialect) } &&
            ((ee = expr.else_expr).nil? || can_push?(ee, dialect))
        when ScalarUdfExpr
          pushable_scalar_udf?(expr.udf.name, expr.args.size) &&
            expr.args.all? { |arg| can_push?(arg, dialect) }
        else
          false
        end
      end

      # Translates a `LogicalExpr` into a composable `SqlFragment` with deferred
      # parameter numbering. Optional `column_map` resolves column names to SQL
      # fragments (used by `FederationRewriter` for qualified joins, aggregates,
      # `HAVING`, and projected aliases).
      def translate_expr_fragment(
        expr : LogicalExpr,
        dialect : SqlDialectKind,
        column_map : Hash(String, SqlFragment)? = nil,
      ) : SqlFragment?
        case expr
        when ColumnExpr
          if cmap = column_map
            if mapped = cmap[expr.name]?
              return mapped
            end
          end
          if q = expr.qualifier
            SqlFragment.raw("#{quote_identifier(q, dialect)}.#{quote_identifier(expr.name, dialect)}")
          else
            SqlFragment.raw(quote_identifier(expr.name, dialect))
          end
        when LiteralExpr
          translate_literal_fragment(expr.value, dialect)
        when BinaryExpr
          # Detect `x >= lo AND x <= hi` -> `(x BETWEEN lo AND hi)`
          if expr.op.and?
            if between = match_between_pair(expr.left, expr.right)
              target_f = translate_expr_fragment(between[0], dialect, column_map)
              lo_f = translate_expr_fragment(between[1], dialect, column_map)
              hi_f = translate_expr_fragment(between[2], dialect, column_map)
              if target_f && lo_f && hi_f
                return (target_f + " BETWEEN " + lo_f + " AND " + hi_f).wrap("(", ")")
              end
            end
          end

          op_sql = binary_op_sql(expr.op)
          return nil unless op_sql

          left_f = translate_expr_fragment(expr.left, dialect, column_map)
          return nil unless left_f

          right_f = translate_expr_fragment(expr.right, dialect, column_map)
          return nil unless right_f

          (left_f + " #{op_sql} " + right_f).wrap("(", ")")
        when NotExpr
          # Detect `NOT (x >= lo AND x <= hi)` -> `(x NOT BETWEEN lo AND hi)`
          inner_expr = expr.expr
          if inner_expr.is_a?(BinaryExpr) && inner_expr.op.and?
            if between = match_between_pair(inner_expr.left, inner_expr.right)
              target_f = translate_expr_fragment(between[0], dialect, column_map)
              lo_f = translate_expr_fragment(between[1], dialect, column_map)
              hi_f = translate_expr_fragment(between[2], dialect, column_map)
              if target_f && lo_f && hi_f
                return (target_f + " NOT BETWEEN " + lo_f + " AND " + hi_f).wrap("(", ")")
              end
            end
          end

          inner = translate_expr_fragment(expr.expr, dialect, column_map)
          return nil unless inner
          inner.wrap("(NOT ", ")")
        when IsNullExpr
          inner = translate_expr_fragment(expr.expr, dialect, column_map)
          return nil unless inner
          expr.negated? ? inner.wrap("(", " IS NOT NULL)") : inner.wrap("(", " IS NULL)")
        when AliasExpr
          translate_expr_fragment(expr.expr, dialect, column_map)
        when InListExpr
          target_f = translate_expr_fragment(expr.expr, dialect, column_map)
          return nil unless target_f

          if expr.list.empty?
            return SqlFragment.raw(expr.negated? ? "(1 = 1)" : "(1 = 0)")
          end

          item_frags = Array(SqlFragment).new(expr.list.size)
          expr.list.each do |item|
            f = translate_expr_fragment(item, dialect, column_map)
            return nil unless f
            item_frags << f
          end

          op = expr.negated? ? " NOT IN (" : " IN ("
          (target_f + op + SqlFragment.join(item_frags, ", ") + ")").wrap("(", ")")
        when LikeExpr
          target_f = translate_expr_fragment(expr.expr, dialect, column_map)
          return nil unless target_f
          pattern_f = translate_expr_fragment(expr.pattern, dialect, column_map)
          return nil unless pattern_f

          escape_suffix = like_escape_suffix(expr, dialect)

          if expr.case_insensitive?
            case dialect
            when .postgres?, .click_house?
              op = expr.negated? ? " NOT ILIKE " : " ILIKE "
              (target_f + op + pattern_f + escape_suffix).wrap("(", ")")
            else
              # SQLite & MySQL: emulate deterministic ILIKE via LOWER(...) LIKE LOWER(...)
              op = expr.negated? ? " NOT LIKE " : " LIKE "
              (target_f.wrap("LOWER(", ")") + op + pattern_f.wrap("LOWER(", ")") + escape_suffix).wrap("(", ")")
            end
          else
            op = expr.negated? ? " NOT LIKE " : " LIKE "
            (target_f + op + pattern_f + escape_suffix).wrap("(", ")")
          end
        when CastExpr
          type_sql = sql_type_name(expr.target_type, dialect)
          return nil unless type_sql
          inner = translate_expr_fragment(expr.expr, dialect, column_map)
          return nil unless inner
          inner.wrap("CAST(", " AS #{type_sql})")
        when CaseExpr
          parts = [SqlFragment.raw("CASE")] of SqlFragment
          expr.branches.each do |cond, val|
            cf = translate_expr_fragment(cond, dialect, column_map)
            return nil unless cf
            vf = translate_expr_fragment(val, dialect, column_map)
            return nil unless vf
            parts << (SqlFragment.raw(" WHEN ") + cf + " THEN " + vf)
          end
          if ee = expr.else_expr
            ef = translate_expr_fragment(ee, dialect, column_map)
            return nil unless ef
            parts << (SqlFragment.raw(" ELSE ") + ef)
          end
          parts << SqlFragment.raw(" END")
          SqlFragment.join(parts, "")
        when ScalarUdfExpr
          translate_scalar_udf_fragment(expr, dialect, column_map)
        else
          nil
        end
      end

      # Translates a single `LogicalExpr` into parameterized SQL, appending bound
      # values to `params`. Returns `nil` (rolling back any partially added
      # params) if any sub-expression is unsupported.
      def translate_expr(
        expr : LogicalExpr,
        dialect : SqlDialectKind,
        params : Array(DB::Any),
      ) : String?
        frag = translate_expr_fragment(expr, dialect)
        return nil unless frag
        append_fragment_to_params(frag, dialect, params)
      end

      # Translates a list of filter expressions into `{where_sql, params, fully_pushed}`.
      #
      # Top-level `AND` conjuncts are flattened so partial pushdown can still push
      # every supported conjunct while cleanly skipping unsupported ones and setting
      # `fully_pushed = false`. Adjacent `(x >= lo)` + `(x <= hi)` conjuncts are
      # collapsed into `(x BETWEEN lo AND hi)`.
      def translate_filters(
        filters : Array(LogicalExpr),
        dialect : SqlDialectKind,
      ) : {String?, Array(DB::Any), Bool}
        params = [] of DB::Any
        clauses = [] of String
        fully_pushed = true

        conjuncts = [] of LogicalExpr
        filters.each do |filter|
          filter.split_conjuncts.each { |c| conjuncts << c }
        end

        i = 0
        while i < conjuncts.size
          if i + 1 < conjuncts.size
            if between = match_between_pair(conjuncts[i], conjuncts[i + 1])
              target_f = translate_expr_fragment(between[0], dialect)
              lo_f = translate_expr_fragment(between[1], dialect)
              hi_f = translate_expr_fragment(between[2], dialect)
              if target_f && lo_f && hi_f
                frag = (target_f + " BETWEEN " + lo_f + " AND " + hi_f).wrap("(", ")")
                clauses << append_fragment_to_params(frag, dialect, params)
                i += 2
                next
              end
            end
          end

          if sql = translate_expr(conjuncts[i], dialect, params)
            clauses << sql
          else
            fully_pushed = false
          end
          i += 1
        end

        where_sql = clauses.empty? ? nil : clauses.join(" AND ")
        {where_sql, params, fully_pushed}
      end

      # Builds a complete parameterized federated `SELECT` query with projection,
      # filter, and `LIMIT` pushdown.
      #
      # When `fully_pushed` is `false` (meaning at least one filter expression had
      # to be skipped for residual evaluation), `LIMIT` is intentionally omitted
      # from the remote SQL so the remote database does not prematurely truncate
      # rows before the residual filter runs.
      def build_select(
        remote_table : String,
        columns : Array(String),
        filters : Array(LogicalExpr) = [] of LogicalExpr,
        fetch : Int64? = nil,
        dialect : SqlDialectKind = SqlDialectKind::Sqlite,
      ) : {String, Array(DB::Any), Bool}
        where_sql, params, fully_pushed = translate_filters(filters, dialect)

        select_list = if columns.empty?
                        "1"
                      else
                        columns.map { |c| quote_identifier(c, dialect) }.join(", ")
                      end

        sql = String.build do |io|
          io << "SELECT " << select_list
          io << " FROM " << quote_table(remote_table, dialect)
          if w = where_sql
            io << " WHERE " << w
          end
          if f = fetch
            if fully_pushed
              io << " LIMIT " << Math.max(f, 0_i64)
            end
          end
        end

        {sql, params, fully_pushed}
      end

      # Formats a `Date32` day offset as an ISO `YYYY-MM-DD` string.
      def format_date32(days : Int32) : String
        Time.unix(days.to_i64 * SECS_PER_DAY).to_utc.to_s("%Y-%m-%d")
      end

      # Formats a `Timestamp` raw `Int64` value according to its `TimeUnit`.
      def format_timestamp(value : Int64, unit : Arrow::TimeUnit?) : String
        u = unit || Arrow::TimeUnit::Nanosecond
        t = case u
            when .second?      then Time.unix(value).to_utc
            when .millisecond? then Time.unix_ms(value).to_utc
            when .microsecond? then Time.unix_ns(value * 1_000_i64).to_utc
            else                    Time.unix_ns(value).to_utc
            end
        base = t.to_s("%Y-%m-%d %H:%M:%S")
        ns = t.nanosecond
        if ns == 0
          base
        else
          frac = sprintf("%09d", ns).rstrip('0')
          "#{base}.#{frac}"
        end
      end

      private def append_fragment_to_params(
        frag : SqlFragment,
        dialect : SqlDialectKind,
        params : Array(DB::Any),
      ) : String
        String.build do |io|
          frag.chunks.each_with_index do |chunk, i|
            io << chunk
            if i < frag.params.size
              params << frag.params[i]
              io << placeholder(params.size, dialect)
            end
          end
        end
      end

      private def translate_literal_fragment(scalar : ScalarValue, dialect : SqlDialectKind) : SqlFragment?
        return SqlFragment.raw("NULL") if scalar.null?

        dt = scalar.data_type
        if dt.kind.date32?
          days = scalar.value.as(Int32)
          iso = format_date32(days)
          return case dialect
          when .sqlite?
            SqlFragment.raw("DATE('#{iso}')")
          else
            SqlFragment.raw("DATE '#{iso}'")
          end
        end

        if dt.kind.timestamp?
          ts_val = scalar.value.as(Int64)
          iso = format_timestamp(ts_val, dt.time_unit)
          return case dialect
          when .sqlite?
            SqlFragment.raw("'#{iso}'")
          else
            SqlFragment.raw("TIMESTAMP '#{iso}'")
          end
        end

        if dt.kind.decimal128?
          raw_dec = scalar.value.as(Int128)
          formatted = Arrow::Decimal128Array.format_i128(raw_dec, dt.decimal_scale)
          return SqlFragment.raw(formatted)
        end

        bound = scalar_to_db_any(scalar)
        return nil if bound.nil?
        SqlFragment.param(bound)
      end

      private def match_between_pair(
        left : LogicalExpr,
        right : LogicalExpr,
      ) : {LogicalExpr, LogicalExpr, LogicalExpr}?
        return nil unless left.is_a?(BinaryExpr) && right.is_a?(BinaryExpr)
        if left.op.gte? && right.op.lte? && left.left == right.left
          {left.left, left.right, right.right}
        elsif left.op.lte? && right.op.gte? && left.left == right.left
          {left.left, right.right, left.right}
        else
          nil
        end
      end

      private def like_escape_suffix(expr : LikeExpr, dialect : SqlDialectKind) : String
        esc = expr.escape
        return "" unless esc

        # Avoid emitting redundant `ESCAPE '\'` when the literal pattern does not use backslash.
        if esc == '\\'
          pat = expr.pattern
          if pat.is_a?(LiteralExpr) && (s = pat.value.value).is_a?(String)
            return "" unless s.includes?('\\')
          else
            return ""
          end
        end

        escaped_char = if esc == '\''
                         "''"
                       elsif esc == '\\' && dialect.my_sql?
                         "\\\\"
                       else
                         esc.to_s
                       end
        " ESCAPE '#{escaped_char}'"
      end

      private def pushable_scalar_udf?(name : String, arg_count : Int32) : Bool
        if bounds = PUSHABLE_SCALAR_UDFS[name.downcase]?
          arg_count >= bounds[0] && arg_count <= bounds[1]
        else
          false
        end
      end

      private def translate_scalar_udf_fragment(
        expr : ScalarUdfExpr,
        dialect : SqlDialectKind,
        column_map : Hash(String, SqlFragment)?,
      ) : SqlFragment?
        fname = expr.udf.name.downcase
        return nil unless pushable_scalar_udf?(fname, expr.args.size)

        arg_frags = Array(SqlFragment).new(expr.args.size)
        expr.args.each do |arg|
          af = translate_expr_fragment(arg, dialect, column_map)
          return nil unless af
          arg_frags << af
        end

        case fname
        when "mod", "modulo"
          (arg_frags[0] + " % " + arg_frags[1]).wrap("(", ")")
        when "lower"
          arg_frags[0].wrap("LOWER(", ")")
        when "upper"
          arg_frags[0].wrap("UPPER(", ")")
        when "coalesce"
          SqlFragment.join(arg_frags, ", ").wrap("COALESCE(", ")")
        when "nullif"
          (arg_frags[0] + ", " + arg_frags[1]).wrap("NULLIF(", ")")
        when "abs"
          arg_frags[0].wrap("ABS(", ")")
        when "length", "char_length"
          arg_frags[0].wrap("LENGTH(", ")")
        when "trim"
          SqlFragment.join(arg_frags, ", ").wrap("TRIM(", ")")
        when "ltrim"
          SqlFragment.join(arg_frags, ", ").wrap("LTRIM(", ")")
        when "rtrim"
          SqlFragment.join(arg_frags, ", ").wrap("RTRIM(", ")")
        when "round"
          SqlFragment.join(arg_frags, ", ").wrap("ROUND(", ")")
        when "replace"
          SqlFragment.join(arg_frags, ", ").wrap("REPLACE(", ")")
        when "substr", "substring"
          fn_sql = dialect.sqlite? ? "SUBSTR" : "SUBSTRING"
          SqlFragment.join(arg_frags, ", ").wrap("#{fn_sql}(", ")")
        else
          nil
        end
      end

      private def binary_op_sql(op : BinaryOp) : String?
        case op
        when .eq?  then "="
        when .neq? then "!="
        when .lt?  then "<"
        when .lte? then "<="
        when .gt?  then ">"
        when .gte? then ">="
        when .and? then "AND"
        when .or?  then "OR"
        when .add? then "+"
        when .sub? then "-"
        when .mul? then "*"
        when .div? then "/"
        else            nil
        end
      end

      private def scalar_pushable?(scalar : ScalarValue) : Bool
        return true if scalar.null?
        dt = scalar.data_type
        return true if dt.kind.date32? || dt.kind.timestamp? || dt.kind.decimal128?
        !scalar_to_db_any(scalar).nil?
      end

      private def scalar_to_db_any(scalar : ScalarValue) : DB::Any
        v = scalar.value
        case v
        when Bool
          v.as(DB::Any)
        when Int8, Int16, Int32
          v.to_i32.as(DB::Any)
        when Int64
          v.as(DB::Any)
        when UInt8, UInt16
          v.to_i32.as(DB::Any)
        when UInt32
          v.to_i64.as(DB::Any)
        when UInt64
          v <= Int64::MAX.to_u64 ? v.to_i64.as(DB::Any) : nil
        when Float32
          v.as(DB::Any)
        when Float64
          v.as(DB::Any)
        when String
          v.as(DB::Any)
        when Bytes
          v.as(DB::Any)
        else
          nil
        end
      end
    end
  end
end

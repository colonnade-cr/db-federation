require "db"
require "querious-engine"

module Querious
  module Federation
    # Target SQL dialect for federated query generation and parameter placeholders.
    enum SqlDialectKind : UInt8
      Sqlite
      Postgres
    end

    # Translates Querious `LogicalExpr` filter predicates into parameterized SQL
    # `WHERE` clauses (`?` for SQLite, `$1`, `$2`, ... for PostgreSQL) and builds
    # complete federated `SELECT` queries with projection, filter, and limit pushdown.
    module SqlPushdown
      extend self

      # Quotes a single SQL identifier (column name or table name segment) using
      # standard double-quote escaping.
      def quote_identifier(ident : String, dialect : SqlDialectKind = SqlDialectKind::Sqlite) : String
        "\"#{ident.gsub('"', "\"\"")}\""
      end

      # Quotes a table reference, preserving schema qualification such as
      # `public.users` -> `"public"."users"`.
      def quote_table(table : String, dialect : SqlDialectKind = SqlDialectKind::Sqlite) : String
        table.split('.').map { |part| quote_identifier(part, dialect) }.join('.')
      end

      # Returns the bind-parameter placeholder for a 1-based parameter index.
      def placeholder(index : Int32, dialect : SqlDialectKind) : String
        case dialect
        when .sqlite?   then "?"
        when .postgres? then "$#{index}"
        else                 "?"
        end
      end

      # Returns `true` if `expr` can be translated completely and exactly to SQL.
      def can_push?(expr : LogicalExpr) : Bool
        case expr
        when ColumnExpr
          true
        when LiteralExpr
          scalar_pushable?(expr.value)
        when BinaryExpr
          !binary_op_sql(expr.op).nil? && can_push?(expr.left) && can_push?(expr.right)
        when NotExpr
          can_push?(expr.expr)
        when IsNullExpr
          can_push?(expr.expr)
        when AliasExpr
          can_push?(expr.expr)
        else
          false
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
        saved_len = params.size
        result = translate_expr_inner(expr, dialect, params)
        if result.nil? && params.size > saved_len
          params.truncate(0, saved_len)
        end
        result
      end

      # Translates a list of filter expressions into `{where_sql, params, fully_pushed}`.
      #
      # Top-level `AND` conjuncts are flattened so partial pushdown can still push
      # every supported conjunct while cleanly skipping unsupported ones and setting
      # `fully_pushed = false`.
      def translate_filters(
        filters : Array(LogicalExpr),
        dialect : SqlDialectKind,
      ) : {String?, Array(DB::Any), Bool}
        params = [] of DB::Any
        clauses = [] of String
        fully_pushed = true

        filters.each do |filter|
          filter.split_conjuncts.each do |conj|
            if sql = translate_expr(conj, dialect, params)
              clauses << sql
            else
              fully_pushed = false
            end
          end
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

      private def translate_expr_inner(
        expr : LogicalExpr,
        dialect : SqlDialectKind,
        params : Array(DB::Any),
      ) : String?
        case expr
        when ColumnExpr
          quote_identifier(expr.name, dialect)
        when LiteralExpr
          if expr.value.null?
            "NULL"
          else
            bound = scalar_to_db_any(expr.value)
            return nil if bound.nil?
            params << bound
            placeholder(params.size, dialect)
          end
        when BinaryExpr
          op_sql = binary_op_sql(expr.op)
          return nil unless op_sql

          left_sql = translate_expr(expr.left, dialect, params)
          return nil unless left_sql

          right_sql = translate_expr(expr.right, dialect, params)
          return nil unless right_sql

          "(#{left_sql} #{op_sql} #{right_sql})"
        when NotExpr
          inner = translate_expr(expr.expr, dialect, params)
          return nil unless inner
          "(NOT #{inner})"
        when IsNullExpr
          inner = translate_expr(expr.expr, dialect, params)
          return nil unless inner
          expr.negated? ? "(#{inner} IS NOT NULL)" : "(#{inner} IS NULL)"
        when AliasExpr
          translate_expr(expr.expr, dialect, params)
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
        else
          nil
        end
      end
    end
  end
end

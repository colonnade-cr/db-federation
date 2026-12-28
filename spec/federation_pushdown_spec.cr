require "./spec_helper"

include Colonnade::DSL

private def setup_sqlite_fed_db : DB::Database
  db = DB.open("sqlite3://%3Amemory%3A?max_pool_size=1")
  db.exec <<-SQL
    CREATE TABLE users (
      id INTEGER NOT NULL PRIMARY KEY,
      name TEXT NOT NULL,
      tier TEXT NOT NULL,
      score REAL,
      active BOOLEAN NOT NULL,
      region TEXT
    )
  SQL

  [
    {1_i64, "Alice", "pro", 95.5, 1, "us-east"},
    {2_i64, "Bob", "free", 60.0, 1, "eu-west"},
    {3_i64, "Carol", "pro", 82.0, 1, nil},
    {4_i64, "Dave", "pro", 75.0, 0, "us-west"},
    {5_i64, "Eve", "pro", 91.0, 1, "us-east"},
    {6_i64, "Frank", "enterprise", nil, 1, "us-east"},
  ].each do |id, name, tier, score, active, region|
    db.exec("INSERT INTO users VALUES (?, ?, ?, ?, ?, ?)", id, name, tier, score, active, region)
  end

  db.exec <<-SQL
    CREATE TABLE orders (
      order_id INTEGER NOT NULL PRIMARY KEY,
      user_id INTEGER NOT NULL,
      amount REAL NOT NULL,
      status TEXT NOT NULL
    )
  SQL

  [
    {101_i64, 1_i64, 120.0, "paid"},
    {102_i64, 1_i64, 80.0, "paid"},
    {103_i64, 2_i64, 50.0, "pending"},
    {104_i64, 3_i64, 200.0, "paid"},
    {105_i64, 99_i64, 30.0, "orphan"},
  ].each do |oid, uid, amt, status|
    db.exec("INSERT INTO orders VALUES (?, ?, ?, ?)", oid, uid, amt, status)
  end

  db
end

describe "Colonnade::Federation TypeMapping & ColumnBuilders" do
  it "maps PostgreSQL DATE, NUMERIC/DECIMAL, BYTEA, and Timestamp accurately" do
    tm = Colonnade::Federation::TypeMapping

    tm.map_postgres_type("date", "date").should eq(Arrow::DataType.date32)
    tm.map_postgres_type("bytea", "bytea").should eq(Arrow::DataType.binary_view)
    tm.map_postgres_type("numeric", "numeric", 12, 2).should eq(Arrow::DataType.decimal128(12, 2))
    tm.map_postgres_type("decimal", "numeric", nil, nil).should eq(Arrow::DataType.decimal128(38, 10))
    tm.map_postgres_type("numeric", "numeric", 12, 2, numeric_as_float: true).should eq(Arrow::DataType.float64)
    tm.map_postgres_type("timestamp without time zone", "timestamp").should eq(
      Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)
    )
  end

  it "respects Timestamp TimeUnit (Second/Millisecond/Microsecond/Nanosecond) in Int64ColumnBuilder" do
    with_checked_pool do |pool|
      t = Time.utc(2024, 6, 15, 12, 30, 45, nanosecond: 123_456_789)

      {
        Arrow::TimeUnit::Second      => t.to_unix,
        Arrow::TimeUnit::Millisecond => t.to_unix_ms,
        Arrow::TimeUnit::Microsecond => t.to_unix * 1_000_000_i64 + 123_456_i64,
        Arrow::TimeUnit::Nanosecond  => t.to_unix_ns.to_i64,
      }.each do |unit, expected|
        dt = Arrow::DataType.timestamp(unit)
        builder = Colonnade::Federation::DbScanExec::Int64ColumnBuilder.new(4, pool, dt)
        builder.append_value(t)
        builder.append_value(nil)
        arr = builder.finish(pool).as(Arrow::Int64Array)
        begin
          arr.data_type.should eq(dt)
          arr[0].should eq(expected)
          arr[1].should be_nil
        ensure
          arr.release
        end
      end
    end
  end

  it "decodes PG::Numeric into Decimal128Array, Date32, BinaryView, and off-GC BooleanArray cleanly" do
    with_checked_pool do |pool|
      # Decimal128 from PG::Numeric + String + Int64 + Nil
      dec_dt = Arrow::DataType.decimal128(12, 2)
      dec_b = Colonnade::Federation::DbScanExec::Decimal128ColumnBuilder.new(4, pool, dec_dt)
      pg_num = PG::Numeric.new(2_i16, 0_i16, 0_i16, 2_i16, [123_i16, 4500_i16])
      dec_b.append_value(pg_num)
      dec_b.append_value("-99.95")
      dec_b.append_value(42_i64)
      dec_b.append_value(nil)
      dec_arr = dec_b.finish(pool).as(Arrow::Decimal128Array)
      begin
        dec_arr.format_value(0).should eq("123.45")
        dec_arr.format_value(1).should eq("-99.95")
        dec_arr.format_value(2).should eq("42.00")
        dec_arr[3].should be_nil
      ensure
        dec_arr.release
      end

      # Date32 from Time + ISO String + Nil
      d32_b = Colonnade::Federation::DbScanExec::Date32ColumnBuilder.new(4, pool, Arrow::DataType.date32)
      d32_b.append_value(Time.utc(2024, 1, 15))
      d32_b.append_value("1970-01-02")
      d32_b.append_value(nil)
      d32_arr = d32_b.finish(pool).as(Arrow::Int32Array)
      begin
        d32_arr[0].should eq((Time.utc(2024, 1, 15).to_unix // 86_400_i64).to_i32)
        d32_arr[1].should eq(1_i32)
        d32_arr[2].should be_nil
      ensure
        d32_arr.release
      end

      # BinaryView from Bytes (inline + outline) + Nil
      bin_b = Colonnade::Federation::DbScanExec::BinaryViewColumnBuilder.new(4, pool)
      bin_b.append_value(Bytes[0xde, 0xad, 0xbe, 0xef])
      bin_b.append_value("0123456789abcdef_outline_bytes".to_slice)
      bin_b.append_value(nil)
      bin_arr = bin_b.finish(pool).as(Arrow::BinaryViewArray)
      begin
        bin_arr[0].should eq(Bytes[0xde, 0xad, 0xbe, 0xef])
        bin_arr[1].should eq("0123456789abcdef_outline_bytes".to_slice)
        bin_arr[2].should be_nil
      ensure
        bin_arr.release
      end
    end
  end

  it "reads SQLite BLOB and DATE columns via auto-introspection with zero leaks" do
    with_checked_pool do |pool|
      db = DB.open("sqlite3://%3Amemory%3A?max_pool_size=1")
      begin
        db.exec("CREATE TABLE media (id INTEGER NOT NULL, created DATE, payload BLOB, ok BOOLEAN)")
        db.exec("INSERT INTO media VALUES (1, '2024-03-20', ?, 1)", Bytes[1, 2, 3, 4])
        db.exec("INSERT INTO media VALUES (2, NULL, NULL, 0)")

        session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
        tbl = session.register_sqlite("media", db, "media")
        tbl.schema.field("created").data_type.should eq(Arrow::DataType.date32)
        tbl.schema.field("payload").data_type.should eq(Arrow::DataType.binary_view)
        tbl.schema.field("ok").data_type.should eq(Arrow::DataType.boolean)

        batches = session.collect(session.sql("SELECT id, created, payload, ok FROM media ORDER BY id ASC"))
        begin
          batches.size.should eq(1)
          b = batches[0]
          b["created"].as(Arrow::Int32Array)[0].should eq(
            (Time.utc(2024, 3, 20).to_unix // 86_400_i64).to_i32
          )
          b["created"].as(Arrow::Int32Array)[1].should be_nil
          b["payload"].as(Arrow::BinaryViewArray)[0].should eq(Bytes[1, 2, 3, 4])
          b["payload"].as(Arrow::BinaryViewArray)[1].should be_nil
          b["ok"].as(Arrow::BooleanArray)[0].should eq(true)
          b["ok"].as(Arrow::BooleanArray)[1].should eq(false)
        ensure
          batches.each(&.release)
        end
      ensure
        db.close
      end
    end
  end
end

describe "Colonnade::Federation::SqlPushdown expanded expressions & dialects" do
  it "translates IN, NOT IN, BETWEEN, NOT BETWEEN, LIKE, ILIKE, CAST, CASE, UDFs, and temporal literals" do
    sp = Colonnade::Federation::SqlPushdown

    # IN / NOT IN
    in_expr = Colonnade::InListExpr.new(col("tier"), [lit("pro"), lit("enterprise")] of Colonnade::LogicalExpr)
    not_in_expr = Colonnade::InListExpr.new(col("id"), [lit(1_i64), lit(2_i64)] of Colonnade::LogicalExpr, negated: true)
    sql, params, full = sp.translate_filters([in_expr, not_in_expr], Colonnade::Federation::SqlDialectKind::Postgres)
    full.should be_true
    sql.should eq(%(("tier" IN ($1, $2)) AND ("id" NOT IN ($3, $4))))
    params.should eq(["pro", "enterprise", 1_i64, 2_i64] of DB::Any)

    # BETWEEN / NOT BETWEEN
    between_expr = col("score").gte(70_i64).and(col("score").lte(95_i64))
    not_between_expr = col("age").gte(18_i64).and(col("age").lte(65_i64)).not
    sql_b, params_b, full_b = sp.translate_filters([between_expr, not_between_expr], Colonnade::Federation::SqlDialectKind::Sqlite)
    full_b.should be_true
    sql_b.should eq(%(("score" BETWEEN ? AND ?) AND ("age" NOT BETWEEN ? AND ?)))
    params_b.should eq([70_i64, 95_i64, 18_i64, 65_i64] of DB::Any)

    # LIKE / ILIKE across Postgres, SQLite, MySQL, ClickHouse
    ilike = Colonnade::LikeExpr.new(col("name"), lit("al%"), case_insensitive: true)
    not_like = Colonnade::LikeExpr.new(col("name"), lit("%z"), case_insensitive: false, negated: true)

    pg_like, _, _ = sp.translate_filters([ilike, not_like], Colonnade::Federation::SqlDialectKind::Postgres)
    pg_like.should eq(%(("name" ILIKE $1) AND ("name" NOT LIKE $2)))

    sq_like, _, _ = sp.translate_filters([ilike, not_like], Colonnade::Federation::SqlDialectKind::Sqlite)
    sq_like.should eq(%((LOWER("name") LIKE LOWER(?)) AND ("name" NOT LIKE ?)))

    my_like, _, _ = sp.translate_filters([ilike], Colonnade::Federation::SqlDialectKind::MySql)
    my_like.should eq(%((LOWER(`name`) LIKE LOWER(?))))

    ch_like, _, _ = sp.translate_filters([ilike], Colonnade::Federation::SqlDialectKind::ClickHouse)
    ch_like.should eq(%((`name` ILIKE ?)))

    # CAST, CASE WHEN, ScalarUdfExpr (LOWER, UPPER, COALESCE, NULLIF, MOD)
    cast_expr = col("score").cast(Arrow::DataType.int64).gt(80_i64)
    pg_cast, _, _ = sp.translate_filters([cast_expr], Colonnade::Federation::SqlDialectKind::Postgres)
    pg_cast.should eq(%((CAST("score" AS BIGINT) > $1)))

    my_cast, _, _ = sp.translate_filters([cast_expr], Colonnade::Federation::SqlDialectKind::MySql)
    my_cast.should eq(%((CAST(`score` AS SIGNED) > ?)))

    ch_cast, _, _ = sp.translate_filters([cast_expr], Colonnade::Federation::SqlDialectKind::ClickHouse)
    ch_cast.should eq(%((CAST(`score` AS Int64) > ?)))

    case_expr = Colonnade::CaseExpr.new(
      [{col("tier").eq("pro").as(Colonnade::LogicalExpr), lit(1_i64).as(Colonnade::LogicalExpr)}],
      lit(0_i64)
    ).eq(1_i64)
    case_sql, case_params, full_c = sp.translate_filters([case_expr], Colonnade::Federation::SqlDialectKind::Sqlite)
    full_c.should be_true
    case_sql.should eq(%((CASE WHEN ("tier" = ?) THEN ? ELSE ? END = ?)))
    case_params.should eq(["pro", 1_i64, 0_i64, 1_i64] of DB::Any)

    lower_udf = Colonnade::BlockScalarUDF.new("lower", Arrow::DataType.utf8_view) { |args, _| args[0].retain }
    mod_udf = Colonnade::BlockScalarUDF.new("mod", Arrow::DataType.int64) { |args, _| args[0].retain }
    udf_pred = Colonnade::ScalarUdfExpr.new(lower_udf, [col("name")] of Colonnade::LogicalExpr).eq("alice")
      .and(Colonnade::ScalarUdfExpr.new(mod_udf, [col("id"), lit(2_i64)] of Colonnade::LogicalExpr).eq(0_i64))
    udf_sql, udf_params, full_u = sp.translate_filters([udf_pred], Colonnade::Federation::SqlDialectKind::Postgres)
    full_u.should be_true
    udf_sql.should eq(%((LOWER("name") = $1) AND (("id" % $2) = $3)))
    udf_params.should eq(["alice", 2_i64, 0_i64] of DB::Any)

    # Date32 & Timestamp literals
    d_lit = Colonnade::LiteralExpr.new(Colonnade::ScalarValue.date32((Time.utc(2024, 5, 1).to_unix // 86_400_i64).to_i32))
    ts_lit = Colonnade::LiteralExpr.new(Colonnade::ScalarValue.timestamp(Time.utc(2024, 5, 1, 10, 20, 30).to_unix_ns.to_i64))

    pg_temp, pg_tparams, full_t = sp.translate_filters([col("d").gte(d_lit), col("ts").lt(ts_lit)], Colonnade::Federation::SqlDialectKind::Postgres)
    full_t.should be_true
    pg_temp.should eq(%(("d" >= DATE '2024-05-01') AND ("ts" < TIMESTAMP '2024-05-01 10:20:30')))
    pg_tparams.should be_empty

    my_temp, _, _ = sp.translate_filters([col("d").eq(d_lit)], Colonnade::Federation::SqlDialectKind::MySql)
    my_temp.should eq(%((`d` = DATE '2024-05-01')))

    ch_temp, _, _ = sp.translate_filters([col("ts").eq(ts_lit)], Colonnade::Federation::SqlDialectKind::ClickHouse)
    ch_temp.should eq(%((`ts` = TIMESTAMP '2024-05-01 10:20:30')))
  end

  it "generates MySQL and ClickHouse SELECT queries with backtick quoting" do
    sp = Colonnade::Federation::SqlPushdown

    my_sql, my_params, full_m = sp.build_select(
      "analytics.events",
      ["id", "kind"],
      [col("kind").eq("click")],
      10_i64,
      Colonnade::Federation::SqlDialectKind::MySql
    )
    full_m.should be_true
    my_sql.should eq("SELECT `id`, `kind` FROM `analytics`.`events` WHERE (`kind` = ?) LIMIT 10")
    my_params.should eq(["click"] of DB::Any)

    ch_sql, ch_params, full_ch = sp.build_select(
      "default.metrics",
      ["host", "val"],
      [col("val").gt(99.5)],
      5_i64,
      Colonnade::Federation::SqlDialectKind::ClickHouse
    )
    full_ch.should be_true
    ch_sql.should eq("SELECT `host`, `val` FROM `default`.`metrics` WHERE (`val` > ?) LIMIT 5")
    ch_params.should eq([99.5] of DB::Any)
  end
end

describe "Colonnade::Federation::FederationOptimizerRule (Subplan Pushdown)" do
  it "pushes GROUP BY + COUNT/SUM/MIN/MAX/AVG + HAVING + ORDER BY + LIMIT/OFFSET into SQLite" do
    with_checked_pool do |pool|
      db = setup_sqlite_fed_db
      begin
        session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
        users_tbl = session.register_sqlite("users", db, "users")

        query = <<-SQL
          SELECT
            tier,
            COUNT(*) AS cnt,
            COUNT(score) AS non_null_scores,
            SUM(score) AS sum_score,
            MIN(score) AS min_score,
            MAX(score) AS max_score,
            AVG(score) AS avg_score
          FROM users
          GROUP BY tier
          HAVING COUNT(*) >= 1
          ORDER BY cnt DESC, tier ASC
          LIMIT 2 OFFSET 1
        SQL

        phys = session.create_physical_plan(session.sql(query))
        phys.explain.should contain("FederatedPlanExec")
        phys.explain.should_not contain("HashAggregateExec")
        phys.explain.should_not contain("SortExec")

        pushed = users_tbl.last_pushed_sql.not_nil!
        pushed.should contain("GROUP BY")
        pushed.should contain("HAVING")
        pushed.should contain("ORDER BY")
        pushed.should contain("LIMIT 2 OFFSET 1")

        batches = session.collect(session.sql(query))
        begin
          rows = [] of {String?, Int64?, Int64?}
          batches.each do |b|
            t = b["tier"].as(Arrow::Utf8ViewArray)
            c = b["cnt"].as(Arrow::Int64Array)
            nn = b["non_null_scores"].as(Arrow::Int64Array)
            b.row_count.times { |i| rows << {t[i], c[i], nn[i]} }
          end
          # Sorted by cnt DESC, tier ASC: (pro, 4), (enterprise, 1), (free, 1) -> OFFSET 1 LIMIT 2 => enterprise, free
          rows.should eq([
            {"enterprise", 1_i64, 0_i64},
            {"free", 1_i64, 1_i64},
          ])
        ensure
          batches.each(&.release)
        end
      ensure
        db.close
      end
    end
  end

  it "pushes same-source INNER, LEFT, RIGHT, FULL, and CROSS joins into a single SQLite query" do
    with_checked_pool do |pool|
      db = setup_sqlite_fed_db
      begin
        session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
        users_tbl = session.register_sqlite("users", db, "users")
        session.register_sqlite("orders", db, "orders")

        # 1. INNER JOIN + GROUP BY + ORDER BY
        inner_sql = <<-SQL
          SELECT users.name, SUM(orders.amount) AS total
          FROM users
          INNER JOIN orders ON users.id = orders.user_id
          WHERE orders.status = 'paid'
          GROUP BY users.name
          ORDER BY total DESC, name ASC
        SQL
        phys = session.create_physical_plan(session.sql(inner_sql))
        phys.explain.should contain("FederatedPlanExec")
        phys.explain.should_not contain("HashJoinExec")
        phys.explain.should_not contain("HashAggregateExec")
        users_tbl.last_pushed_sql.not_nil!.should contain("INNER JOIN")

        batches = session.collect(session.sql(inner_sql))
        begin
          res = [] of {String?, Float64?}
          batches.each do |b|
            nc = b["name"].as(Arrow::Utf8ViewArray)
            tc = b["total"].as(Arrow::Float64Array)
            b.row_count.times { |i| res << {nc[i], tc[i]} }
          end
          res.should eq([
            {"Alice", 200.0},
            {"Carol", 200.0},
          ])
        ensure
          batches.each(&.release)
        end

        # 2. LEFT JOIN
        left_sql = <<-SQL
          SELECT users.name, orders.order_id
          FROM users
          LEFT JOIN orders ON users.id = orders.user_id
          WHERE users.id IN (1, 4)
          ORDER BY users.id ASC, orders.order_id ASC
        SQL
        left_phys = session.create_physical_plan(session.sql(left_sql))
        left_phys.explain.should contain("FederatedPlanExec")
        left_phys.explain.should_not contain("HashJoinExec")
        batches_l = session.collect(session.sql(left_sql))
        begin
          lrows = [] of {String?, Int64?}
          batches_l.each do |b|
            nc = b["name"].as(Arrow::Utf8ViewArray)
            oc = b["order_id"].as(Arrow::Int64Array)
            b.row_count.times { |i| lrows << {nc[i], oc[i]} }
          end
          lrows.should eq([
            {"Alice", 101_i64},
            {"Alice", 102_i64},
            {"Dave", nil},
          ])
        ensure
          batches_l.each(&.release)
        end

        # 3. RIGHT JOIN
        right_sql = "SELECT users.name, orders.order_id FROM users RIGHT JOIN orders ON users.id = orders.user_id ORDER BY orders.order_id ASC"
        right_phys = session.create_physical_plan(session.sql(right_sql))
        right_phys.explain.should contain("FederatedPlanExec")
        batches_r = session.collect(session.sql(right_sql))
        begin
          rrows = [] of {String?, Int64?}
          batches_r.each do |b|
            nc = b["name"].as(Arrow::Utf8ViewArray)
            oc = b["order_id"].as(Arrow::Int64Array)
            b.row_count.times { |i| rrows << {nc[i], oc[i]} }
          end
          rrows.last.should eq({nil, 105_i64})
          rrows.size.should eq(5)
        ensure
          batches_r.each(&.release)
        end

        # 4. FULL OUTER JOIN
        full_sql = "SELECT COUNT(*) AS cnt FROM users FULL OUTER JOIN orders ON users.id = orders.user_id"
        full_phys = session.create_physical_plan(session.sql(full_sql))
        full_phys.explain.should contain("FederatedPlanExec")
        batches_f = session.collect(session.sql(full_sql))
        begin
          # 4 matched + 3 unmatched users (Dave, Eve, Frank) + 1 orphan order (105) = 8
          batches_f[0]["cnt"].as(Arrow::Int64Array)[0].should eq(8_i64)
        ensure
          batches_f.each(&.release)
        end

        # 5. CROSS JOIN
        cross_sql = "SELECT COUNT(*) AS cnt FROM users CROSS JOIN orders"
        cross_phys = session.create_physical_plan(session.sql(cross_sql))
        cross_phys.explain.should contain("FederatedPlanExec")
        cross_phys.explain.should_not contain("CrossJoinExec")
        batches_c = session.collect(session.sql(cross_sql))
        begin
          batches_c[0]["cnt"].as(Arrow::Int64Array)[0].should eq(30_i64)
        ensure
          batches_c.each(&.release)
        end
      ensure
        db.close
      end
    end
  end

  it "pushes DISTINCT, IN, BETWEEN, LIKE, ILIKE, CASE WHEN, and OFFSET-without-LIMIT into SQLite" do
    with_checked_pool do |pool|
      db = setup_sqlite_fed_db
      begin
        session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
        users_tbl = session.register_sqlite("users", db, "users")

        # DISTINCT + ORDER BY + OFFSET without LIMIT
        dist_sql = "SELECT DISTINCT tier FROM users ORDER BY tier ASC OFFSET 1"
        phys = session.create_physical_plan(session.sql(dist_sql))
        phys.explain.should contain("FederatedPlanExec")
        users_tbl.last_pushed_sql.not_nil!.should contain("SELECT DISTINCT")
        users_tbl.last_pushed_sql.not_nil!.should contain("LIMIT -1 OFFSET 1")

        batches = session.collect(session.sql(dist_sql))
        begin
          tiers = [] of String?
          batches.each do |b|
            tc = b["tier"].as(Arrow::Utf8ViewArray)
            b.row_count.times { |i| tiers << tc[i] }
          end
          tiers.should eq(["free", "pro"])
        ensure
          batches.each(&.release)
        end

        # IN + BETWEEN + ILIKE + CASE WHEN
        rich_sql = <<-SQL
          SELECT
            name,
            CASE WHEN score >= 90 THEN 'top' ELSE 'mid' END AS band
          FROM users
          WHERE tier IN ('pro', 'free')
            AND score BETWEEN 60 AND 95.5
            AND name ILIKE '%e%'
          ORDER BY name ASC
        SQL
        rich_phys = session.create_physical_plan(session.sql(rich_sql))
        rich_phys.explain.should contain("FederatedPlanExec")
        pushed = users_tbl.last_pushed_sql.not_nil!
        pushed.should contain("IN (")
        pushed.should contain("BETWEEN")
        pushed.should contain("CASE WHEN")

        batches2 = session.collect(session.sql(rich_sql))
        begin
          out = [] of {String?, String?}
          batches2.each do |b|
            nc = b["name"].as(Arrow::Utf8ViewArray)
            bc = b["band"].as(Arrow::Utf8ViewArray)
            b.row_count.times { |i| out << {nc[i], bc[i]} }
          end
          # Alice (95.5 -> top), Dave (75.0 -> mid), Eve (91.0 -> top)
          out.should eq([
            {"Alice", "top"},
            {"Dave", "mid"},
            {"Eve", "top"},
          ])
        ensure
          batches2.each(&.release)
        end
      ensure
        db.close
      end
    end
  end

  it "applies ON conditions that compare the two tables instead of dropping them" do
    with_checked_pool do |pool|
      db = setup_sqlite_fed_db
      begin
        session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
        session.register_sqlite("users", db, "users")
        session.register_sqlite("orders", db, "orders")

        {
          "users.id = orders.user_id AND orders.order_id > users.id + 100",
          "users.id = orders.user_id AND orders.order_id < users.id",
        }.each do |on|
          expected = db.scalar("SELECT COUNT(orders.order_id) FROM users LEFT JOIN orders ON #{on}").as(Int64)
          batches = session.collect(session.sql("SELECT COUNT(orders.order_id) AS cnt FROM users LEFT JOIN orders ON #{on}"))
          begin
            batches.first["cnt"].as(Arrow::Int64Array)[0].should eq(expected)
          ensure
            batches.each(&.release)
          end
        end
      ensure
        db.close
      end
    end
  end

  it "falls back gracefully on cross-source joins, unsupported aggregates, and window functions" do
    with_checked_pool do |pool|
      db1 = setup_sqlite_fed_db
      db2 = DB.open("sqlite3://%3Amemory%3A?max_pool_size=1")
      begin
        db2.exec("CREATE TABLE ext_notes (user_id INTEGER NOT NULL, note TEXT NOT NULL)")
        db2.exec("INSERT INTO ext_notes VALUES (1, 'vip'), (3, 'beta')")

        session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
        session.register_sqlite("users", db1, "users")
        session.register_sqlite("ext_notes", db2, "ext_notes")

        # Cross-source join across two distinct SQLite DBs must stay HashJoinExec!
        cross_db_sql = "SELECT users.name, ext_notes.note FROM users JOIN ext_notes ON users.id = ext_notes.user_id ORDER BY users.id ASC"
        phys = session.create_physical_plan(session.sql(cross_db_sql))
        phys.explain.should contain("HashJoinExec")

        batches = session.collect(session.sql(cross_db_sql))
        begin
          rows = [] of {String?, String?}
          batches.each do |b|
            nc = b["name"].as(Arrow::Utf8ViewArray)
            nt = b["note"].as(Arrow::Utf8ViewArray)
            b.row_count.times { |i| rows << {nc[i], nt[i]} }
          end
          rows.should eq([{"Alice", "vip"}, {"Carol", "beta"}])
        ensure
          batches.each(&.release)
        end

        # Unsupported aggregate (PERCENTILE) falls back cleanly to Colonnade HashAggregateExec
        pct_sql = "SELECT PERCENTILE(score, 0.5) AS p50 FROM users WHERE score IS NOT NULL"
        pct_phys = session.create_physical_plan(session.sql(pct_sql))
        pct_phys.explain.should contain("HashAggregateExec")
        pct_batches = session.collect(session.sql(pct_sql))
        begin
          pct_batches[0]["p50"].as(Arrow::Float64Array)[0].not_nil!.should be_close(82.0, 0.01)
        ensure
          pct_batches.each(&.release)
        end

        # Window function over SQLite table falls back to WindowExec cleanly
        win_sql = "SELECT name, ROW_NUMBER() OVER (ORDER BY id ASC) AS rn FROM users WHERE tier = 'pro'"
        win_phys = session.create_physical_plan(session.sql(win_sql))
        win_phys.explain.should contain("WindowExec")
        win_batches = session.collect(session.sql(win_sql))
        begin
          rns = [] of Int64?
          win_batches.each do |b|
            c = b["rn"].as(Arrow::Int64Array)
            b.row_count.times { |i| rns << c[i] }
          end
          rns.should eq([1_i64, 2_i64, 3_i64, 4_i64])
        ensure
          win_batches.each(&.release)
        end
      ensure
        db1.close
        db2.close
      end
    end
  end

  it "generates sequential $1/$2/$3 Postgres SQL for federated joins, aggregates, and HAVING" do
    with_checked_pool do |pool|
      session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
      u_schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("tier", Arrow::DataType.utf8_view, nullable: false),
      ])
      o_schema = Arrow::Schema.new([
        Arrow::Field.new("user_id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
        Arrow::Field.new("status", Arrow::DataType.utf8_view, nullable: false),
      ])

      uri = "postgres://localhost:5432/analytics"
      pg_u = session.register_postgres("pg_u", uri, "public.users", schema: u_schema)
      pg_o = session.register_postgres("pg_o", uri, "public.orders", schema: o_schema)

      sql = <<-SQL
        SELECT pg_u.tier, SUM(pg_o.amount) AS rev
        FROM pg_u
        INNER JOIN pg_o ON pg_u.id = pg_o.user_id
        WHERE pg_u.tier != 'banned' AND pg_o.status = 'paid'
        GROUP BY pg_u.tier
        HAVING SUM(pg_o.amount) > 100.0
        ORDER BY rev DESC
        LIMIT 10 OFFSET 5
      SQL

      phys = session.create_physical_plan(session.sql(sql))
      phys.explain.should contain("FederatedPlanExec")
      pushed = pg_u.last_pushed_sql.not_nil!
      pushed.should contain("$1")
      pushed.should contain("$2")
      pushed.should contain("$3")
      pushed.should contain("INNER JOIN")
      pushed.should contain("GROUP BY")
      pushed.should contain("HAVING")
      pushed.should contain("LIMIT 10 OFFSET 5")
      pg_u.last_pushed_params.should eq(["banned", "paid", 100.0] of DB::Any)
      pg_u.close
      pg_o.close
    end
  end
end

describe "Colonnade::Federation Catalog Auto-Discovery, Custom SQL Queries, and Thread Safety" do
  it "auto-discovers SQLite tables/views via SqliteSchemaProvider & DatabaseCatalogProvider with join pushdown" do
    with_checked_pool do |pool|
      db = setup_sqlite_fed_db
      begin
        db.exec("CREATE VIEW pro_users AS SELECT id, name, score FROM users WHERE tier = 'pro'")

        session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
        cat = session.register_sqlite_catalog("fed", db)

        sp = cat.schema?("public").not_nil!
        sp.table_names.should eq(["orders", "pro_users", "users"])

        # Same-source join across auto-discovered catalog tables pushes down into 1 query!
        q = <<-SQL
          SELECT p.name, SUM(o.amount) AS total
          FROM fed.public.pro_users p
          INNER JOIN fed.public.orders o ON p.id = o.user_id
          GROUP BY p.name
          ORDER BY name ASC
        SQL

        phys = session.create_physical_plan(session.sql(q))
        phys.explain.should contain("FederatedPlanExec")
        phys.explain.should_not contain("HashJoinExec")

        batches = session.collect(session.sql(q))
        begin
          rows = [] of {String?, Float64?}
          batches.each do |b|
            nc = b["name"].as(Arrow::Utf8ViewArray)
            tc = b["total"].as(Arrow::Float64Array)
            b.row_count.times { |i| rows << {nc[i], tc[i]} }
          end
          rows.should eq([{"Alice", 200.0}, {"Carol", 200.0}])
        ensure
          batches.each(&.release)
        end

        # Refresh discovers newly created tables dynamically
        db.exec("CREATE TABLE regions (code TEXT NOT NULL)")
        cat.refresh
        sp.table_names.should contain("regions")
      ensure
        db.close
      end
    end
  end

  it "supports custom SQL query providers (register_sqlite_query and register_postgres_query)" do
    with_checked_pool do |pool|
      db = setup_sqlite_fed_db
      begin
        session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
        qtbl = session.register_sqlite_query(
          "high_earners",
          db,
          "SELECT name, score FROM users WHERE active = ? AND score IS NOT NULL",
          params: [1_i64] of DB::Any
        )

        qtbl.schema.column_names.should eq(["name", "score"])
        qtbl.schema.field("score").data_type.should eq(Arrow::DataType.float64)

        batches = session.collect(
          session.sql("SELECT name FROM high_earners WHERE score >= 90 ORDER BY name ASC")
        )
        begin
          names = [] of String?
          batches.each do |b|
            nc = b["name"].as(Arrow::Utf8ViewArray)
            b.row_count.times { |i| names << nc[i] }
          end
          names.should eq(["Alice", "Eve"])
        ensure
          batches.each(&.release)
        end

        # Postgres custom SQL query renumbers outer filter parameters after inner $1
        pg_schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("score", Arrow::DataType.float64, nullable: false),
        ])
        pg_q = session.register_postgres_query(
          "pg_custom",
          "postgres://localhost:5432/nonexistent",
          "SELECT id, score FROM users WHERE tier = $1",
          params: ["pro"] of DB::Any,
          schema: pg_schema
        )
        session.create_physical_plan(session.sql("SELECT id FROM pg_custom WHERE score >= 80 LIMIT 5"))
        pushed = pg_q.last_pushed_sql.not_nil!
        pushed.should contain("WHERE tier = $1")
        pushed.should contain(%("score" >= $2))
        pushed.should contain("LIMIT 5")
        pg_q.last_pushed_params.should eq(["pro", 80_i64] of DB::Any)
        pg_q.close
      ensure
        db.close
      end
    end
  end

  it "synchronizes concurrent scan() calls safely on DbTableProvider" do
    with_checked_pool do |pool|
      db = setup_sqlite_fed_db
      begin
        tbl = Colonnade::Federation::SqliteTable.new(db, "users")
        done = Channel(Nil).new(8)
        8.times do |i|
          spawn do
            20.times do |j|
              tbl.scan([0, 1], [col("id").eq((i * 20 + j).to_i64)] of Colonnade::LogicalExpr, 5_i64)
              _ = tbl.last_pushed_sql
              _ = tbl.last_pushed_params
            end
            done.send(nil)
          end
        end
        8.times { done.receive }
        tbl.last_pushed_sql.not_nil!.should contain("LIMIT 5")
      ensure
        db.close
      end
    end
  end
end

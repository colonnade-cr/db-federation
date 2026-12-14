require "file_utils"
require "./spec_helper"

include Querious::DSL

private def setup_sqlite_users_db : DB::Database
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

  rows = [
    {1_i64, "Alice", "pro", 95.5, 1, "us-east"},
    {2_i64, "Bob", "free", 60.0, 1, "eu-west"},
    {3_i64, "Carol", "pro", 82.0, 1, nil},
    {4_i64, "Dave", "pro", 75.0, 0, "us-west"},
    {5_i64, "Eve", "pro", 91.0, 1, "ap-south"},
    {6_i64, "Frank", "enterprise", nil, 1, "us-east"},
  ]
  rows.each do |id, name, tier, score, active, region|
    db.exec(
      "INSERT INTO users (id, name, tier, score, active, region) VALUES (?, ?, ?, ?, ?, ?)",
      id, name, tier, score, active, region
    )
  end
  db
end

describe Querious::Federation::SqlPushdown do
  it "translates comparison, logical, arithmetic, NOT, and IS NULL predicates for SQLite (?)" do
    expr = col("tier").eq("pro")
      .and(col("score").gte(80.0))
      .and(col("region").is_not_null)
      .and((col("bonus") + 10_i64).gt(25_i64).or(col("vip").eq(true)))
      .and(col("archived").eq(true).not)

    where_sql, params, fully_pushed = Querious::Federation::SqlPushdown.translate_filters(
      [expr],
      Querious::Federation::SqlDialectKind::Sqlite
    )

    fully_pushed.should be_true
    where_sql.should eq(
      %(("tier" = ?) AND ("score" >= ?) AND ("region" IS NOT NULL) AND ((("bonus" + ?) > ?) OR ("vip" = ?)) AND (NOT ("archived" = ?)))
    )
    params.should eq(["pro", 80.0, 10_i64, 25_i64, true, true] of DB::Any)
  end

  it "translates parameterized predicates with $1, $2, ... placeholders for PostgreSQL" do
    filters = [
      col("tier").eq("pro"),
      col("score").gte(80_i64).and(col("score").lt(100_i64)),
      col("deleted_at").is_null,
    ]

    sql, params, fully_pushed = Querious::Federation::SqlPushdown.build_select(
      "public.users",
      ["id", "name"],
      filters,
      25_i64,
      Querious::Federation::SqlDialectKind::Postgres
    )

    fully_pushed.should be_true
    sql.should eq(
      %(SELECT "id", "name" FROM "public"."users" WHERE ("tier" = $1) AND ("score" >= $2) AND ("score" < $3) AND ("deleted_at" IS NULL) LIMIT 25)
    )
    params.should eq(["pro", 80_i64, 100_i64] of DB::Any)
  end

  it "skips unsupported expressions cleanly without corrupting parameters or pushing unsafe LIMIT" do
    udf = Querious::BlockScalarUDF.new("is_special", Querious::Columnar::DataType.boolean) do |args, pool|
      Querious::Columnar::BooleanArray.from_values(Array(Bool).new(args[0].length, true), pool: pool)
    end
    unsupported = Querious::ScalarUdfExpr.new(udf, [col("name")] of Querious::LogicalExpr)
    mixed_or = col("tier").eq("pro").or(unsupported)
    supported = col("score").gt(50_i64)

    sql, params, fully_pushed = Querious::Federation::SqlPushdown.build_select(
      "users",
      ["id", "name"],
      [mixed_or, supported],
      10_i64,
      Querious::Federation::SqlDialectKind::Postgres
    )

    fully_pushed.should be_false
    # Parameters from the skipped `mixed_or` branch ("pro") MUST be rolled back so $1 binds 50!
    sql.should eq(%(SELECT "id", "name" FROM "users" WHERE ("score" > $1)))
    params.should eq([50_i64] of DB::Any)
  end

  it "emits SELECT 1 for empty column projections and safely escapes quotes in identifiers" do
    sql, params, fully_pushed = Querious::Federation::SqlPushdown.build_select(
      %(odd"table),
      [] of String,
      [col(%(weird"col)).neq("x")],
      5_i64,
      Querious::Federation::SqlDialectKind::Sqlite
    )

    fully_pushed.should be_true
    sql.should eq(%(SELECT 1 FROM "odd""table" WHERE ("weird""col" != ?) LIMIT 5))
    params.should eq(["x"] of DB::Any)
  end
end

describe Querious::Federation::DbTableProvider do
  it "auto-introspects SQLite schema via PRAGMA table_info and decodes all types including NULLs" do
    with_checked_pool do |pool|
      db = setup_sqlite_users_db
      begin
        db.exec <<-SQL
          CREATE TABLE typed_sample (
            c_i64 INTEGER NOT NULL,
            c_i32 INT32,
            c_f64 REAL,
            c_f32 FLOAT32,
            c_bool BOOLEAN,
            c_str TEXT
          )
        SQL
        db.exec("INSERT INTO typed_sample VALUES (?, ?, ?, ?, ?, ?)", 100_i64, 42, 3.14, 1.5, 1, "hello")
        db.exec("INSERT INTO typed_sample VALUES (?, ?, ?, ?, ?, ?)", 200_i64, nil, nil, nil, nil, nil)

        env = Querious::RuntimeEnv.new(memory_pool: pool)
        session = Querious::Session.new(runtime_env: env)
        tbl = session.register_sqlite("typed_sample", db, "typed_sample", batch_size: 1)

        schema = tbl.schema
        schema.column_names.should eq(["c_i64", "c_i32", "c_f64", "c_f32", "c_bool", "c_str"])
        schema[0].data_type.should eq(Querious::Columnar::DataType.int64)
        schema[0].nullable?.should be_false
        schema[1].data_type.should eq(Querious::Columnar::DataType.int32)
        schema[1].nullable?.should be_true
        schema[2].data_type.should eq(Querious::Columnar::DataType.float64)
        schema[3].data_type.should eq(Querious::Columnar::DataType.float32)
        schema[4].data_type.should eq(Querious::Columnar::DataType.boolean)
        schema[5].data_type.should eq(Querious::Columnar::DataType.utf8_view)

        batches = session.collect(session.sql("SELECT c_i64, c_i32, c_f64, c_f32, c_bool, c_str FROM typed_sample"))
        begin
          # batch_size: 1 over 2 rows should stream 2 batches
          batches.size.should eq(2)

          b0 = batches[0]
          b0["c_i64"].as(Querious::Columnar::Int64Array)[0].should eq(100_i64)
          b0["c_i32"].as(Querious::Columnar::Int32Array)[0].should eq(42_i32)
          b0["c_f64"].as(Querious::Columnar::Float64Array)[0].should eq(3.14)
          b0["c_f32"].as(Querious::Columnar::Float32Array)[0].should eq(1.5_f32)
          b0["c_bool"].as(Querious::Columnar::BooleanArray)[0].should eq(true)
          b0["c_str"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("hello")

          b1 = batches[1]
          b1["c_i64"].as(Querious::Columnar::Int64Array)[0].should eq(200_i64)
          b1["c_i32"].as(Querious::Columnar::Int32Array)[0].should be_nil
          b1["c_f64"].as(Querious::Columnar::Float64Array)[0].should be_nil
          b1["c_f32"].as(Querious::Columnar::Float32Array)[0].should be_nil
          b1["c_bool"].as(Querious::Columnar::BooleanArray)[0].should be_nil
          b1["c_str"].as(Querious::Columnar::Utf8ViewArray)[0].should be_nil
        ensure
          batches.each(&.release)
        end
      ensure
        db.close
      end
    end
  end

  it "pushes projection, filter (WHERE tier = 'pro' AND score >= 80), and LIMIT into SQLite" do
    with_checked_pool do |pool|
      db = setup_sqlite_users_db
      begin
        env = Querious::RuntimeEnv.new(memory_pool: pool)
        session = Querious::Session.new(runtime_env: env)
        users_tbl = session.register_sqlite("users", db, "users", batch_size: 2)

        batches = session.collect(
          session.sql("SELECT name, score FROM users WHERE tier = 'pro' AND score >= 80 LIMIT 2")
        )
        begin
          pushed = users_tbl.last_pushed_sql.not_nil!
          pushed.should contain("SELECT ")
          pushed.should contain(%("name"))
          pushed.should contain(%("score"))
          # Unprojected & unreferenced columns must be pruned from the remote SQL query
          pushed.should_not contain(%("id"))
          pushed.should_not contain(%("active"))
          pushed.should_not contain(%("region"))
          pushed.should contain("WHERE ")
          pushed.should contain(%("tier" = ?))
          pushed.should contain(%("score" >= ?))
          pushed.should contain("LIMIT 2")
          users_tbl.last_pushed_params.should eq(["pro", 80_i64] of DB::Any)

          names = [] of String?
          scores = [] of Float64?
          batches.each do |b|
            name_col = b["name"].as(Querious::Columnar::Utf8ViewArray)
            score_col = b["score"].as(Querious::Columnar::Float64Array)
            b.row_count.times do |i|
              names << name_col[i]
              scores << score_col[i]
            end
          end

          names.size.should eq(2)
          names.should eq(["Alice", "Carol"])
          scores.should eq([95.5, 82.0])
        ensure
          batches.each(&.release)
        end
      ensure
        db.close
      end
    end
  end

  it "supports partial pushdown with residual UDF filter and IS NULL / COUNT(*) queries" do
    with_checked_pool do |pool|
      db = setup_sqlite_users_db
      begin
        env = Querious::RuntimeEnv.new(memory_pool: pool)
        session = Querious::Session.new(runtime_env: env)
        users_tbl = session.register_sqlite("users", db, "users")

        # Register a UDF that cannot be pushed down to SQLite
        session.register_udf("starts_with_a", Querious::Columnar::DataType.boolean, nullable: false) do |args, mem_pool|
          arr = args[0].as(Querious::Columnar::Utf8ViewArray)
          vals = Array(Bool).new(arr.length) { |i| (arr[i] || "").starts_with?("A") }
          Querious::Columnar::BooleanArray.from_values(vals, pool: mem_pool)
        end

        # Mixed filter: `tier = 'pro'` pushed down to SQLite, `starts_with_a(name)` stays residual
        batches = session.collect(
          session.sql("SELECT id, name FROM users WHERE tier = 'pro' AND starts_with_a(name)")
        )
        begin
          pushed = users_tbl.last_pushed_sql.not_nil!
          pushed.should contain(%("tier" = ?))
          pushed.should_not contain("starts_with_a")
          users_tbl.last_pushed_params.should eq(["pro"] of DB::Any)

          ids = [] of Int64?
          names = [] of String?
          batches.each do |b|
            id_col = b["id"].as(Querious::Columnar::Int64Array)
            name_col = b["name"].as(Querious::Columnar::Utf8ViewArray)
            b.row_count.times do |i|
              ids << id_col[i]
              names << name_col[i]
            end
          end
          ids.should eq([1_i64])
          names.should eq(["Alice"])
        ensure
          batches.each(&.release)
        end

        # IS NULL pushdown
        null_batches = session.collect(session.sql("SELECT name FROM users WHERE region IS NULL"))
        begin
          users_tbl.last_pushed_sql.not_nil!.should contain(%("region" IS NULL))
          names = [] of String?
          null_batches.each do |b|
            c = b["name"].as(Querious::Columnar::Utf8ViewArray)
            b.row_count.times { |i| names << c[i] }
          end
          names.should eq(["Carol"])
        ensure
          null_batches.each(&.release)
        end

        # COUNT(*) with zero-column projection pushdown
        count_batches = session.collect(session.sql("SELECT COUNT(*) AS cnt FROM users WHERE tier = 'pro'"))
        begin
          count_batches.size.should eq(1)
          count_batches[0]["cnt"].as(Querious::Columnar::Int64Array)[0].should eq(4_i64)
        ensure
          count_batches.each(&.release)
        end
      ensure
        db.close
      end
    end
  end

  it "joins a live streaming ChannelTable of events against a federated SqliteTable via SQL JOIN" do
    with_checked_pool do |pool|
      db = setup_sqlite_users_db
      begin
        env = Querious::RuntimeEnv.new(memory_pool: pool)
        session = Querious::Session.new(runtime_env: env)
        users_tbl = session.register_sqlite("users", db, "users", batch_size: 2)

        event_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("event_id", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("user_id", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("action", Querious::Columnar::DataType.utf8_view, nullable: false),
        ])

        ch = Channel(Querious::StreamMessage).new(4)
        session.register_stream("events", event_schema, ch)

        # Feed two live streaming micro-batches asynchronously
        spawn do
          b1 = Querious::Columnar::RecordBatch.new(
            event_schema,
            [
              Querious::Columnar::Int64Array.from_values([101_i64, 102_i64], pool: pool),
              Querious::Columnar::Int64Array.from_values([1_i64, 3_i64], pool: pool),
              Querious::Columnar::Utf8ViewArray.from_values(["purchase", "upgrade"], pool: pool),
            ] of Querious::Columnar::ColumnArray
          )
          ch.send(b1)

          b2 = Querious::Columnar::RecordBatch.new(
            event_schema,
            [
              Querious::Columnar::Int64Array.from_values([103_i64, 104_i64], pool: pool),
              Querious::Columnar::Int64Array.from_values([2_i64, 5_i64], pool: pool),
              Querious::Columnar::Utf8ViewArray.from_values(["click", "purchase"], pool: pool),
            ] of Querious::Columnar::ColumnArray
          )
          ch.send(b2)
          ch.send(Querious::EndOfStream.new)
        end

        query = <<-SQL
          SELECT events.event_id, events.action, users.name, users.tier, users.score
          FROM events
          JOIN users ON events.user_id = users.id
        SQL

        batches = session.collect(session.sql(query))
        begin
          # Projection pushdown should prune unused `active` and `region` columns from SQLite!
          pushed = users_tbl.last_pushed_sql.not_nil!
          pushed.should contain(%("id"))
          pushed.should contain(%("name"))
          pushed.should contain(%("tier"))
          pushed.should contain(%("score"))
          pushed.should_not contain(%("active"))
          pushed.should_not contain(%("region"))

          enriched = [] of {Int64?, String?, String?, String?, Float64?}
          batches.each do |b|
            eid = b["event_id"].as(Querious::Columnar::Int64Array)
            act = b["action"].as(Querious::Columnar::Utf8ViewArray)
            uname = b["name"].as(Querious::Columnar::Utf8ViewArray)
            tier = b["tier"].as(Querious::Columnar::Utf8ViewArray)
            score = b["score"].as(Querious::Columnar::Float64Array)
            b.row_count.times do |i|
              enriched << {eid[i], act[i], uname[i], tier[i], score[i]}
            end
          end

          enriched.should eq([
            {101_i64, "purchase", "Alice", "pro", 95.5},
            {102_i64, "upgrade", "Carol", "pro", 82.0},
            {103_i64, "click", "Bob", "free", 60.0},
            {104_i64, "purchase", "Eve", "pro", 91.0},
          ])
        ensure
          batches.each(&.release)
        end
      ensure
        db.close
      end
    end
  end

  it "opens a SQLite file URI lazily, closes cleanly, and leaks zero memory on early stream cancel" do
    tmp_path = File.tempname("querious_db_fed", ".sqlite3")
    begin
      DB.open("sqlite3://#{tmp_path}") do |seed_db|
        seed_db.exec("CREATE TABLE items (id INTEGER NOT NULL, label TEXT NOT NULL)")
        20.times do |i|
          seed_db.exec("INSERT INTO items (id, label) VALUES (?, ?)", i.to_i64, "item_#{i}")
        end
      end

      with_checked_pool do |pool|
        env = Querious::RuntimeEnv.new(memory_pool: pool)
        session = Querious::Session.new(runtime_env: env)
        tbl = session.register_sqlite("items", "sqlite3://#{tmp_path}", "items", batch_size: 2)
        begin
          stream = session.execute_stream(session.sql("SELECT id, label FROM items"))
          begin
            first = stream.next_message.as(Querious::Columnar::RecordBatch)
            begin
              first.row_count.should eq(2)
              first["id"].as(Querious::Columnar::Int64Array)[0].should eq(0_i64)
            ensure
              first.release
            end
          ensure
            # Early close mid-stream must drain & release any buffered off-GC batches!
            stream.close
          end
        ensure
          tbl.close
        end
      end
    ensure
      File.delete?(tmp_path)
    end
  end

  it "generates PostgreSQL $1/$2 pushed-down SQL via register_postgres with explicit schema" do
    with_checked_pool do |pool|
      env = Querious::RuntimeEnv.new(memory_pool: pool)
      session = Querious::Session.new(runtime_env: env)

      pg_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("tier", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("score", Querious::Columnar::DataType.float64, nullable: true),
      ])

      pg_tbl = session.register_postgres(
        "pg_users",
        "postgres://localhost:5432/nonexistent",
        "analytics.users",
        schema: pg_schema
      )

      # Planning alone does not connect to PostgreSQL and records exact pushed SQL
      phys = session.create_physical_plan(
        session.sql("SELECT name FROM pg_users WHERE tier = 'pro' AND score >= 90 LIMIT 5")
      )

      pushed = pg_tbl.last_pushed_sql.not_nil!
      pushed.should contain(%(FROM "analytics"."users"))
      pushed.should contain(%("name"))
      pushed.should_not contain(%("id"))
      pushed.should contain(%("tier" = $1))
      pushed.should contain(%("score" >= $2))
      pushed.should contain("LIMIT 5")
      pg_tbl.last_pushed_params.should eq(["pro", 90_i64] of DB::Any)
      phys.explain.should contain("DbScanExec")
      pg_tbl.close
    end
  end

  it "handles empty query results, missing tables, and releases memory cleanly on decode error" do
    with_checked_pool do |pool|
      db = setup_sqlite_users_db
      begin
        env = Querious::RuntimeEnv.new(memory_pool: pool)
        session = Querious::Session.new(runtime_env: env)
        session.register_sqlite("users", db, "users")

        # Empty result set
        empty_batches = session.collect(session.sql("SELECT id, name FROM users WHERE tier = 'nonexistent'"))
        empty_batches.should be_empty

        # Missing table raises SchemaError on introspection
        missing = Querious::Federation::SqliteTable.new(db, "does_not_exist")
        expect_raises(Querious::SchemaError) { missing.schema }

        # Decode error mid-batch releases all partially-built column builders cleanly
        db.exec("CREATE TABLE bad_rows (id INTEGER, num TEXT)")
        db.exec("INSERT INTO bad_rows VALUES (1, '10'), (2, 'not_a_number')")
        bad_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("num", Querious::Columnar::DataType.int64, nullable: false),
        ])
        session.register_sqlite("bad_rows", db, "bad_rows", schema: bad_schema, batch_size: 10)
        expect_raises(ArgumentError) do
          session.collect(session.sql("SELECT id, num FROM bad_rows"))
        end
      ensure
        db.close
      end
    end
  end
end

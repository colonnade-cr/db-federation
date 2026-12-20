# Standalone live PostgreSQL 17 + SQLite federated interoperability validation suite
# for `querious-db-federation`.
#
# Run from `shards/querious-db-federation`:
#   crystal run -Dexecution_context interop/validate.cr
#
# Optional environment overrides:
#   CONTAINER_CLI   - force `docker` or `container` (auto-detected by default)
#   POSTGRES_IMAGE  - container image (default: postgres:17-alpine)

require "db"
require "pg"
require "socket"
require "sqlite3"
require "../src/querious-db-federation"

POSTGRES_IMAGE = ENV["POSTGRES_IMAGE"]? || "postgres:17-alpine"
PG_USER        = "postgres"
PG_PASSWORD    = "querious"
PG_DB          = "fedtest"

class ValidationRunner
  getter passed = 0
  getter failed = 0
  getter failures = [] of String

  def section(name : String, &) : Nil
    print "  [RUN ] #{name} ... "
    STDOUT.flush
    t0 = Time.instant
    begin
      yield
      elapsed_ms = (Time.instant - t0).total_milliseconds.round(1)
      @passed += 1
      puts "PASS (#{elapsed_ms}ms)"
    rescue ex
      elapsed_ms = (Time.instant - t0).total_milliseconds.round(1)
      @failed += 1
      msg = "#{name}: #{ex.class}: #{ex.message}"
      @failures << msg
      puts "FAIL (#{elapsed_ms}ms)"
      puts "         #{ex.class}: #{ex.message}"
      if bt = ex.backtrace?
        bt.first(8).each { |line| puts "           #{line}" }
      end
    end
    STDOUT.flush
  end

  def assert(cond : Bool, msg : String) : Nil
    raise "Assertion failed: #{msg}" unless cond
  end

  def assert_eq(actual, expected, msg : String = "") : Nil
    unless actual == expected
      prefix = msg.empty? ? "" : "#{msg}: "
      raise "Assertion failed: #{prefix}expected #{expected.inspect}, got #{actual.inspect}"
    end
  end

  def assert_close(actual : Float64?, expected : Float64, delta : Float64 = 1e-6, msg : String = "") : Nil
    if actual.nil? || (actual - expected).abs > delta
      prefix = msg.empty? ? "" : "#{msg}: "
      raise "Assertion failed: #{prefix}expected #{expected} +/- #{delta}, got #{actual.inspect}"
    end
  end
end

def run_cmd(cmd : String, args : Array(String)) : {Int32, String, String}
  out_io = IO::Memory.new
  err_io = IO::Memory.new
  status = Process.run(cmd, args, output: out_io, error: err_io)
  {status.exit_code, out_io.to_s, err_io.to_s}
end

def detect_container_cli : String
  if env_cli = ENV["CONTAINER_CLI"]?
    cli = env_cli.strip
    return cli unless cli.empty?
  end
  if Process.find_executable("docker")
    code, _, _ = run_cmd("docker", ["info"])
    return "docker" if code == 0
  end
  if Process.find_executable("container")
    code, _, _ = run_cmd("container", ["ls"])
    return "container" if code == 0
  end
  raise "No container CLI found (tried `docker` and `container`; set CONTAINER_CLI to override)"
end

def find_free_port : Int32
  server = TCPServer.new("127.0.0.1", 0)
  port = server.local_address.port
  server.close
  port
end

def wait_for_postgres(uri : String, timeout : Time::Span = 45.seconds) : Nil
  deadline = Time.instant + timeout
  last_err = "no connection yet"

  while Time.instant < deadline
    begin
      DB.open(uri) do |db|
        val = db.scalar("SELECT 1").as(Int32 | Int64)
        return if val == 1
      end
    rescue ex
      last_err = "#{ex.class}: #{ex.message}"
    end
    sleep(250.milliseconds)
  end
  raise "Timed out waiting for PostgreSQL at #{uri} (last error: #{last_err})"
end

def seed_postgres(uri : String) : Nil
  DB.open(uri) do |db|
    db.exec <<-SQL
      CREATE TABLE pg_customers (
        customer_id INTEGER NOT NULL PRIMARY KEY,
        account_num BIGINT NOT NULL,
        name TEXT NOT NULL,
        region_code TEXT,
        credit_limit DOUBLE PRECISION,
        active BOOLEAN NOT NULL
      )
    SQL

    customers = [
      {1, 10_000_000_001_i64, "Alice", "us-east", 5000.5, true},
      {2, 10_000_000_002_i64, "Bob", "eu-west", 2500.0, true},
      {3, 10_000_000_003_i64, "Carol", nil, 4000.25, true},
      {4, 10_000_000_004_i64, "Dave", "us-west", nil, false},
      {5, 10_000_000_005_i64, "Eve", "ap-south", 7500.0, true},
      {6, 10_000_000_006_i64, "Frank", "us-east", 1500.75, true},
    ]
    customers.each do |cid, acct, name, region, credit, active|
      db.exec(
        "INSERT INTO pg_customers (customer_id, account_num, name, region_code, credit_limit, active) VALUES ($1, $2, $3, $4, $5, $6)",
        cid, acct, name, region, credit, active,
      )
    end

    db.exec <<-SQL
      CREATE TABLE pg_orders (
        order_id BIGINT NOT NULL PRIMARY KEY,
        customer_id INTEGER NOT NULL,
        region_code TEXT,
        amount DOUBLE PRECISION,
        status TEXT NOT NULL,
        rush BOOLEAN
      )
    SQL

    orders = [
      {1001_i64, 1, "us-east", 120.50, "paid", true},
      {1002_i64, 1, "us-east", 79.50, "paid", false},
      {1003_i64, 2, "eu-west", 250.00, "paid", false},
      {1004_i64, 3, "us-east", 310.25, "paid", nil},
      {1005_i64, 4, "us-west", nil, "pending", false},
      {1006_i64, 5, "ap-south", 400.00, "paid", true},
      {1007_i64, 6, "us-east", 90.00, "cancelled", false},
      {1008_i64, 2, "eu-west", 150.00, "paid", true},
    ]
    orders.each do |oid, cid, region, amount, status, rush|
      db.exec(
        "INSERT INTO pg_orders (order_id, customer_id, region_code, amount, status, rush) VALUES ($1, $2, $3, $4, $5, $6)",
        oid, cid, region, amount, status, rush,
      )
    end
  end
end

def seed_sqlite(path : String) : Nil
  DB.open("sqlite3://#{path}") do |db|
    db.exec <<-SQL
      CREATE TABLE sq_regions (
        region_code TEXT NOT NULL PRIMARY KEY,
        region_name TEXT NOT NULL,
        tax_rate REAL NOT NULL,
        eu_member BOOLEAN NOT NULL
      )
    SQL

    [
      {"us-east", "US East", 0.08, 0},
      {"us-west", "US West", 0.09, 0},
      {"eu-west", "EU West", 0.20, 1},
      {"ap-south", "AP South", 0.10, 0},
    ].each do |code, name, tax, eu|
      db.exec(
        "INSERT INTO sq_regions (region_code, region_name, tax_rate, eu_member) VALUES (?, ?, ?, ?)",
        code, name, tax, eu,
      )
    end

    db.exec <<-SQL
      CREATE TABLE sq_discounts (
        region_code TEXT NOT NULL,
        min_amount REAL NOT NULL,
        discount_pct REAL NOT NULL,
        promo_code TEXT
      )
    SQL

    [
      {"us-east", 100.0, 0.05, "EAST5"},
      {"eu-west", 200.0, 0.10, "EU10"},
      {"ap-south", 300.0, 0.15, nil},
    ].each do |code, min_amt, disc, promo|
      db.exec(
        "INSERT INTO sq_discounts (region_code, min_amount, discount_pct, promo_code) VALUES (?, ?, ?, ?)",
        code, min_amt, disc, promo,
      )
    end
  end
end

def read_logical_indices(batch : Querious::Columnar::RecordBatch) : Array(Int32)
  if sel = batch.selection
    Array(Int32).new(sel.length) { |i| sel[i].to_i32 }
  else
    Array(Int32).new(batch.row_count) { |i| i }
  end
end

cli = detect_container_cli
port = find_free_port
pg_uri = "postgres://#{PG_USER}:#{PG_PASSWORD}@127.0.0.1:#{port}/#{PG_DB}"
sqlite_path = File.tempname("querious_db_fed_interop", ".sqlite3")
sqlite_uri = "sqlite3://#{sqlite_path}"
container_name = "querious-pg-fed-interop-#{Process.pid}-#{Random.rand(100_000)}"

puts "=== querious-db-federation Live PostgreSQL 17 + SQLite Interop Validation ==="
puts "Container CLI : #{cli}"
puts "Image         : #{POSTGRES_IMAGE}"
puts "PostgreSQL    : 127.0.0.1:#{port}/#{PG_DB}"
puts "SQLite        : #{sqlite_path}"
STDOUT.flush

run_cmd(cli, ["rm", "-f", container_name])
code, out_s, err_s = run_cmd(
  cli,
  [
    "run", "-d", "--rm",
    "--name", container_name,
    "-p", "127.0.0.1:#{port}:5432",
    "-e", "POSTGRES_PASSWORD=#{PG_PASSWORD}",
    "-e", "POSTGRES_USER=#{PG_USER}",
    "-e", "POSTGRES_DB=#{PG_DB}",
    POSTGRES_IMAGE,
  ],
)
unless code == 0
  STDERR.puts "Failed to start PostgreSQL container via `#{cli}` (exit=#{code}): #{err_s} #{out_s}"
  exit 1
end

runner = ValidationRunner.new
pg_cat : Querious::Federation::DatabaseCatalogProvider? = nil
sq_cat : Querious::Federation::DatabaseCatalogProvider? = nil

begin
  wait_for_postgres(pg_uri, timeout: 45.seconds)
  seed_postgres(pg_uri)
  seed_sqlite(sqlite_path)

  pool = Querious::Columnar::MemoryPool.new
  session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

  pg_cat = session.register_postgres_catalog("pg", pg_uri)
  sq_cat = session.register_sqlite_catalog("sq", sqlite_uri)

  # 1. Auto-introspection of tables & column schemas from both live PostgreSQL and SQLite
  runner.section("1. Auto-introspection of tables & column schemas (PostgreSQL 17 + SQLite)") do
    pg_catalog = pg_cat.not_nil!
    sq_catalog = sq_cat.not_nil!

    runner.assert(pg_catalog.schema_names.includes?("public"), "pg catalog should discover public schema")
    pg_pub = pg_catalog.schema?("public").not_nil!
    runner.assert_eq(pg_pub.table_names, ["pg_customers", "pg_orders"], "pg public tables")

    cust_tbl = pg_pub.table?("pg_customers").not_nil!.as(Querious::Federation::PostgresTable)
    cust_schema = cust_tbl.schema
    runner.assert_eq(
      cust_schema.column_names,
      ["customer_id", "account_num", "name", "region_code", "credit_limit", "active"],
      "pg_customers column names",
    )
    runner.assert_eq(cust_schema.field("customer_id").data_type, Querious::Columnar::DataType.int32, "pg INTEGER -> Int32")
    runner.assert_eq(cust_schema.field("customer_id").nullable?, false, "pg_customers.customer_id NOT NULL")
    runner.assert_eq(cust_schema.field("account_num").data_type, Querious::Columnar::DataType.int64, "pg BIGINT -> Int64")
    runner.assert_eq(cust_schema.field("name").data_type, Querious::Columnar::DataType.utf8_view, "pg TEXT -> Utf8View")
    runner.assert_eq(cust_schema.field("region_code").nullable?, true, "pg_customers.region_code nullable")
    runner.assert_eq(cust_schema.field("credit_limit").data_type, Querious::Columnar::DataType.float64, "pg DOUBLE PRECISION -> Float64")
    runner.assert_eq(cust_schema.field("credit_limit").nullable?, true, "pg_customers.credit_limit nullable")
    runner.assert_eq(cust_schema.field("active").data_type, Querious::Columnar::DataType.boolean, "pg BOOLEAN -> Boolean")
    runner.assert_eq(cust_schema.field("active").nullable?, false, "pg_customers.active NOT NULL")

    ord_tbl = pg_pub.table?("pg_orders").not_nil!.as(Querious::Federation::PostgresTable)
    ord_schema = ord_tbl.schema
    runner.assert_eq(
      ord_schema.column_names,
      ["order_id", "customer_id", "region_code", "amount", "status", "rush"],
      "pg_orders column names",
    )
    runner.assert_eq(ord_schema.field("order_id").data_type, Querious::Columnar::DataType.int64, "pg_orders.order_id BIGINT")
    runner.assert_eq(ord_schema.field("customer_id").data_type, Querious::Columnar::DataType.int32, "pg_orders.customer_id INTEGER")
    runner.assert_eq(ord_schema.field("amount").data_type, Querious::Columnar::DataType.float64, "pg_orders.amount DOUBLE PRECISION")
    runner.assert_eq(ord_schema.field("rush").data_type, Querious::Columnar::DataType.boolean, "pg_orders.rush BOOLEAN")
    runner.assert_eq(ord_schema.field("rush").nullable?, true, "pg_orders.rush nullable")

    sq_pub = sq_catalog.schema?("public").not_nil!
    runner.assert_eq(sq_pub.table_names, ["sq_discounts", "sq_regions"], "sqlite public tables")

    reg_tbl = sq_pub.table?("sq_regions").not_nil!.as(Querious::Federation::SqliteTable)
    reg_schema = reg_tbl.schema
    runner.assert_eq(reg_schema.column_names, ["region_code", "region_name", "tax_rate", "eu_member"], "sq_regions columns")
    runner.assert_eq(reg_schema.field("tax_rate").data_type, Querious::Columnar::DataType.float64, "sqlite REAL -> Float64")
    runner.assert_eq(reg_schema.field("eu_member").data_type, Querious::Columnar::DataType.boolean, "sqlite BOOLEAN -> Boolean")

    disc_tbl = sq_pub.table?("sq_discounts").not_nil!.as(Querious::Federation::SqliteTable)
    disc_schema = disc_tbl.schema
    runner.assert_eq(disc_schema.column_names, ["region_code", "min_amount", "discount_pct", "promo_code"], "sq_discounts columns")
    runner.assert_eq(disc_schema.field("promo_code").nullable?, true, "sq_discounts.promo_code nullable")
  end

  # 2. Single-source SQL against PostgreSQL: WHERE, projection, LIMIT pushdown & NULLs
  runner.section("2. PostgreSQL single-source filter/projection/LIMIT pushdown & NULLs") do
    pg_pub = pg_cat.not_nil!.schema?("public").not_nil!
    cust_tbl = pg_pub.table?("pg_customers").not_nil!.as(Querious::Federation::PostgresTable)

    sql_push = <<-SQL
      SELECT name, credit_limit, active
      FROM pg.public.pg_customers
      WHERE active = true AND credit_limit >= 2500.0
      LIMIT 3
    SQL

    phys = session.create_physical_plan(session.sql(sql_push))
    runner.assert(phys.explain.includes?("DbScanExec"), "expected DbScanExec in EXPLAIN: #{phys.explain}")
    pushed = cust_tbl.last_pushed_sql.not_nil!
    runner.assert(pushed.includes?(%("name")), "pushed SQL projects name: #{pushed}")
    runner.assert(pushed.includes?(%("credit_limit")), "pushed SQL projects credit_limit: #{pushed}")
    runner.assert(pushed.includes?(%("active")), "pushed SQL projects active: #{pushed}")
    runner.assert(!pushed.includes?(%("account_num")), "pushed SQL prunes unprojected account_num: #{pushed}")
    runner.assert(!pushed.includes?(%("region_code")), "pushed SQL prunes unprojected region_code: #{pushed}")
    runner.assert(pushed.includes?("WHERE "), "pushed SQL includes WHERE: #{pushed}")
    runner.assert(pushed.includes?("$1") && pushed.includes?("$2"), "pushed SQL uses Postgres $1/$2 placeholders: #{pushed}")
    runner.assert(pushed.includes?("LIMIT 3"), "pushed SQL includes LIMIT 3: #{pushed}")
    runner.assert_eq(cust_tbl.last_pushed_params, [true, 2500.0] of DB::Any, "pushed params")

    batches = session.collect(session.sql(sql_push))
    begin
      got = [] of {String?, Float64?, Bool?}
      batches.each do |b|
        names = b["name"].as(Querious::Columnar::Utf8ViewArray)
        limits = b["credit_limit"].as(Querious::Columnar::Float64Array)
        actives = b["active"].as(Querious::Columnar::BooleanArray)
        read_logical_indices(b).each do |i|
          got << {names[i], limits[i], actives[i]}
        end
      end
      runner.assert_eq(got.size, 3, "LIMIT 3 returns exactly 3 rows")
      got.each do |_, lim, act|
        runner.assert_eq(act, true, "filtered active=true")
        runner.assert(!lim.nil? && lim >= 2500.0, "filtered credit_limit >= 2500.0")
      end
    ensure
      batches.each(&.release)
    end

    # NULL handling + ORDER BY pushdown into FederatedPlanExec
    sql_nulls = <<-SQL
      SELECT customer_id, account_num, name, region_code, credit_limit, active
      FROM pg.public.pg_customers
      WHERE region_code IS NULL OR credit_limit IS NULL
      ORDER BY customer_id ASC
    SQL
    phys_nulls = session.create_physical_plan(session.sql(sql_nulls))
    runner.assert(phys_nulls.explain.includes?("FederatedPlanExec"), "expected FederatedPlanExec for PG ORDER BY: #{phys_nulls.explain}")
    pushed_nulls = cust_tbl.last_pushed_sql.not_nil!
    runner.assert(pushed_nulls.includes?("IS NULL"), "pushed SQL includes IS NULL: #{pushed_nulls}")
    runner.assert(pushed_nulls.includes?("ORDER BY"), "pushed SQL includes ORDER BY: #{pushed_nulls}")

    null_batches = session.collect(session.sql(sql_nulls))
    begin
      rows = [] of {Int32?, Int64?, String?, String?, Float64?, Bool?}
      null_batches.each do |b|
        c_id = b["customer_id"].as(Querious::Columnar::Int32Array)
        c_acc = b["account_num"].as(Querious::Columnar::Int64Array)
        c_name = b["name"].as(Querious::Columnar::Utf8ViewArray)
        c_reg = b["region_code"].as(Querious::Columnar::Utf8ViewArray)
        c_lim = b["credit_limit"].as(Querious::Columnar::Float64Array)
        c_act = b["active"].as(Querious::Columnar::BooleanArray)
        read_logical_indices(b).each do |i|
          rows << {c_id[i], c_acc[i], c_name[i], c_reg[i], c_lim[i], c_act[i]}
        end
      end
      runner.assert_eq(
        rows,
        [
          {3, 10_000_000_003_i64, "Carol", nil, 4000.25, true},
          {4, 10_000_000_004_i64, "Dave", "us-west", nil, false},
        ],
        "PostgreSQL NULL rows decoded cleanly",
      )
    ensure
      null_batches.each(&.release)
    end

    # Rich predicate pushdown against live PostgreSQL 17: ILIKE, IN, BETWEEN + ORDER BY
    sql_rich = <<-SQL
      SELECT customer_id, name
      FROM pg.public.pg_customers
      WHERE name ILIKE '%a%'
        AND customer_id IN (1, 3, 4, 6)
        AND credit_limit BETWEEN 1000.0 AND 6000.0
      ORDER BY customer_id ASC
    SQL
    phys_rich = session.create_physical_plan(session.sql(sql_rich))
    runner.assert(phys_rich.explain.includes?("FederatedPlanExec"), "expected FederatedPlanExec for rich PG predicates: #{phys_rich.explain}")
    pushed_rich = cust_tbl.last_pushed_sql.not_nil!
    runner.assert(pushed_rich.includes?("ILIKE"), "PG pushed SQL uses native ILIKE: #{pushed_rich}")
    runner.assert(pushed_rich.includes?("IN ("), "PG pushed SQL pushes IN list: #{pushed_rich}")
    runner.assert(pushed_rich.includes?("BETWEEN"), "PG pushed SQL collapses BETWEEN: #{pushed_rich}")

    rich_batches = session.collect(session.sql(sql_rich))
    begin
      rich_rows = [] of {Int32?, String?}
      rich_batches.each do |b|
        c_id = b["customer_id"].as(Querious::Columnar::Int32Array)
        c_name = b["name"].as(Querious::Columnar::Utf8ViewArray)
        read_logical_indices(b).each { |i| rich_rows << {c_id[i], c_name[i]} }
      end
      runner.assert_eq(rich_rows, [{1, "Alice"}, {3, "Carol"}, {6, "Frank"}], "PG ILIKE + IN + BETWEEN exact rows")
    ensure
      rich_batches.each(&.release)
    end
  end

  # 3. Single-source SQL against SQLite: filter, projection, LIMIT pushdown & exact results
  runner.section("3. SQLite single-source filter/projection/LIMIT pushdown & NULLs") do
    sq_pub = sq_cat.not_nil!.schema?("public").not_nil!
    reg_tbl = sq_pub.table?("sq_regions").not_nil!.as(Querious::Federation::SqliteTable)
    disc_tbl = sq_pub.table?("sq_discounts").not_nil!.as(Querious::Federation::SqliteTable)

    sql_sq = <<-SQL
      SELECT region_code, region_name, tax_rate
      FROM sq.public.sq_regions
      WHERE tax_rate >= 0.09
      LIMIT 2
    SQL
    phys_sq = session.create_physical_plan(session.sql(sql_sq))
    runner.assert(phys_sq.explain.includes?("DbScanExec"), "expected DbScanExec for SQLite scan: #{phys_sq.explain}")
    pushed_sq = reg_tbl.last_pushed_sql.not_nil!
    runner.assert(pushed_sq.includes?(%("region_code")), "SQLite pushed SQL projects region_code: #{pushed_sq}")
    runner.assert(pushed_sq.includes?(%("region_name")), "SQLite pushed SQL projects region_name: #{pushed_sq}")
    runner.assert(pushed_sq.includes?(%("tax_rate")), "SQLite pushed SQL projects tax_rate: #{pushed_sq}")
    runner.assert(!pushed_sq.includes?(%("eu_member")), "SQLite pushed SQL prunes eu_member: #{pushed_sq}")
    runner.assert(pushed_sq.includes?("WHERE "), "SQLite pushed SQL has WHERE: #{pushed_sq}")
    runner.assert(pushed_sq.includes?("?"), "SQLite pushed SQL uses ? placeholder: #{pushed_sq}")
    runner.assert(pushed_sq.includes?("LIMIT 2"), "SQLite pushed SQL has LIMIT 2: #{pushed_sq}")
    runner.assert_eq(reg_tbl.last_pushed_params, [0.09] of DB::Any, "SQLite pushed params")

    sq_batches = session.collect(session.sql(sql_sq))
    begin
      got = [] of {String?, String?, Float64?}
      sq_batches.each do |b|
        rc = b["region_code"].as(Querious::Columnar::Utf8ViewArray)
        rn = b["region_name"].as(Querious::Columnar::Utf8ViewArray)
        tr = b["tax_rate"].as(Querious::Columnar::Float64Array)
        read_logical_indices(b).each { |i| got << {rc[i], rn[i], tr[i]} }
      end
      runner.assert_eq(got.size, 2, "SQLite LIMIT 2 row count")
      got.each do |_, _, rate|
        runner.assert(!rate.nil? && rate >= 0.09, "SQLite tax_rate >= 0.09")
      end
    ensure
      sq_batches.each(&.release)
    end

    # SQLite IS NULL pushdown
    sql_sq_null = "SELECT region_code, promo_code FROM sq.public.sq_discounts WHERE promo_code IS NULL"
    null_batches = session.collect(session.sql(sql_sq_null))
    begin
      runner.assert(disc_tbl.last_pushed_sql.not_nil!.includes?("IS NULL"), "SQLite IS NULL pushdown")
      rows = [] of {String?, String?}
      null_batches.each do |b|
        rc = b["region_code"].as(Querious::Columnar::Utf8ViewArray)
        pc = b["promo_code"].as(Querious::Columnar::Utf8ViewArray)
        read_logical_indices(b).each { |i| rows << {rc[i], pc[i]} }
      end
      runner.assert_eq(rows, [{"ap-south", nil}], "SQLite NULL promo_code row")
    ensure
      null_batches.each(&.release)
    end
  end

  # 4. Cross-database PostgreSQL x SQLite federated JOIN + GROUP BY + ORDER BY
  runner.section("4. Cross-database PostgreSQL x SQLite JOIN + GROUP BY + ORDER BY") do
    pg_pub = pg_cat.not_nil!.schema?("public").not_nil!
    ord_tbl = pg_pub.table?("pg_orders").not_nil!.as(Querious::Federation::PostgresTable)

    cross_sql = <<-SQL
      SELECT
        r.region_name,
        COUNT(*) AS order_cnt,
        SUM(o.amount) AS gross_total,
        SUM(o.amount * (1.0 + r.tax_rate)) AS taxed_total
      FROM pg.public.pg_orders o
      INNER JOIN sq.public.sq_regions r ON o.region_code = r.region_code
      WHERE o.status = 'paid'
      GROUP BY r.region_name
      ORDER BY gross_total DESC, region_name ASC
    SQL

    phys = session.create_physical_plan(session.sql(cross_sql))
    runner.assert(phys.explain.includes?("HashJoinExec"), "cross-DB join must execute via HashJoinExec: #{phys.explain}")
    runner.assert(ord_tbl.last_pushed_sql.not_nil!.includes?(%("status" = $1)), "PG status filter pushed down before join")

    batches = session.collect(session.sql(cross_sql))
    begin
      rows = [] of {String?, Int64?, Float64?, Float64?}
      batches.each do |b|
        rn = b["region_name"].as(Querious::Columnar::Utf8ViewArray)
        cnt = b["order_cnt"].as(Querious::Columnar::Int64Array)
        gross = b["gross_total"].as(Querious::Columnar::Float64Array)
        taxed = b["taxed_total"].as(Querious::Columnar::Float64Array)
        read_logical_indices(b).each do |i|
          rows << {rn[i], cnt[i], gross[i], taxed[i]}
        end
      end

      expected = [
        {"US East", 3_i64, 510.25, 551.07},
        {"AP South", 1_i64, 400.0, 440.0},
        {"EU West", 2_i64, 400.0, 480.0},
      ]
      runner.assert_eq(rows.size, expected.size, "cross-DB JOIN GROUP BY row count")
      expected.each_with_index do |(exp_name, exp_cnt, exp_gross, exp_taxed), idx|
        act_name, act_cnt, act_gross, act_taxed = rows[idx]
        runner.assert_eq(act_name, exp_name, "row #{idx} region_name")
        runner.assert_eq(act_cnt, exp_cnt, "row #{idx} order_cnt")
        runner.assert_close(act_gross, exp_gross, 1e-6, "row #{idx} gross_total")
        runner.assert_close(act_taxed, exp_taxed, 1e-6, "row #{idx} taxed_total")
      end
    ensure
      batches.each(&.release)
    end

    # Also validate PostgreSQL pg_orders x SQLite sq_discounts (preserving NULL promo_code & rush)
    disc_sql = <<-SQL
      SELECT
        o.order_id,
        o.amount,
        o.rush,
        d.discount_pct,
        d.promo_code
      FROM pg.public.pg_orders o
      INNER JOIN sq.public.sq_discounts d ON o.region_code = d.region_code
      WHERE o.status = 'paid' AND o.amount >= d.min_amount
      ORDER BY o.order_id ASC
    SQL

    disc_batches = session.collect(session.sql(disc_sql))
    begin
      drows = [] of {Int64?, Float64?, Bool?, Float64?, String?}
      disc_batches.each do |b|
        oid = b["order_id"].as(Querious::Columnar::Int64Array)
        amt = b["amount"].as(Querious::Columnar::Float64Array)
        rush = b["rush"].as(Querious::Columnar::BooleanArray)
        dpct = b["discount_pct"].as(Querious::Columnar::Float64Array)
        promo = b["promo_code"].as(Querious::Columnar::Utf8ViewArray)
        read_logical_indices(b).each do |i|
          drows << {oid[i], amt[i], rush[i], dpct[i], promo[i]}
        end
      end

      runner.assert_eq(
        drows,
        [
          {1001_i64, 120.5, true, 0.05, "EAST5"},
          {1003_i64, 250.0, false, 0.10, "EU10"},
          {1004_i64, 310.25, nil, 0.05, "EAST5"},
          {1006_i64, 400.0, true, 0.15, nil},
        ],
        "PG pg_orders x SQLite sq_discounts exact rows",
      )
    ensure
      disc_batches.each(&.release)
    end
  end

  # 5. 3-way federated JOIN (pg_customers x pg_orders x sq_regions)
  runner.section("5. 3-way federated JOIN (pg_customers x pg_orders x sq_regions)") do
    three_way_sql = <<-SQL
      SELECT
        c.name,
        r.region_name,
        COUNT(*) AS paid_orders,
        SUM(o.amount) AS total_spend
      FROM pg.public.pg_customers c
      INNER JOIN pg.public.pg_orders o ON c.customer_id = o.customer_id
      INNER JOIN sq.public.sq_regions r ON o.region_code = r.region_code
      WHERE c.active = true AND o.status = 'paid'
      GROUP BY c.name, r.region_name
      ORDER BY total_spend DESC, name ASC
    SQL

    phys = session.create_physical_plan(session.sql(three_way_sql))
    explain = phys.explain
    runner.assert(explain.includes?("FederatedPlanExec"), "same-source PG join (pg_customers x pg_orders) should push down to FederatedPlanExec: #{explain}")
    runner.assert(explain.includes?("HashJoinExec"), "outer PG x SQLite join should execute via HashJoinExec: #{explain}")

    batches = session.collect(session.sql(three_way_sql))
    begin
      rows = [] of {String?, String?, Int64?, Float64?}
      batches.each do |b|
        cname = b["name"].as(Querious::Columnar::Utf8ViewArray)
        rname = b["region_name"].as(Querious::Columnar::Utf8ViewArray)
        cnt = b["paid_orders"].as(Querious::Columnar::Int64Array)
        spend = b["total_spend"].as(Querious::Columnar::Float64Array)
        read_logical_indices(b).each do |i|
          rows << {cname[i], rname[i], cnt[i], spend[i]}
        end
      end

      expected = [
        {"Bob", "EU West", 2_i64, 400.0},
        {"Eve", "AP South", 1_i64, 400.0},
        {"Carol", "US East", 1_i64, 310.25},
        {"Alice", "US East", 2_i64, 200.0},
      ]
      runner.assert_eq(rows.size, expected.size, "3-way JOIN row count")
      expected.each_with_index do |(en, er, ec, es), idx|
        an, ar, ac, as_val = rows[idx]
        runner.assert_eq(an, en, "3-way row #{idx} name")
        runner.assert_eq(ar, er, "3-way row #{idx} region_name")
        runner.assert_eq(ac, ec, "3-way row #{idx} paid_orders")
        runner.assert_close(as_val, es, 1e-6, "3-way row #{idx} total_spend")
      end
    ensure
      batches.each(&.release)
    end
  end

  # 6. Clean teardown & zero off-GC memory leaks
  runner.section("6. Clean teardown (pool.used_bytes == 0 & catalog close)") do
    runner.assert_eq(pool.used_bytes, 0_i64, "MemoryPool leaked bytes after all federated queries")
    pg_cat.try(&.close)
    pg_cat = nil
    sq_cat.try(&.close)
    sq_cat = nil
    runner.assert_eq(pool.used_bytes, 0_i64, "MemoryPool zero after catalog close")
  end
ensure
  pg_cat.try(&.close)
  sq_cat.try(&.close)
  File.delete?(sqlite_path)
  run_cmd(cli, ["rm", "-f", container_name])
end

puts "=== Summary: #{runner.passed} passed, #{runner.failed} failed ==="
unless runner.failures.empty?
  runner.failures.each { |f| puts "  FAIL: #{f}" }
end
exit(runner.failed == 0 ? 0 : 1)

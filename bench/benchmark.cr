require "json"
require "../src/querious-db-federation"

include Querious::DSL

private struct BenchResult
  include JSON::Serializable

  getter name : String
  getter iterations : Int32
  getter min_ms : Float64
  getter median_ms : Float64
  getter p95_ms : Float64
  getter ops_per_sec : Float64
  getter items_per_sec : Float64
  getter unit : String

  def initialize(
    @name : String,
    @iterations : Int32,
    @min_ms : Float64,
    @median_ms : Float64,
    @p95_ms : Float64,
    @ops_per_sec : Float64,
    @items_per_sec : Float64,
    @unit : String,
  )
  end
end

private struct BenchReport
  include JSON::Serializable

  getter shard : String
  getter benchmarks : Array(BenchResult)

  def initialize(@shard : String, @benchmarks : Array(BenchResult))
  end
end

private def run_bench(
  name : String,
  items_per_iter : Int64,
  unit : String,
  warmup : Int32 = 2,
  iterations : Int32 = 10,
  &block : -> Nil
) : BenchResult
  warmup.times { block.call }

  samples = Array(Float64).new(iterations)
  iterations.times do
    t0 = Time.instant
    block.call
    samples << (Time.instant - t0).total_milliseconds
  end

  samples.sort!
  min_ms = samples.first
  median_ms = if samples.size.odd?
                samples[samples.size // 2]
              else
                (samples[samples.size // 2 - 1] + samples[samples.size // 2]) / 2.0
              end
  p95_idx = ((samples.size - 1) * 0.95).ceil.to_i
  p95_ms = samples[Math.min(p95_idx, samples.size - 1)]

  ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
  items_per_sec = items_per_iter.to_f64 * ops_per_sec

  BenchResult.new(
    name: name,
    iterations: iterations,
    min_ms: min_ms.round(3),
    median_ms: median_ms.round(3),
    p95_ms: p95_ms.round(3),
    ops_per_sec: ops_per_sec.round(1),
    items_per_sec: items_per_sec.round(1),
    unit: unit,
  )
end

private def print_report(report : BenchReport, json_mode : Bool) : Nil
  if json_mode
    puts report.to_json
    return
  end

  puts "=== #{report.shard} benchmarks ==="
  puts "%-34s %5s %10s %10s %10s %14s %s" % {"benchmark", "iters", "min(ms)", "med(ms)", "p95(ms)", "throughput", "unit"}
  puts "-" * 96
  report.benchmarks.each do |b|
    puts "%-34s %5d %10.3f %10.3f %10.3f %14.1f %s" % {
      b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.items_per_sec, b.unit,
    }
  end
end

json_mode = ARGV.includes?("--json")
results = [] of BenchResult
sink = 0_i64

# 1. Federated SQL filter/projection/limit pushdown planning (1,000 plans/iter)
proj_cols = ["id", "name", "tier", "score", "region"]
filters = [
  col("tier").eq("pro"),
  col("score").gte(80.0).and(col("score").lt(100.0)),
  col("region").is_not_null,
  (col("bonus") + 10_i64).gt(25_i64).or(col("vip").eq(true)),
  col("archived").eq(true).not,
] of Querious::LogicalExpr

results << run_bench("federation_pushdown_plan_1k", 1_000_i64, "plans/s", warmup: 2, iterations: 15) do
  local = 0_i64
  1_000.times do |i|
    dialect = i.even? ? Querious::Federation::SqlDialectKind::Postgres : Querious::Federation::SqlDialectKind::Sqlite
    sql, params, pushed = Querious::Federation::SqlPushdown.build_select(
      "public.users",
      proj_cols,
      filters,
      100_i64,
      dialect,
    )
    local &+= sql.bytesize + params.size + (pushed ? 1 : 0)
  end
  sink &+= local
end

# 2. Federated SQLite pushdown execution (filter + projection + GROUP BY over 5k rows)
db = DB.open("sqlite3://%3Amemory%3A?max_pool_size=1")
begin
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

  tiers = ["free", "pro", "enterprise"]
  regions = ["us-east", "us-west", "eu-west", "ap-south"]
  db.transaction do |tx|
    cnn = tx.connection
    5_000.times do |i|
      cnn.exec(
        "INSERT INTO users (id, name, tier, score, active, region) VALUES (?, ?, ?, ?, ?, ?)",
        i.to_i64 + 1_i64,
        "user-#{i}",
        tiers[i % tiers.size],
        (i % 100).to_f64 + 0.5,
        (i % 5 == 0) ? 0 : 1,
        regions[i % regions.size],
      )
    end
  end

  pool = Querious::Columnar::MemoryPool.new
  session = Querious::Session.new(runtime_env: Querious::RuntimeEnv.new(memory_pool: pool))
  session.register_sqlite("users", db, "users", batch_size: 2048)

  query = "SELECT tier, region, COUNT(*) AS cnt, AVG(score) AS avg_score FROM users WHERE active = TRUE AND score >= 50.0 GROUP BY tier, region"

  results << run_bench("federation_sqlite_pushdown_exec_5k", 5_000_i64, "rows/s", warmup: 2, iterations: 10) do
    batches = session.collect(session.sql(query))
    begin
      batches.each { |b| sink &+= b.row_count }
    ensure
      batches.each(&.release)
    end
  end
ensure
  db.close
end

raise "unreachable" if sink == -1_i64
print_report(BenchReport.new("querious-db-federation", results), json_mode)

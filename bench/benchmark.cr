require "json"
require "../src/querious-bloom"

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
  puts "%-36s %5s %10s %10s %10s %14s %s" % {"benchmark", "iters", "min(ms)", "med(ms)", "p95(ms)", "throughput", "unit"}
  puts "-" * 98
  report.benchmarks.each do |b|
    puts "%-36s %5d %10.3f %10.3f %10.3f %14.1f %s" % {
      b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.items_per_sec, b.unit,
    }
  end
end

json_mode = ARGV.includes?("--json")
results = [] of BenchResult
sink = 0_i64
pool = Querious::Columnar::MemoryPool.new

# 1. SBBF insert + probe (100k Int64 keys)
bf_i64 = Querious::Bloom::SplitBlockBloomFilter.for_expected_ndv(100_000_i64, 0.01)
100_000_i64.times { |i| bf_i64.insert(i) }

results << run_bench("sbbf_probe_i64_100k", 100_000_i64, "probes/s", warmup: 2, iterations: 10) do
  hits = 0_i64
  100_000_i64.times do |i|
    hits += 1 if bf_i64.might_contain?(i * 3_i64)
  end
  sink &+= hits
end

# 2. Vectorized SBBF filter_column on 65,536 Utf8View strings
str_bf = Querious::Bloom::SplitBlockBloomFilter.for_expected_ndv(1_000_i64, 0.01)
500.times { |i| str_bf.insert("trace-id-abcdef-#{i}") }
str_col = Querious::Columnar::Utf8ViewArray.from_values(
  Array(String).new(65_536) { |i| "trace-id-abcdef-#{i}" },
  pool: pool,
)

results << run_bench("sbbf_filter_utf8view_64k", 65_536_i64, "rows/s", warmup: 2, iterations: 10) do
  sel = str_bf.filter_column(str_col, nil, pool: pool)
  sink &+= sel.length.to_i64
  sel.release
end
str_col.release

# 3. End-to-end BloomPushdownRule selective SQL INNER JOIN (100k fact x 100 dim)
env = Querious::RuntimeEnv.new(memory_pool: pool)
session = Querious::Session.new(runtime_env: env)
session.physical_optimizer.add_rule(Querious::Bloom::BloomPushdownRule.new(fpp: 0.01))

fact_schema = Querious::Columnar::Schema.new([
  Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
  Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.int64, nullable: false),
])
fact_batches = Array(Querious::Columnar::RecordBatch).new(25) do |b|
  base = b.to_i64 * 4_000_i64
  ids = Querious::Columnar::Int64Array.from_values(Array(Int64).new(4_000) { |i| base + i }, pool: pool)
  amts = Querious::Columnar::Int64Array.from_values(Array(Int64).new(4_000) { |i| (base + i) & 1023_i64 }, pool: pool)
  Querious::Columnar::RecordBatch.new(fact_schema, [ids.as(Querious::Columnar::ColumnArray), amts.as(Querious::Columnar::ColumnArray)])
end
fact_tbl = session.register_batches("fact_orders", fact_schema, fact_batches)

dim_schema = Querious::Columnar::Schema.new([
  Querious::Columnar::Field.new("dim_id", Querious::Columnar::DataType.int64, nullable: false),
])
dim_ids = Querious::Columnar::Int64Array.from_values((50_000_i64...50_100_i64).to_a, pool: pool)
dim_tbl = session.register_batches("dim_targets", dim_schema, [Querious::Columnar::RecordBatch.new(dim_schema, [dim_ids.as(Querious::Columnar::ColumnArray)])])

join_sql = "SELECT SUM(f.amount) FROM fact_orders f INNER JOIN dim_targets d ON f.id = d.dim_id"
results << run_bench("bloom_join_pushdown_100k", 100_000_i64, "rows/s", warmup: 2, iterations: 10) do
  batches = session.collect(session.sql(join_sql))
  sink &+= batches.sum(&.row_count.to_i64)
  batches.each(&.release)
end

fact_tbl.release
dim_tbl.release

raise "unreachable" if sink == -1_i64
print_report(BenchReport.new("querious-bloom", results), json_mode)

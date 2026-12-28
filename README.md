# colonnade-bloom

High-performance Split-Block Bloom Filters (Parquet / DataFusion SBBF), dynamic runtime join predicate pushdown, and pluggable secondary indexes for the [Colonnade](https://github.com/colonnade-cr/colonnade) query engine.

## Features

- **`SplitBlockBloomFilter`**: Putze/Sanders/Singler 256-bit (8 × `UInt32`) 64-byte cache-line-aligned Split-Block Bloom Filter matching the Apache Parquet & DataFusion `datafusion-bloom` specification:
  - Fast 64-bit Wyhash/XXH3-style zero-allocation mixer + Parquet 8-salt block mask
  - `for_expected_ndv(ndv, fpp)`, `insert_hash`, `might_contain_hash?`, typed `insert` / `might_contain?`, and `Colonnade::ScalarValue` helpers (`insert_scalar`, `might_contain_scalar?`)
  - Bitwise-OR `merge!` and Parquet-compatible `to_bytes` / `from_bytes` binary serialization
  - Vectorized `filter_column` / `filter_columns` with zero `String` allocations on `Utf8ViewArray`
- **`MinMaxFilter`**: Typed `Int64`, `Float64`, and `String` min/max range filter built alongside the SBBF for fast out-of-range rejection and zone-map skipping.
- **Dynamic Runtime Join Predicate Pushdown (`BloomPushdownRule`)**:
  - `Colonnade::PhysicalOptimizerRule` that automatically instruments eligible `Inner` and `LeftSemi` `HashJoinExec` plans with paired `BloomFilterBuildExec` + `BloomFilterProbeExec` operators sharing a thread-safe `DynamicFilterState`.
  - Pushes `BloomFilterProbeExec` down above the probe scan to prune batches early before hashing/projection/transfer, with automatic `max_build_rows` bypass.
- **Pluggable Secondary Indexes (`IndexProvider` & `IndexedTableProvider`)**:
  - `BloomIndex`: Per-batch SBBF for `=` and `IN (...)` batch pruning
  - `ZoneMapIndex`: Per-batch min/max/null_count for `=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, `IS NULL`, `IS NOT NULL`
  - `BitmapIndex`: Compressed Roaring-style 16-bit chunked bitmap postings returning exact matching batch and row IDs
  - `IndexedTableProvider`: `TableProvider` wrapper advertising `FilterPushdown::Inexact` with atomic pruning telemetry counters.

## Architecture / Built On

`colonnade-bloom` builds on [`arrow-cr/arrow-parquet`](https://github.com/arrow-cr/arrow-parquet) (and [`arrow-cr/arrow-stats`](https://github.com/arrow-cr/arrow-stats)) for the underlying Parquet-compatible `SplitBlockBloomFilter` and `Hasher` implementations. On top of those primitives, `colonnade-bloom` provides Colonnade integration:

- `Colonnade::Bloom::SplitBlockBloomFilter` and `Colonnade::Bloom::Hasher` aliases plus `Colonnade::ScalarValue` hashing/probing extensions
- `MinMaxFilter` range tracking for single-pass build/probe pruning
- `BloomPushdownRule`, `DynamicFilterState`, `BloomFilterBuildExec`, and `BloomFilterProbeExec` for runtime join filter pushdown
- `IndexProvider`, `BloomIndex`, `ZoneMapIndex`, `BitmapIndex`, `IndexedTableProvider`, and `IndexedScanExec` for indexed table scans

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  colonnade-bloom:
    github: colonnade-cr/bloom
    branch: main
```

**Native prerequisites:** `libzstd-dev` and `pkg-config` (via `arrow-parquet`).

## Usage

```crystal
require "colonnade-bloom"

# 1. Enable dynamic runtime Bloom filter pushdown on hash joins
session = Colonnade::Session.new
session.physical_optimizer.add_rule(Colonnade::Bloom::BloomPushdownRule.new(fpp: 0.01))

# 2. Standalone Split-Block Bloom Filter usage
bf = Colonnade::Bloom::SplitBlockBloomFilter.for_expected_ndv(10_000_i64, 0.01)
bf.insert(42_i64)
bf.might_contain?(42_i64) # => true

# 3. Secondary indexes over a table
schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
])
batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64]),
  Arrow::Utf8ViewArray.from_values(["us-east", "eu-west", "us-east"]),
] of Arrow::ColumnArray)

indexed = Colonnade::Bloom::IndexedTableProvider.new(schema, [batch])
indexed.add_zone_map_index("id")
indexed.add_bloom_index("id", fpp: 0.01)
indexed.add_bitmap_index("region")
session.register_table("events", indexed)
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT

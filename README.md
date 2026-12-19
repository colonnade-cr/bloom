# querious-bloom

High-performance Split-Block Bloom Filters (Parquet / DataFusion SBBF), dynamic runtime join predicate pushdown, and pluggable secondary indexes for the [Querious](https://github.com/querious-cr/querious) query engine.

## Features

- **`SplitBlockBloomFilter`**: Putze/Sanders/Singler 256-bit (8 × `UInt32`) 64-byte cache-line-aligned Split-Block Bloom Filter matching the Apache Parquet & DataFusion `datafusion-bloom` specification:
  - Fast 64-bit Wyhash/XXH3-style zero-allocation mixer + Parquet 8-salt block mask
  - `for_expected_ndv(ndv, fpp)`, `insert_hash`, `might_contain_hash?`, typed `insert` / `might_contain?`
  - Bitwise-OR `merge!` and Parquet-compatible `to_bytes` / `from_bytes` binary serialization
  - Vectorized `filter_column` with zero `String` allocations on `Utf8ViewArray`
- **`MinMaxFilter`**: Typed `Int64`, `Float64`, and `String` min/max range filter built alongside the SBBF for fast out-of-range rejection and zone-map skipping.
- **Dynamic Runtime Join Predicate Pushdown (`BloomPushdownRule`)**:
  - `Querious::PhysicalOptimizerRule` that automatically instruments eligible `Inner` and `LeftSemi` `HashJoinExec` plans with paired `BloomFilterBuildExec` + `BloomFilterProbeExec` operators sharing a thread-safe `DynamicFilterState`.
  - Pushes `BloomFilterProbeExec` down above the probe scan to prune batches early before hashing/projection/transfer, with automatic `max_build_rows` bypass.
- **Pluggable Secondary Indexes (`IndexProvider` & `IndexedTableProvider`)**:
  - `BloomIndex`: Per-batch SBBF for `=` and `IN (...)` batch pruning
  - `ZoneMapIndex`: Per-batch min/max/null_count for `=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, `IS NULL`, `IS NOT NULL`
  - `BitmapIndex`: Compressed Roaring-style 16-bit chunked bitmap postings returning exact matching batch and row IDs
  - `IndexedTableProvider`: `TableProvider` wrapper advertising `FilterPushdown::Inexact` with pruning counters.

## Usage

```crystal
require "querious-bloom"

session = Querious::Session.new
session.physical_optimizer.add_rule(Querious::Bloom::BloomPushdownRule.new(fpp: 0.01))
```

## License

MIT

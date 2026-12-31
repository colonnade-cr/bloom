require "queryflow-common"
require "queryflow-engine"

require "./queryflow/bloom/sbbf"
require "./queryflow/bloom/min_max_filter"
require "./queryflow/bloom/join_pushdown"
require "./queryflow/bloom/index_provider"

module QueryFlow
  # Split-Block Bloom Filters (Parquet / DataFusion SBBF), dynamic runtime join
  # predicate pushdown (`BloomPushdownRule`), and pluggable secondary indexes
  # (`BloomIndex`, `ZoneMapIndex`, `BitmapIndex`, `IndexedTableProvider`).
  #
  # ```
  # require "queryflow-bloom"
  #
  # session = QueryFlow::Session.new
  # session.physical_optimizer.add_rule(QueryFlow::Bloom::BloomPushdownRule.new(fpp: 0.01))
  #
  # bf = QueryFlow::Bloom::SplitBlockBloomFilter.for_expected_ndv(10_000_i64, 0.01)
  # bf.insert(42_i64)
  # bf.might_contain?(42_i64) # => true
  # ```
  module Bloom
    # Current semantic version of the `queryflow-bloom` shard.
    VERSION = "0.1.0"
  end
end

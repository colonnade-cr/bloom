require "colonnade-common"
require "colonnade-engine"

require "./colonnade/bloom/sbbf"
require "./colonnade/bloom/min_max_filter"
require "./colonnade/bloom/join_pushdown"
require "./colonnade/bloom/index_provider"

module Colonnade
  # Split-Block Bloom Filters (Parquet / DataFusion SBBF), dynamic runtime join
  # predicate pushdown (`BloomPushdownRule`), and pluggable secondary indexes
  # (`BloomIndex`, `ZoneMapIndex`, `BitmapIndex`, `IndexedTableProvider`).
  #
  # ```
  # require "colonnade-bloom"
  #
  # session = Colonnade::Session.new
  # session.physical_optimizer.add_rule(Colonnade::Bloom::BloomPushdownRule.new(fpp: 0.01))
  #
  # bf = Colonnade::Bloom::SplitBlockBloomFilter.for_expected_ndv(10_000_i64, 0.01)
  # bf.insert(42_i64)
  # bf.might_contain?(42_i64) # => true
  # ```
  module Bloom
    # Current semantic version of the `colonnade-bloom` shard.
    VERSION = "0.1.0"
  end
end

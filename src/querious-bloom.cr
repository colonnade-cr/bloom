require "querious-common"
require "querious-engine"

require "./querious/bloom/sbbf"
require "./querious/bloom/min_max_filter"
require "./querious/bloom/join_pushdown"
require "./querious/bloom/index_provider"

module Querious
  # Split-Block Bloom Filters (Parquet / DataFusion SBBF), dynamic runtime join
  # predicate pushdown (`BloomPushdownRule`), and pluggable secondary indexes
  # (`BloomIndex`, `ZoneMapIndex`, `BitmapIndex`, `IndexedTableProvider`).
  #
  # ```
  # require "querious-bloom"
  #
  # session = Querious::Session.new
  # session.physical_optimizer.add_rule(Querious::Bloom::BloomPushdownRule.new(fpp: 0.01))
  #
  # bf = Querious::Bloom::SplitBlockBloomFilter.for_expected_ndv(10_000_i64, 0.01)
  # bf.insert(42_i64)
  # bf.might_contain?(42_i64) # => true
  # ```
  module Bloom
    # Current semantic version of the `querious-bloom` shard.
    VERSION = "0.1.0"
  end
end

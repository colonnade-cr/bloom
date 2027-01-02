require "set"
require "queryflow-common"
require "queryflow-engine"
require "./sbbf"
require "./min_max_filter"

module QueryFlow
  module Bloom
    # Abstract pluggable secondary index contract for accelerating filtered scans.
    #
    # Concrete implementations (`BloomIndex`, `ZoneMapIndex`, `BitmapIndex`) can
    # prune whole batches via `evaluate_batches` and optionally return exact
    # matching physical row IDs within a batch via `evaluate_rows`.
    abstract class IndexProvider
      # Name of the indexed table column.
      abstract def column_name : String
      # Short identifier describing the index implementation (e.g. `"bloom"`, `"zone_map"`, `"bitmap"`).
      abstract def index_kind : String
      # Returns `true` if this index can accelerate `predicate`.
      abstract def supports_predicate?(predicate : LogicalExpr) : Bool

      # Evaluates `predicates` and returns candidate batch IDs that may contain
      # matching rows, or `nil` if this index cannot narrow the batch set.
      abstract def evaluate_batches(predicates : Array(LogicalExpr)) : Array(Int32)?

      # Optional row-level evaluation within a single `batch_id`. Returns sorted
      # exact matching physical row IDs within `batch_id`, or `nil` if all rows
      # in the batch must be scanned.
      def evaluate_rows(batch_id : Int32, predicates : Array(LogicalExpr)) : Array(UInt32)?
        nil
      end

      # Shared helper: extracts `{op, literal}` from a simple `col <op> literal`
      # or `literal <op> col` comparison targeting `target_col`.
      protected def extract_col_comparison(
        expr : LogicalExpr,
        target_col : String,
      ) : {BinaryOp, ScalarValue}?
        return nil unless expr.is_a?(BinaryExpr) && expr.op.comparison?
        if (c = unwrap_col(expr.left)) && c == target_col && (lit = unwrap_lit(expr.right))
          return {expr.op, lit}
        elsif (c = unwrap_col(expr.right)) && c == target_col && (lit = unwrap_lit(expr.left))
          return {flip_op(expr.op), lit}
        end
        nil
      end

      # Shared helper: extracts literal values from `col IN (lit1, lit2, ...)` (non-negated).
      protected def extract_in_list(
        expr : LogicalExpr,
        target_col : String,
      ) : Array(ScalarValue)?
        return nil unless expr.is_a?(InListExpr) && !expr.negated?
        return nil unless unwrap_col(expr.expr) == target_col
        vals = Array(ScalarValue).new(expr.list.size)
        expr.list.each do |item|
          lit = unwrap_lit(item)
          return nil unless lit
          vals << lit
        end
        vals
      end

      # Shared helper: returns `false` for `IS NULL`, `true` for `IS NOT NULL`, `nil` otherwise.
      protected def extract_is_null(
        expr : LogicalExpr,
        target_col : String,
      ) : Bool?
        return nil unless expr.is_a?(IsNullExpr)
        return nil unless unwrap_col(expr.expr) == target_col
        expr.negated?
      end

      # Unwraps column references through optional `CastExpr` wrappers, returning the column name or `nil`.
      protected def unwrap_col(expr : LogicalExpr) : String?
        case expr
        when ColumnExpr then expr.name
        when CastExpr   then unwrap_col(expr.expr)
        else                 nil
        end
      end

      # Unwraps literal expressions through optional `CastExpr` wrappers, applying non-strict casts when present.
      protected def unwrap_lit(expr : LogicalExpr) : ScalarValue?
        case expr
        when LiteralExpr then expr.value
        when CastExpr
          if inner = unwrap_lit(expr.expr)
            inner.cast_to(expr.target_type, strict: false)
          else
            nil
          end
        else
          nil
        end
      end

      # Flips the direction of an ordering comparison operator (used when rewriting `literal <op> col` to `col <op'> literal`).
      private def flip_op(op : BinaryOp) : BinaryOp
        case op
        when .lt?  then BinaryOp::Gt
        when .lte? then BinaryOp::Gte
        when .gt?  then BinaryOp::Lt
        when .gte? then BinaryOp::Lte
        else            op
        end
      end

      # Computes the sorted intersection of two ascending `Array(Int32)` batch-ID lists.
      protected def intersect_sorted(a : Array(Int32), b : Array(Int32)) : Array(Int32)
        out = [] of Int32
        i = 0
        j = 0
        while i < a.size && j < b.size
          av = a[i]
          bv = b[j]
          if av == bv
            out << av
            i += 1
            j += 1
          elsif av < bv
            i += 1
          else
            j += 1
          end
        end
        out
      end
    end

    # Per-batch Split-Block Bloom Filter secondary index for fast `=` and `IN (...)`
    # batch pruning.
    #
    # ```
    # idx = QueryFlow::Bloom::BloomIndex.build("user_id", batches, fpp: 0.01)
    # candidate_batches = idx.evaluate_batches([
    #   QueryFlow::BinaryExpr.new(
    #     QueryFlow::ColumnExpr.new("user_id"),
    #     QueryFlow::BinaryOp::Eq,
    #     QueryFlow::LiteralExpr.new(QueryFlow::ScalarValue.int64(42_i64)),
    #   ),
    # ])
    # ```
    class BloomIndex < IndexProvider
      # Name of the indexed column.
      getter column_name : String
      # Target false-positive probability used when constructing per-batch filters.
      getter fpp : Float64
      # Per-batch `SplitBlockBloomFilter` instances aligned with batch indices.
      getter filters : Array(SplitBlockBloomFilter)
      # Total number of indexed batches.
      getter batch_count : Int32
      # Optional Arrow column data type used to coerce predicate literals before hashing.
      getter column_type : Arrow::DataType?

      # Builds one `SplitBlockBloomFilter` per batch in `batches` over `column_name`.
      def self.build(
        column_name : String,
        batches : Array(Arrow::RecordBatch),
        fpp : Float64 = 0.01,
      ) : BloomIndex
        filters = Array(SplitBlockBloomFilter).new(batches.size)
        col_type : Arrow::DataType? = nil
        batches.each do |batch|
          col_idx = batch.schema.index_of(column_name)
          col_type ||= batch.schema[col_idx].data_type
          col = batch[col_idx]
          ndv = Math.max(16_i64, batch.row_count.to_i64)
          bf = SplitBlockBloomFilter.for_expected_ndv(ndv, fpp)
          bf.insert_column(col, batch.selection)
          filters << bf
        end
        new(column_name, filters, fpp, col_type)
      end

      # Creates a `BloomIndex` from pre-built per-batch `filters` for `column_name`.
      def initialize(
        @column_name : String,
        @filters : Array(SplitBlockBloomFilter),
        @fpp : Float64 = 0.01,
        @column_type : Arrow::DataType? = nil,
      )
        @batch_count = @filters.size
      end

      # Coerces `lit` to `#column_type` when needed and hashes it with Parquet XXH64 semantics.
      private def hash_literal(lit : ScalarValue) : UInt64?
        return nil if lit.null?
        if ct = @column_type
          if lit.data_type.kind != ct.kind
            if casted = lit.cast_to(ct, strict: false)
              return Hasher.hash_scalar(casted)
            end
          end
        end
        Hasher.hash_scalar(lit)
      end

      # Returns `"bloom"`.
      def index_kind : String
        "bloom"
      end

      # Returns `true` if `predicate` contains an equality or `IN` conjunct on `#column_name`.
      def supports_predicate?(predicate : LogicalExpr) : Bool
        predicate.split_conjuncts.any? do |conj|
          if cmp = extract_col_comparison(conj, @column_name)
            cmp[0].eq? && !cmp[1].null?
          elsif in_vals = extract_in_list(conj, @column_name)
            !in_vals.empty?
          else
            false
          end
        end
      end

      # Returns sorted candidate batch indices whose per-batch Bloom filter
      # matches `predicates`, or `nil` if no conjunct targets `#column_name`.
      def evaluate_batches(predicates : Array(LogicalExpr)) : Array(Int32)?
        candidates : Array(Int32)? = nil

        predicates.each do |pred|
          pred.split_conjuncts.each do |conj|
            matched : Array(Int32)? = nil

            if cmp = extract_col_comparison(conj, @column_name)
              op, lit = cmp
              if op.eq?
                if lit.null?
                  matched = [] of Int32
                elsif h = hash_literal(lit)
                  matched = [] of Int32
                  @filters.each_with_index do |bf, idx|
                    matched << idx if bf.might_contain_hash?(h)
                  end
                end
              end
            elsif in_vals = extract_in_list(conj, @column_name)
              hashes = [] of UInt64
              in_vals.each do |sv|
                if h = hash_literal(sv)
                  hashes << h
                end
              end
              matched = [] of Int32
              unless hashes.empty?
                @filters.each_with_index do |bf, idx|
                  if hashes.any? { |h| bf.might_contain_hash?(h) }
                    matched << idx
                  end
                end
              end
            end

            if m = matched
              candidates = candidates ? intersect_sorted(candidates, m) : m
            end
          end
        end

        candidates
      end
    end

    # Per-batch Min/Max + null_count zone map secondary index supporting
    # `=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN (...)`, `IS NULL`, and `IS NOT NULL`.
    #
    # ```
    # idx = QueryFlow::Bloom::ZoneMapIndex.build("timestamp", batches)
    # candidate_batches = idx.evaluate_batches([
    #   QueryFlow::BinaryExpr.new(
    #     QueryFlow::ColumnExpr.new("timestamp"),
    #     QueryFlow::BinaryOp::Gte,
    #     QueryFlow::LiteralExpr.new(QueryFlow::ScalarValue.int64(1_000_i64)),
    #   ),
    # ])
    # ```
    class ZoneMapIndex < IndexProvider
      # Per-batch min/max statistics and null count stored by `ZoneMapIndex`.
      struct ZoneEntry
        # Min/Max bounds observed in this batch.
        getter min_max : MinMaxFilter
        # Total logical row count of this batch.
        getter row_count : Int32
        # Number of null values observed for the indexed column in this batch.
        getter null_count : Int64

        # Creates a zone-map summary entry for one batch.
        def initialize(@min_max : MinMaxFilter, @row_count : Int32, @null_count : Int64)
        end
      end

      # Name of the indexed column.
      getter column_name : String
      # Per-batch `ZoneEntry` statistics aligned with batch indices.
      getter zones : Array(ZoneEntry)

      # Builds per-batch zone-map statistics for `column_name` across `batches`.
      def self.build(
        column_name : String,
        batches : Array(Arrow::RecordBatch),
      ) : ZoneMapIndex
        zones = Array(ZoneEntry).new(batches.size)
        batches.each do |batch|
          col_idx = batch.schema.index_of(column_name)
          col = batch[col_idx]
          mm = MinMaxFilter.new
          mm.update_column(col, batch.selection)
          zones << ZoneEntry.new(mm, batch.row_count, mm.null_count)
        end
        new(column_name, zones)
      end

      # Creates a `ZoneMapIndex` from pre-computed per-batch `zones` for `column_name`.
      def initialize(@column_name : String, @zones : Array(ZoneEntry))
      end

      # Returns `"zone_map"`.
      def index_kind : String
        "zone_map"
      end

      # Returns `true` if `predicate` contains a comparison, `IN`, or `IS [NOT] NULL`
      # conjunct on `#column_name`.
      def supports_predicate?(predicate : LogicalExpr) : Bool
        predicate.split_conjuncts.any? do |conj|
          if cmp = extract_col_comparison(conj, @column_name)
            op = cmp[0]
            op.eq? || op.lt? || op.lte? || op.gt? || op.gte?
          elsif extract_in_list(conj, @column_name)
            true
          elsif !extract_is_null(conj, @column_name).nil?
            true
          else
            false
          end
        end
      end

      # Returns sorted candidate batch indices whose min/max/null bounds can
      # satisfy `predicates`, or `nil` if no conjunct targets `#column_name`.
      def evaluate_batches(predicates : Array(LogicalExpr)) : Array(Int32)?
        candidates : Array(Int32)? = nil

        predicates.each do |pred|
          pred.split_conjuncts.each do |conj|
            matched : Array(Int32)? = nil

            if cmp = extract_col_comparison(conj, @column_name)
              op, lit = cmp
              if op.eq? || op.lt? || op.lte? || op.gt? || op.gte?
                matched = [] of Int32
                unless lit.null?
                  @zones.each_with_index do |z, idx|
                    matched << idx if zone_matches_comparison?(z, op, lit)
                  end
                end
              end
            elsif in_vals = extract_in_list(conj, @column_name)
              matched = [] of Int32
              non_nulls = in_vals.reject(&.null?)
              unless non_nulls.empty?
                @zones.each_with_index do |z, idx|
                  if non_nulls.any? { |sv| zone_matches_comparison?(z, BinaryOp::Eq, sv) }
                    matched << idx
                  end
                end
              end
            elsif (negated = extract_is_null(conj, @column_name)) != nil
              matched = [] of Int32
              @zones.each_with_index do |z, idx|
                if negated # IS NOT NULL
                  matched << idx if z.null_count < z.row_count.to_i64
                else # IS NULL
                  matched << idx if z.null_count > 0_i64
                end
              end
            end

            if m = matched
              candidates = candidates ? intersect_sorted(candidates, m) : m
            end
          end
        end

        candidates
      end

      # Returns `true` if the min/max bounds of `z` can satisfy `col <op> lit`.
      private def zone_matches_comparison?(z : ZoneEntry, op : BinaryOp, lit : ScalarValue) : Bool
        mm = z.min_max
        return false if mm.empty?

        case mm.kind
        when .int64?
          v = scalar_to_i64?(lit)
          return true unless v
          case op
          when .eq?  then v >= mm.min_i64 && v <= mm.max_i64
          when .lt?  then mm.min_i64 < v
          when .lte? then mm.min_i64 <= v
          when .gt?  then mm.max_i64 > v
          when .gte? then mm.max_i64 >= v
          else            true
          end
        when .float64?
          v = scalar_to_f64?(lit)
          return true unless v
          return false if v.nan?
          case op
          when .eq?  then v >= mm.min_f64 && v <= mm.max_f64
          when .lt?  then mm.min_f64 < v
          when .lte? then mm.min_f64 <= v
          when .gt?  then mm.max_f64 > v
          when .gte? then mm.max_f64 >= v
          else            true
          end
        when .string?
          v = lit.value.as?(String)
          return true unless v
          lo = mm.min_str
          hi = mm.max_str
          return false unless lo && hi
          case op
          when .eq?  then v >= lo && v <= hi
          when .lt?  then lo < v
          when .lte? then lo <= v
          when .gt?  then hi > v
          when .gte? then hi >= v
          else            true
          end
        else
          true
        end
      end

      # Converts an integer `ScalarValue` to `Int64`, or returns `nil` for non-integer values.
      private def scalar_to_i64?(sv : ScalarValue) : Int64?
        case v = sv.value
        when Int64  then v
        when Int32  then v.to_i64
        when Int16  then v.to_i64
        when Int8   then v.to_i64
        when UInt32 then v.to_i64
        when UInt16 then v.to_i64
        when UInt8  then v.to_i64
        else             nil
        end
      end

      # Converts a numeric `ScalarValue` to `Float64`, or returns `nil` for non-numeric values.
      private def scalar_to_f64?(sv : ScalarValue) : Float64?
        case v = sv.value
        when Float64 then v
        when Float32 then v.to_f64
        when Int64   then v.to_f64
        when Int32   then v.to_f64
        when Int16   then v.to_f64
        when Int8    then v.to_f64
        else              nil
        end
      end
    end

    # Compressed Roaring-style 16-bit chunked bitmap for UInt32 row postings.
    # Uses sorted `Array(UInt16)` for sparse chunks (<= 4096 entries) and dense
    # 1024 x UInt64 (8 KiB) bitset containers once cardinality exceeds 4096.
    #
    # ```
    # bm = QueryFlow::Bloom::ChunkedBitmap.new
    # bm.add(10_u32)
    # bm.add(42_u32)
    # bm.cardinality # => 2
    # bm.to_row_ids  # => [10_u32, 42_u32]
    # ```
    class ChunkedBitmap
      # Maximum entries stored in a sparse array container before promoting to a dense bitset.
      DENSE_THRESHOLD = 4096
      # Number of `UInt64` words in a dense 65,536-bit chunk container (`1024 * 64`).
      BITSET_WORDS = 1024 # 65536 bits = 1024 x UInt64

      # Internal 16-bit chunk container abstraction backing `ChunkedBitmap`.
      private abstract class Container
        # Inserts a 16-bit low offset, returning either `self` or a promoted container.
        abstract def add(low : UInt16) : Container
        # Returns the number of distinct 16-bit values stored in this container.
        abstract def cardinality : Int32
        # Yields each stored 16-bit value in ascending order.
        abstract def each_low(&block : UInt16 ->) : Nil
        # Returns a deep copy of this container.
        abstract def dup_container : Container
      end

      # Sparse sorted array container storing up to `DENSE_THRESHOLD` 16-bit offsets.
      private class ArrayContainer < Container
        # Sorted 16-bit low offsets stored in this sparse chunk.
        getter values : Array(UInt16)

        # Creates an `ArrayContainer` initialized with sorted `values`.
        def initialize(@values : Array(UInt16) = [] of UInt16)
        end

        # Inserts `low` in sorted order, promoting to `BitsetContainer` if cardinality exceeds `DENSE_THRESHOLD`.
        def add(low : UInt16) : Container
          if @values.empty? || low > @values.last
            @values << low
          else
            idx = @values.bsearch_index { |x| x >= low }
            if idx.nil?
              @values << low
            elsif @values[idx] != low
              @values.insert(idx, low)
            end
          end

          if @values.size > DENSE_THRESHOLD
            bc = BitsetContainer.new
            @values.each { |v| bc.set_bit(v) }
            return bc
          end
          self
        end

        # Returns the number of stored offsets.
        def cardinality : Int32
          @values.size
        end

        # Yields each stored 16-bit offset in ascending order.
        def each_low(&block : UInt16 ->) : Nil
          @values.each { |v| yield v }
        end

        # Returns a shallow-copied `ArrayContainer` with a duplicated values array.
        def dup_container : Container
          ArrayContainer.new(@values.dup)
        end
      end

      # Dense 65,536-bit (8 KiB) bitset container used once a chunk exceeds `DENSE_THRESHOLD`.
      private class BitsetContainer < Container
        # Underlying 1024-word (`UInt64`) bitset storage.
        getter words : Slice(UInt64)
        # Cached popcount of set bits in `#words`.
        getter count : Int32 = 0

        # Allocates an empty zero-initialized 65,536-bit container.
        def initialize
          @words = Slice(UInt64).new(BITSET_WORDS, 0_u64)
        end

        # Creates a `BitsetContainer` from pre-populated `words` and known bit `count`.
        def initialize(@words : Slice(UInt64), @count : Int32)
        end

        # Sets the bit for 16-bit offset `low`, incrementing `#count` if previously unset.
        @[AlwaysInline]
        def set_bit(low : UInt16) : Nil
          w = (low >> 6).to_i32
          mask = 1_u64 << (low & 63)
          if (@words[w] & mask) == 0_u64
            @words[w] |= mask
            @count += 1
          end
        end

        # Sets the bit for `low` and returns `self`.
        def add(low : UInt16) : Container
          set_bit(low)
          self
        end

        # Returns the number of set bits in this container.
        def cardinality : Int32
          @count
        end

        # Yields every set 16-bit offset in ascending order using trailing-zero bit scanning.
        def each_low(&block : UInt16 ->) : Nil
          BITSET_WORDS.times do |w|
            word = @words[w]
            next if word == 0_u64
            base = (w << 6).to_u16
            while word != 0_u64
              tz = word.trailing_zeros_count.to_u16
              yield base + tz
              word &= word - 1_u64
            end
          end
        end

        # Returns a copy of this `BitsetContainer` with duplicated word storage.
        def dup_container : Container
          BitsetContainer.new(@words.dup, @count)
        end
      end

      @chunks = Hash(UInt16, Container).new

      # Inserts `row_id` into the bitmap, automatically promoting sparse chunks
      # to dense bitsets when a chunk exceeds `DENSE_THRESHOLD`.
      def add(row_id : UInt32) : Nil
        hi = (row_id >> 16).to_u16
        lo = (row_id & 0xffff_u32).to_u16
        if existing = @chunks[hi]?
          updated = existing.add(lo)
          @chunks[hi] = updated unless updated.same?(existing)
        else
          c = ArrayContainer.new
          c.add(lo)
          @chunks[hi] = c
        end
      end

      # Returns `true` if no row IDs have been added to this bitmap.
      def empty? : Bool
        @chunks.empty?
      end

      # Returns the total number of distinct row IDs stored across all chunks.
      def cardinality : Int32
        total = 0
        @chunks.each_value { |c| total += c.cardinality }
        total
      end

      # Materializes all stored row IDs in ascending sorted order.
      def to_row_ids : Array(UInt32)
        return [] of UInt32 if @chunks.empty?
        out = Array(UInt32).new(cardinality)
        @chunks.keys.sort!.each do |hi|
          prefix = hi.to_u32 << 16
          @chunks[hi].each_low do |lo|
            out << (prefix | lo.to_u32)
          end
        end
        out
      end

      # Computes the sorted deduplicated union of row IDs across `bitmaps`.
      def self.union(bitmaps : Array(ChunkedBitmap)) : Array(UInt32)
        return [] of UInt32 if bitmaps.empty?
        return bitmaps[0].to_row_ids if bitmaps.size == 1

        # Merge sorted row IDs deduplicating
        merged = Set(UInt32).new
        bitmaps.each do |bm|
          bm.to_row_ids.each { |r| merged << r }
        end
        merged.to_a.sort!
      end

      # Computes the sorted intersection of two ascending `Array(UInt32)` row-ID lists.
      def self.intersect_sorted_u32(a : Array(UInt32), b : Array(UInt32)) : Array(UInt32)
        out = [] of UInt32
        i = 0
        j = 0
        while i < a.size && j < b.size
          av = a[i]
          bv = b[j]
          if av == bv
            out << av
            i += 1
            j += 1
          elsif av < bv
            i += 1
          else
            j += 1
          end
        end
        out
      end
    end

    # Compressed Roaring-style bitmap secondary index for low-cardinality
    # equality (`=`), `IN (...)`, and `IS NULL` queries returning BOTH exact
    # matching batch IDs AND exact matching physical row IDs per batch.
    #
    # ```
    # idx = QueryFlow::Bloom::BitmapIndex.build("status", batches)
    # pred = QueryFlow::BinaryExpr.new(
    #   QueryFlow::ColumnExpr.new("status"),
    #   QueryFlow::BinaryOp::Eq,
    #   QueryFlow::LiteralExpr.new(QueryFlow::ScalarValue.utf8("active")),
    # )
    # batch_ids = idx.evaluate_batches([pred])
    # row_ids = idx.evaluate_rows(0, [pred])
    # ```
    class BitmapIndex < IndexProvider
      # Supported normalized scalar key types indexed by `BitmapIndex`.
      alias KeyValue = Int64 | Float64 | String | Bool

      # Name of the indexed column.
      getter column_name : String
      # Total number of indexed batches.
      getter batch_count : Int32

      # Per-batch postings: batch_id => { key => ChunkedBitmap }
      @postings : Array(Hash(KeyValue, ChunkedBitmap))
      @null_postings : Array(ChunkedBitmap)
      # Global inverted batch presence for O(1) batch lookup
      @value_batches : Hash(KeyValue, Array(Int32))
      @null_batches : Array(Int32)

      # Builds per-batch compressed bitmap postings for `column_name` across `batches`.
      def self.build(
        column_name : String,
        batches : Array(Arrow::RecordBatch),
      ) : BitmapIndex
        postings = Array(Hash(KeyValue, ChunkedBitmap)).new(batches.size)
        null_postings = Array(ChunkedBitmap).new(batches.size)
        value_batches = Hash(KeyValue, Array(Int32)).new
        null_batches = [] of Int32

        batches.each_with_index do |batch, b_idx|
          col_idx = batch.schema.index_of(column_name)
          col = batch[col_idx]
          b_map = Hash(KeyValue, ChunkedBitmap).new
          b_nulls = ChunkedBitmap.new
          has_nulls = col.null_count > 0
          sel = batch.selection

          if sel
            sel_ptr = sel.indices_ptr
            sel.length.times do |i|
              r = sel_ptr[i].to_i32
              ingest_cell(col, r, has_nulls, b_map, b_nulls)
            end
          else
            col.length.times do |r|
              ingest_cell(col, r, has_nulls, b_map, b_nulls)
            end
          end

          b_map.each_key do |k|
            (value_batches[k] ||= [] of Int32) << b_idx
          end
          null_batches << b_idx unless b_nulls.empty?

          postings << b_map
          null_postings << b_nulls
        end

        new(column_name, postings, null_postings, value_batches, null_batches)
      end

      # Inserts row `r` of `col` into either `b_nulls` (if null) or the value's posting bitmap in `b_map`.
      private def self.ingest_cell(
        col : Arrow::ColumnArray,
        r : Int32,
        has_nulls : Bool,
        b_map : Hash(KeyValue, ChunkedBitmap),
        b_nulls : ChunkedBitmap,
      ) : Nil
        if has_nulls && col.null?(r)
          b_nulls.add(r.to_u32)
          return
        end
        key = extract_key(col, r)
        return if key.nil?
        bm = b_map[key]? || (b_map[key] = ChunkedBitmap.new)
        bm.add(r.to_u32)
      end

      # Extracts a normalized `KeyValue` from row `r` of `col`, or returns `nil` for unsupported column types.
      private def self.extract_key(col : Arrow::ColumnArray, r : Int32) : KeyValue?
        case col
        when Arrow::Int64Array      then col.raw_value(r)
        when Arrow::Int32Array      then col.raw_value(r).to_i64
        when Arrow::Int16Array      then col.raw_value(r).to_i64
        when Arrow::Int8Array       then col.raw_value(r).to_i64
        when Arrow::UInt32Array     then col.raw_value(r).to_i64
        when Arrow::UInt16Array     then col.raw_value(r).to_i64
        when Arrow::UInt8Array      then col.raw_value(r).to_i64
        when Arrow::Float64Array    then col.raw_value(r)
        when Arrow::Float32Array    then col.raw_value(r).to_f64
        when Arrow::Utf8ViewArray   then String.new(col.raw_bytes(r))
        when Arrow::BooleanArray    then col.raw_value(r)
        when Arrow::DictionaryArray then extract_key(col.values, col.keys.raw_value(r).to_i32)
        else                             nil
        end
      end

      # Creates a `BitmapIndex` from pre-built per-batch and global inverted postings.
      def initialize(
        @column_name : String,
        @postings : Array(Hash(KeyValue, ChunkedBitmap)),
        @null_postings : Array(ChunkedBitmap),
        @value_batches : Hash(KeyValue, Array(Int32)),
        @null_batches : Array(Int32),
      )
        @batch_count = @postings.size
      end

      # Returns `"bitmap"`.
      def index_kind : String
        "bitmap"
      end

      # Returns the number of distinct non-null values indexed across all batches.
      def distinct_value_count : Int32
        @value_batches.size
      end

      # Returns `true` if `predicate` contains `=`, `IN (...)`, or `IS NULL` on `#column_name`.
      def supports_predicate?(predicate : LogicalExpr) : Bool
        predicate.split_conjuncts.any? do |conj|
          if cmp = extract_col_comparison(conj, @column_name)
            cmp[0].eq?
          elsif extract_in_list(conj, @column_name)
            true
          elsif extract_is_null(conj, @column_name) == false # IS NULL
            true
          else
            false
          end
        end
      end

      # Returns sorted exact matching batch IDs for `predicates`, or `nil` if
      # no conjunct targets `#column_name`.
      def evaluate_batches(predicates : Array(LogicalExpr)) : Array(Int32)?
        candidates : Array(Int32)? = nil

        predicates.each do |pred|
          pred.split_conjuncts.each do |conj|
            matched : Array(Int32)? = nil

            if cmp = extract_col_comparison(conj, @column_name)
              op, lit = cmp
              if op.eq?
                key = scalar_to_key(lit)
                if key.nil?
                  matched = [] of Int32
                else
                  matched = @value_batches[key]?.try(&.dup) || ([] of Int32)
                end
              end
            elsif in_vals = extract_in_list(conj, @column_name)
              bset = Set(Int32).new
              in_vals.each do |sv|
                key = scalar_to_key(sv)
                unless key.nil?
                  if list = @value_batches[key]?
                    list.each { |b| bset << b }
                  end
                end
              end
              matched = bset.to_a.sort!
            elsif extract_is_null(conj, @column_name) == false
              matched = @null_batches.dup
            end

            if m = matched
              candidates = candidates ? intersect_sorted(candidates, m) : m
            end
          end
        end

        candidates
      end

      # Returns sorted exact matching physical row IDs within `batch_id`, or
      # `nil` if no conjunct targets `#column_name`.
      def evaluate_rows(batch_id : Int32, predicates : Array(LogicalExpr)) : Array(UInt32)?
        return nil if batch_id < 0 || batch_id >= @batch_count
        b_map = @postings[batch_id]
        b_nulls = @null_postings[batch_id]

        rows : Array(UInt32)? = nil

        predicates.each do |pred|
          pred.split_conjuncts.each do |conj|
            matched : Array(UInt32)? = nil

            if cmp = extract_col_comparison(conj, @column_name)
              op, lit = cmp
              if op.eq?
                key = scalar_to_key(lit)
                if key.nil?
                  matched = [] of UInt32
                else
                  matched = b_map[key]?.try(&.to_row_ids) || ([] of UInt32)
                end
              end
            elsif in_vals = extract_in_list(conj, @column_name)
              bms = [] of ChunkedBitmap
              in_vals.each do |sv|
                key = scalar_to_key(sv)
                unless key.nil?
                  if bm = b_map[key]?
                    bms << bm
                  end
                end
              end
              matched = ChunkedBitmap.union(bms)
            elsif extract_is_null(conj, @column_name) == false
              matched = b_nulls.to_row_ids
            end

            if m = matched
              rows = rows ? ChunkedBitmap.intersect_sorted_u32(rows, m) : m
            end
          end
        end

        rows
      end

      # Normalizes a non-null `ScalarValue` to a `KeyValue`, or returns `nil` if null or unsupported.
      private def scalar_to_key(sv : ScalarValue) : KeyValue?
        return nil if sv.null?
        case v = sv.value
        when Int64   then v
        when Int32   then v.to_i64
        when Int16   then v.to_i64
        when Int8    then v.to_i64
        when UInt32  then v.to_i64
        when UInt16  then v.to_i64
        when UInt8   then v.to_i64
        when Float64 then v
        when Float32 then v.to_f64
        when String  then v
        when Bool    then v
        else              nil
        end
      end
    end

    # `TableProvider` wrapping an array of `RecordBatch`es (or another
    # `TableProvider`) with one or more pluggable `IndexProvider`s.
    #
    # Advertises `QueryFlow::FilterPushdown::Inexact` for predicates supported by
    # registered indexes, prunes non-matching batches & rows before scanning, and
    # exposes atomic pruning telemetry counters.
    #
    # ```
    # indexed = QueryFlow::Bloom::IndexedTableProvider.new(schema, batches)
    # indexed.add_zone_map_index("ts")
    # indexed.add_bloom_index("user_id", fpp: 0.01)
    # indexed.add_bitmap_index("status")
    # session.register_table("events", indexed)
    # ```
    class IndexedTableProvider
      include QueryFlow::TableProvider

      # Arrow schema of the indexed table.
      getter schema : Arrow::Schema
      # Underlying `Arrow::RecordBatch`es managed by this provider.
      getter batches : Array(Arrow::RecordBatch)
      # Secondary `IndexProvider`s registered on this table.
      getter indexes : Array(IndexProvider)

      @total_batches_evaluated = Atomic(Int64).new(0_i64)
      @batches_pruned = Atomic(Int64).new(0_i64)
      @batches_scanned = Atomic(Int64).new(0_i64)
      @rows_pruned_by_row_index = Atomic(Int64).new(0_i64)
      @queries_accelerated = Atomic(Int64).new(0_i64)
      @owns_batches : Bool

      # Creates an `IndexedTableProvider` over `schema` and `batches` with
      # optional pre-built `indexes`. Set `owns_batches: true` to release
      # `batches` when `#release` is called.
      def initialize(
        @schema : Arrow::Schema,
        @batches : Array(Arrow::RecordBatch),
        @indexes : Array(IndexProvider) = [] of IndexProvider,
        @owns_batches : Bool = false,
      )
      end

      # Opens a scoped `IndexedTableProvider`, yields it to the block, and deterministically
      # releases it (and its batches when `owns_batches: true`) when the block exits.
      def self.open(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        indexes : Array(IndexProvider) = [] of IndexProvider,
        owns_batches : Bool = true,
        & : IndexedTableProvider -> U
      ) : U forall U
        provider = new(schema, batches, indexes, owns_batches: owns_batches)
        begin
          yield provider
        ensure
          provider.release
        end
      end

      # Wraps any `TableProvider` (borrowing batches directly from `MemoryTable`
      # or materializing bounded providers once into indexed batches).
      def self.from_table(
        provider : TableProvider,
        indexes : Array(IndexProvider) = [] of IndexProvider,
        context : TaskContext = TaskContext.new,
      ) : IndexedTableProvider
        if provider.is_a?(MemoryTable)
          new(provider.schema, provider.batches, indexes, owns_batches: false)
        else
          plan = provider.scan(nil, [] of LogicalExpr, nil)
          collected = [] of Arrow::RecordBatch
          plan.output_partitions.times do |p|
            stream = plan.execute(p, context)
            stream.each_batch { |b| collected << b }
          end
          new(provider.schema, collected, indexes, owns_batches: true)
        end
      end

      # Registers a custom `IndexProvider` on this table.
      def add_index(index : IndexProvider) : self
        @indexes << index
        self
      end

      # Builds and registers a `BloomIndex` on `column_name`.
      def add_bloom_index(column_name : String, fpp : Float64 = 0.01) : BloomIndex
        idx = BloomIndex.build(column_name, @batches, fpp: fpp)
        @indexes << idx
        idx
      end

      # Builds and registers a `ZoneMapIndex` on `column_name`.
      def add_zone_map_index(column_name : String) : ZoneMapIndex
        idx = ZoneMapIndex.build(column_name, @batches)
        @indexes << idx
        idx
      end

      # Builds and registers a `BitmapIndex` on `column_name`.
      def add_bitmap_index(column_name : String) : BitmapIndex
        idx = BitmapIndex.build(column_name, @batches)
        @indexes << idx
        idx
      end

      # Cumulative number of batches inspected across scans.
      def total_batches_evaluated : Int64
        @total_batches_evaluated.get
      end

      # Cumulative number of batches skipped by registered indexes.
      def batches_pruned : Int64
        @batches_pruned.get
      end

      # Cumulative number of batches scanned after index pruning.
      def batches_scanned : Int64
        @batches_scanned.get
      end

      # Cumulative number of rows skipped via row-level indexes (e.g. `BitmapIndex`).
      def rows_pruned_by_row_index : Int64
        @rows_pruned_by_row_index.get
      end

      # Cumulative number of scans where at least one index narrowed candidate batches.
      def queries_accelerated : Int64
        @queries_accelerated.get
      end

      # Resets all atomic pruning telemetry counters to zero.
      def reset_counters : Nil
        @total_batches_evaluated.set(0_i64)
        @batches_pruned.set(0_i64)
        @batches_scanned.set(0_i64)
        @rows_pruned_by_row_index.set(0_i64)
        @queries_accelerated.set(0_i64)
      end

      # Always returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Computes aggregate row count and estimated byte size across `#batches`.
      def statistics : TableStatistics?
        rows = @batches.sum(&.row_count.to_i64)
        bytes = @batches.sum { |b| ColumnarSpillCodec.estimate_batch_bytes(b) }
        TableStatistics.new(row_count: rows, total_byte_size: bytes)
      end

      # Advertises `FilterPushdown::Inexact` for predicates supported by any
      # registered index and `FilterPushdown::Unsupported` otherwise.
      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if @indexes.any?(&.supports_predicate?(f))
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      # Evaluates registered indexes against `filters` to prune non-matching
      # batches and rows, returning an `IndexedScanExec` for the surviving data.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        total = @batches.size
        candidate_ids : Array(Int32)? = nil

        unless filters.empty? || @indexes.empty?
          @indexes.each do |idx|
            if ids = idx.evaluate_batches(filters)
              candidate_ids = candidate_ids ? intersect_sorted_i32(candidate_ids, ids) : ids
            end
          end
        end

        selected_ids = candidate_ids || Array(Int32).new(total) { |i| i }
        pruned = (total - selected_ids.size).to_i64

        @total_batches_evaluated.add(total.to_i64)
        @batches_pruned.add(pruned)
        @batches_scanned.add(selected_ids.size.to_i64)
        @queries_accelerated.add(1_i64) unless candidate_ids.nil?

        selected_batches = Array(Arrow::RecordBatch).new(selected_ids.size)
        row_selections = Array(Array(UInt32)?).new(selected_ids.size)

        selected_ids.each do |b_idx|
          batch = @batches[b_idx]
          row_ids : Array(UInt32)? = nil

          unless filters.empty? || @indexes.empty?
            @indexes.each do |idx|
              if rids = idx.evaluate_rows(b_idx, filters)
                row_ids = row_ids ? ChunkedBitmap.intersect_sorted_u32(row_ids, rids) : rids
              end
            end
          end

          if rids = row_ids
            if rids.empty?
              @batches_pruned.add(1_i64)
              @batches_scanned.sub(1_i64)
              @rows_pruned_by_row_index.add(batch.row_count.to_i64)
              next
            end
            pruned_rows = batch.row_count.to_i64 - rids.size.to_i64
            @rows_pruned_by_row_index.add(pruned_rows) if pruned_rows > 0_i64
          end

          selected_batches << batch
          row_selections << row_ids
        end

        IndexedScanExec.new(
          @schema,
          selected_batches,
          row_selections,
          projection,
          fetch,
          total_batches: total,
          pruned_batches: total - selected_batches.size,
        )
      end

      # Releases owned `RecordBatch`es when this provider was constructed with
      # `owns_batches: true` (for example via `.from_table` on a non-memory table).
      def release : Nil
        if @owns_batches
          @batches.each(&.release)
          @batches.clear
        end
      end

      # Computes the sorted intersection of two ascending `Array(Int32)` batch-ID lists.
      private def intersect_sorted_i32(a : Array(Int32), b : Array(Int32)) : Array(Int32)
        out = [] of Int32
        i = 0
        j = 0
        while i < a.size && j < b.size
          av = a[i]
          bv = b[j]
          if av == bv
            out << av
            i += 1
            j += 1
          elsif av < bv
            i += 1
          else
            j += 1
          end
        end
        out
      end
    end

    # Physical scan operator produced by `IndexedTableProvider#scan`.
    # Streams only index-surviving batches and applies optional row-level
    # `SelectionVector`s (from `BitmapIndex`) zero-copy.
    class IndexedScanExec < ExecutionPlan
      # Projected output Arrow schema emitted by this scan.
      getter schema : Arrow::Schema
      # Surviving `Arrow::RecordBatch`es selected after batch-level index pruning.
      getter batches : Array(Arrow::RecordBatch)
      # Optional per-batch sorted physical row IDs selected by row-level indexes.
      getter row_selections : Array(Array(UInt32)?)
      # Optional column projection indices applied to each emitted batch.
      getter projection : Array(Int32)?
      # Optional row limit applied while streaming batches.
      getter fetch : Int64?
      # Number of output partitions used to shard `#batches`.
      getter partitions : Int32
      # Total batch count in the source table before pruning.
      getter total_batches : Int32
      # Number of batches eliminated by secondary indexes for this scan.
      getter pruned_batches : Int32

      @full_schema : Arrow::Schema

      # Creates an `IndexedScanExec` over surviving `batches` and optional per-batch `row_selections`.
      def initialize(
        full_schema : Arrow::Schema,
        @batches : Array(Arrow::RecordBatch),
        @row_selections : Array(Array(UInt32)?),
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
        partitions : Int32 = 1,
        @total_batches : Int32 = 0,
        @pruned_batches : Int32 = 0,
      )
        @full_schema = full_schema
        @schema = if proj = @projection
                    full_schema.project(proj)
                  else
                    full_schema
                  end
        @partitions = if @fetch || @batches.size <= 1
                        1
                      else
                        Math.max(1, Math.min(partitions, @batches.size))
                      end
      end

      # Always returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns `Partitioning::Unknown` with `#partitions` partitions.
      def output_partitioning : Partitioning
        Partitioning::Unknown.new(@partitions)
      end

      # Returns the post-pruning row count estimate (capped by `#fetch` if set).
      def estimated_row_count : Int64?
        total = 0_i64
        @batches.each_with_index do |b, i|
          if rids = @row_selections[i]
            total += rids.size.to_i64
          else
            total += b.row_count.to_i64
          end
        end
        if f = @fetch
          Math.min(total, f)
        else
          total
        end
      end

      # Returns a re-partitioned `IndexedScanExec` when multiple batches can be
      # sharded across `target_partitions` without a `fetch` limit.
      def with_target_partitions(target_partitions : Int32) : ExecutionPlan
        if @partitions == 1 && @fetch.nil? && @batches.size > 1 && target_partitions > 1
          IndexedScanExec.new(
            @full_schema, @batches, @row_selections, @projection, @fetch,
            partitions: target_partitions,
            total_batches: @total_batches,
            pruned_batches: @pruned_batches,
          )
        else
          self
        end
      end

      # Returns an empty array because `IndexedScanExec` is a leaf scan operator.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes `partition` and streams surviving batches with optional
      # projection, row-level `SelectionVector` filtering, and fetch limit.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if partition < 0 || partition >= @partitions
          raise ArgumentError.new("IndexedScanExec partition #{partition} out of range 0...#{@partitions}")
        end

        shard_batches = [] of Arrow::RecordBatch
        shard_sels = [] of Array(UInt32)?
        if @partitions == 1
          shard_batches = @batches
          shard_sels = @row_selections
        else
          idx = partition
          while idx < @batches.size
            shard_batches << @batches[idx]
            shard_sels << @row_selections[idx]
            idx += @partitions
          end
        end

        IndexedScanStream.new(@schema, shard_batches, shard_sels, @projection, @fetch, context)
      end

      # Writes a human-readable EXPLAIN summary including batch pruning counts to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["IndexedScanExec: batches=#{@batches.size}/#{@total_batches} (pruned=#{@pruned_batches})"]
        parts << "partitions=#{@partitions}" if @partitions > 1
        if proj = @projection
          parts << "projection=[#{proj.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(", "))
      end

      # Internal `RecordBatchStream` streaming index-surviving batches with optional projection,
      # row-level `SelectionVector` attachment, and fetch limit.
      private class IndexedScanStream < RecordBatchStream
        # Projected output schema of the stream.
        getter schema : Arrow::Schema

        @batches : Array(Arrow::RecordBatch)
        @row_selections : Array(Array(UInt32)?)
        @projection : Array(Int32)?
        @remaining : Int64?
        @context : TaskContext
        @idx : Int32 = 0
        @state : Int32 = 0 # 0=batches, 1=watermark, 2=eos

        # Creates a scan stream over `batches` and parallel `row_selections`.
        def initialize(
          @schema : Arrow::Schema,
          @batches : Array(Arrow::RecordBatch),
          @row_selections : Array(Array(UInt32)?),
          @projection : Array(Int32)?,
          @remaining : Int64?,
          @context : TaskContext,
        )
        end

        # Emits the next surviving `Arrow::RecordBatch`, `Watermark::MAX`, or `EndOfStream`.
        def next_message : StreamMessage
          @context.check_cancelled!

          if @state == 0
            while @idx < @batches.size
              if (rem = @remaining) && rem <= 0_i64
                break
              end

              raw = @batches[@idx]
              rids = @row_selections[@idx]
              @idx += 1

              next if raw.empty?

              batch = if proj = @projection
                        raw.project_with_schema(proj, @schema)
                      else
                        raw.retain
                      end

              if rids
                sel = Arrow::SelectionVector.from_indices(rids, pool: @context.memory_pool)
                filtered = begin
                  Arrow::RecordBatch.new(
                    batch.schema,
                    batch.columns.map(&.retain),
                    batch.physical_row_count,
                    sel,
                    batch.ops.try(&.retain),
                  )
                rescue ex
                  sel.release
                  batch.release
                  raise ex
                end
                batch.release
                batch = filtered
              end

              if rem = @remaining
                if batch.row_count.to_i64 > rem
                  sliced = batch.slice(0, rem.to_i32)
                  batch.release
                  batch = sliced
                end
                @remaining = rem - batch.row_count.to_i64
              end

              @context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
              return batch
            end

            @state = 1
            return Watermark::MAX
          elsif @state == 1
            @state = 2
            return EndOfStream.new
          else
            return EndOfStream.new
          end
        end

        # Marks the stream closed so subsequent calls return `EndOfStream`.
        def close : Nil
          @state = 2
        end
      end
    end
  end
end

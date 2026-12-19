require "querious-columnar"

module Querious
  module Bloom
    # Typed Min/Max range filter built alongside a `SplitBlockBloomFilter` for
    # whole-batch/zone-map skipping and fast numeric/string bound rejection.
    class MinMaxFilter
      enum Kind : UInt8
        Unset
        Int64
        Float64
        String
      end

      getter kind : Kind = Kind::Unset
      getter count : Int64 = 0_i64
      getter null_count : Int64 = 0_i64
      getter min_i64 : Int64 = Int64::MAX
      getter max_i64 : Int64 = Int64::MIN
      getter min_f64 : Float64 = Float64::INFINITY
      getter max_f64 : Float64 = -Float64::INFINITY
      getter min_str : String? = nil
      getter max_str : String? = nil

      def empty? : Bool
        @count == 0_i64
      end

      def update_null : Nil
        @null_count += 1_i64
      end

      @[AlwaysInline]
      def update(v : Int64) : Nil
        @kind = Kind::Int64 if @kind.unset?
        @min_i64 = v if v < @min_i64
        @max_i64 = v if v > @max_i64
        @count += 1_i64
      end

      # Bulk range update used by fused single-pass build operators.
      @[AlwaysInline]
      def update_range_i64(lo : Int64, hi : Int64, count : Int64) : Nil
        return if count <= 0_i64
        @kind = Kind::Int64 if @kind.unset?
        @min_i64 = lo if lo < @min_i64
        @max_i64 = hi if hi > @max_i64
        @count += count
      end

      @[AlwaysInline]
      def update(v : Int32) : Nil
        update(v.to_i64)
      end

      @[AlwaysInline]
      def update(v : Int16) : Nil
        update(v.to_i64)
      end

      @[AlwaysInline]
      def update(v : Int8) : Nil
        update(v.to_i64)
      end

      @[AlwaysInline]
      def update(v : Float64) : Nil
        return if v.nan?
        @kind = Kind::Float64 if @kind.unset?
        @min_f64 = v if v < @min_f64
        @max_f64 = v if v > @max_f64
        @count += 1_i64
      end

      @[AlwaysInline]
      def update(v : Float32) : Nil
        update(v.to_f64)
      end

      def update(v : String) : Nil
        @kind = Kind::String if @kind.unset?
        if (lo = @min_str).nil? || v < lo
          @min_str = v
        end
        if (hi = @max_str).nil? || v > hi
          @max_str = v
        end
        @count += 1_i64
      end

      def update_bytes_as_string(raw : Bytes) : Nil
        @kind = Kind::String if @kind.unset?
        if (lo = @min_str).nil? || compare_bytes(raw, lo.to_slice) < 0
          @min_str = String.new(raw)
        end
        if (hi = @max_str).nil? || compare_bytes(raw, hi.to_slice) > 0
          @max_str = String.new(raw)
        end
        @count += 1_i64
      end

      # Ingests all rows of `col` (respecting optional `SelectionVector`).
      def update_column(col : Columnar::ColumnArray, selection : Columnar::SelectionVector? = nil) : Nil
        has_nulls = col.null_count > 0
        case col
        when Columnar::Int64Array
          ptr = col.values_ptr
          each_row(col.length, selection) do |r|
            if has_nulls && col.null?(r)
              @null_count += 1_i64
            else
              update(ptr[r])
            end
          end
        when Columnar::Int32Array
          ptr = col.values_ptr
          each_row(col.length, selection) do |r|
            if has_nulls && col.null?(r)
              @null_count += 1_i64
            else
              update(ptr[r].to_i64)
            end
          end
        when Columnar::Int16Array
          ptr = col.values_ptr
          each_row(col.length, selection) do |r|
            if has_nulls && col.null?(r)
              @null_count += 1_i64
            else
              update(ptr[r].to_i64)
            end
          end
        when Columnar::Int8Array
          ptr = col.values_ptr
          each_row(col.length, selection) do |r|
            if has_nulls && col.null?(r)
              @null_count += 1_i64
            else
              update(ptr[r].to_i64)
            end
          end
        when Columnar::Float64Array
          ptr = col.values_ptr
          each_row(col.length, selection) do |r|
            if has_nulls && col.null?(r)
              @null_count += 1_i64
            else
              update(ptr[r])
            end
          end
        when Columnar::Float32Array
          ptr = col.values_ptr
          each_row(col.length, selection) do |r|
            if has_nulls && col.null?(r)
              @null_count += 1_i64
            else
              update(ptr[r].to_f64)
            end
          end
        when Columnar::Utf8ViewArray
          each_row(col.length, selection) do |r|
            if has_nulls && col.null?(r)
              @null_count += 1_i64
            else
              update_bytes_as_string(col.raw_bytes(r))
            end
          end
        end
      end

      @[AlwaysInline]
      def might_contain?(v : Int64) : Bool
        return false if @count == 0_i64
        return true unless @kind.int64?
        v >= @min_i64 && v <= @max_i64
      end

      @[AlwaysInline]
      def might_contain?(v : Int32) : Bool
        might_contain?(v.to_i64)
      end

      @[AlwaysInline]
      def might_contain?(v : Float64) : Bool
        return false if @count == 0_i64 || v.nan?
        return true unless @kind.float64?
        v >= @min_f64 && v <= @max_f64
      end

      @[AlwaysInline]
      def might_contain?(v : Float32) : Bool
        might_contain?(v.to_f64)
      end

      def might_contain?(v : String) : Bool
        return false if @count == 0_i64
        return true unless @kind.string?
        if (lo = @min_str) && v < lo
          return false
        end
        if (hi = @max_str) && v > hi
          return false
        end
        true
      end

      @[AlwaysInline]
      def might_contain_bytes?(raw : Bytes) : Bool
        return false if @count == 0_i64
        return true unless @kind.string?
        if (lo = @min_str) && compare_bytes(raw, lo.to_slice) < 0
          return false
        end
        if (hi = @max_str) && compare_bytes(raw, hi.to_slice) > 0
          return false
        end
        true
      end

      # Range overlap checks for whole-batch / zone-map pruning.
      def overlaps_i64?(lo : Int64, hi : Int64) : Bool
        return false if @count == 0_i64
        return true unless @kind.int64?
        !(hi < @min_i64 || lo > @max_i64)
      end

      def overlaps_f64?(lo : Float64, hi : Float64) : Bool
        return false if @count == 0_i64
        return true unless @kind.float64?
        !(hi < @min_f64 || lo > @max_f64)
      end

      def overlaps_str?(lo : String, hi : String) : Bool
        return false if @count == 0_i64
        return true unless @kind.string?
        if (my_min = @min_str) && hi < my_min
          return false
        end
        if (my_max = @max_str) && lo > my_max
          return false
        end
        true
      end

      def merge!(other : MinMaxFilter) : self
        @null_count += other.null_count
        return self if other.empty?
        if @kind.unset?
          @kind = other.kind
        end
        case @kind
        when .int64?
          @min_i64 = other.min_i64 if other.min_i64 < @min_i64
          @max_i64 = other.max_i64 if other.max_i64 > @max_i64
        when .float64?
          @min_f64 = other.min_f64 if other.min_f64 < @min_f64
          @max_f64 = other.max_f64 if other.max_f64 > @max_f64
        when .string?
          if olo = other.min_str
            @min_str = olo if @min_str.nil? || olo < @min_str.not_nil!
          end
          if ohi = other.max_str
            @max_str = ohi if @max_str.nil? || ohi > @max_str.not_nil!
          end
        end
        @count += other.count
        self
      end

      @[AlwaysInline]
      private def compare_bytes(a : Bytes, b : Bytes) : Int32
        min_len = Math.min(a.size, b.size)
        if min_len > 0
          cmp = LibC.memcmp(a.to_unsafe.as(Void*), b.to_unsafe.as(Void*), min_len.to_u64)
          return cmp if cmp != 0
        end
        a.size <=> b.size
      end

      @[AlwaysInline]
      private def each_row(length : Int32, selection : Columnar::SelectionVector?, &)
        if sel = selection
          sel_ptr = sel.indices_ptr
          sel.length.times { |i| yield sel_ptr[i].to_i32 }
        else
          length.times { |r| yield r }
        end
      end
    end
  end
end

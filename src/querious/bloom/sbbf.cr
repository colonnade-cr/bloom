require "querious-columnar"

module Querious
  module Bloom
    # Fast 64-bit Wyhash/XXH3-style zero-allocation mixer for SBBF hashing.
    module Hasher
      extend self

      SECRET0 = 0xa0761d6478bd642f_u64
      SECRET1 = 0xe7037ed1a0b428db_u64
      SECRET2 = 0x8ebc6af09c88c6e3_u64
      SECRET3 = 0x589965cc75374cc3_u64

      @[AlwaysInline]
      def wymix(a : UInt64, b : UInt64) : UInt64
        r = a.to_u128 &* b.to_u128
        (r.to_u64!) ^ ((r >> 64).to_u64!)
      end

      @[AlwaysInline]
      def hash_u64(v : UInt64) : UInt64
        h = v ^ SECRET0
        h = wymix(h, SECRET1)
        wymix(h ^ 8_u64, SECRET2)
      end

      @[AlwaysInline]
      def hash_i64(v : Int64) : UInt64
        hash_u64(v.to_u64!)
      end

      @[AlwaysInline]
      def hash_i32(v : Int32) : UInt64
        hash_u64(v.to_i64.to_u64!)
      end

      @[AlwaysInline]
      def hash_f64(v : Float64) : UInt64
        # Normalize -0.0 to +0.0 so -0.0 == 0.0 hashes identically
        norm = v == 0.0 ? 0.0 : v
        hash_u64(norm.unsafe_as(UInt64))
      end

      @[AlwaysInline]
      def hash_f32(v : Float32) : UInt64
        hash_f64(v.to_f64)
      end

      @[AlwaysInline]
      def combine(h1 : UInt64, h2 : UInt64) : UInt64
        wymix(h1 ^ SECRET1, h2 ^ SECRET2)
      end

      @[AlwaysInline]
      private def read_u32(ptr : Pointer(UInt8)) : UInt64
        val = 0_u32
        Intrinsics.memcpy(pointerof(val).as(Void*), ptr.as(Void*), 4_u64, false)
        val.to_u64
      end

      @[AlwaysInline]
      private def read_u64(ptr : Pointer(UInt8)) : UInt64
        val = 0_u64
        Intrinsics.memcpy(pointerof(val).as(Void*), ptr.as(Void*), 8_u64, false)
        val
      end

      # Zero-allocation 64-bit Wyhash over raw byte pointers.
      def hash_bytes(ptr : Pointer(UInt8), len : Int32) : UInt64
        seed = SECRET0 ^ wymix(SECRET0, SECRET1)
        a = 0_u64
        b = 0_u64

        if len <= 16
          if len >= 4
            a = (read_u32(ptr) << 32) | read_u32(ptr + ((len >> 3) << 2))
            b = (read_u32(ptr + len - 4) << 32) | read_u32(ptr + len - 4 - ((len >> 3) << 2))
          elsif len > 0
            a = (ptr[0].to_u64 << 16) | (ptr[len >> 1].to_u64 << 8) | ptr[len - 1].to_u64
            b = 0_u64
          else
            a = 0_u64
            b = 0_u64
          end
        else
          i = len
          p = ptr
          if i > 48
            see1 = seed
            see2 = seed
            while i > 48
              seed = wymix(read_u64(p) ^ SECRET1, read_u64(p + 8) ^ seed)
              see1 = wymix(read_u64(p + 16) ^ SECRET2, read_u64(p + 24) ^ see1)
              see2 = wymix(read_u64(p + 32) ^ SECRET3, read_u64(p + 40) ^ see2)
              p += 48
              i -= 48
            end
            seed ^= see1 ^ see2
          end
          while i > 16
            seed = wymix(read_u64(p) ^ SECRET1, read_u64(p + 8) ^ seed)
            i -= 16
            p += 16
          end
          a = read_u64(p + i - 16)
          b = read_u64(p + i - 8)
        end

        wymix(SECRET1 ^ len.to_u64, wymix(a ^ SECRET1, b ^ seed))
      end

      @[AlwaysInline]
      def hash_string(s : String) : UInt64
        hash_bytes(s.to_unsafe, s.bytesize)
      end

      @[AlwaysInline]
      def hash_slice(b : Bytes) : UInt64
        hash_bytes(b.to_unsafe, b.size)
      end

      def hash_value(v : Int64) : UInt64
        hash_i64(v)
      end

      def hash_value(v : Int32) : UInt64
        hash_i32(v)
      end

      def hash_value(v : Int16) : UInt64
        hash_i64(v.to_i64)
      end

      def hash_value(v : Int8) : UInt64
        hash_i64(v.to_i64)
      end

      def hash_value(v : UInt64) : UInt64
        hash_u64(v)
      end

      def hash_value(v : UInt32) : UInt64
        hash_u64(v.to_u64)
      end

      def hash_value(v : UInt16) : UInt64
        hash_u64(v.to_u64)
      end

      def hash_value(v : UInt8) : UInt64
        hash_u64(v.to_u64)
      end

      def hash_value(v : Float64) : UInt64
        hash_f64(v)
      end

      def hash_value(v : Float32) : UInt64
        hash_f32(v)
      end

      def hash_value(v : String) : UInt64
        hash_string(v)
      end

      def hash_value(v : Bytes) : UInt64
        hash_slice(v)
      end

      def hash_value(v : Bool) : UInt64
        hash_u64(v ? 1_u64 : 0_u64)
      end

      def hash_scalar(sv : ScalarValue) : UInt64?
        return nil if sv.null?
        v = sv.value
        case v
        when Int64   then hash_i64(v)
        when Int32   then hash_i32(v)
        when Int16   then hash_i64(v.to_i64)
        when Int8    then hash_i64(v.to_i64)
        when UInt64  then hash_u64(v)
        when UInt32  then hash_u64(v.to_u64)
        when UInt16  then hash_u64(v.to_u64)
        when UInt8   then hash_u64(v.to_u64)
        when Float64 then hash_f64(v)
        when Float32 then hash_f32(v)
        when String  then hash_string(v)
        when Bytes   then hash_slice(v)
        when Bool    then hash_u64(v ? 1_u64 : 0_u64)
        else              nil
        end
      end

      # Hashes a single non-null cell of `col` at physical row `r` with zero String allocations.
      @[AlwaysInline]
      def hash_column_row(col : Columnar::ColumnArray, r : Int32) : UInt64?
        return nil if col.null?(r)
        case col
        when Columnar::Int64Array   then hash_i64(col.raw_value(r))
        when Columnar::Int32Array   then hash_i32(col.raw_value(r))
        when Columnar::Int16Array   then hash_i64(col.raw_value(r).to_i64)
        when Columnar::Int8Array    then hash_i64(col.raw_value(r).to_i64)
        when Columnar::UInt64Array  then hash_u64(col.raw_value(r))
        when Columnar::UInt32Array  then hash_u64(col.raw_value(r).to_u64)
        when Columnar::UInt16Array  then hash_u64(col.raw_value(r).to_u64)
        when Columnar::UInt8Array   then hash_u64(col.raw_value(r).to_u64)
        when Columnar::Float64Array then hash_f64(col.raw_value(r))
        when Columnar::Float32Array then hash_f32(col.raw_value(r))
        when Columnar::Utf8ViewArray
          raw = col.raw_bytes(r)
          hash_bytes(raw.to_unsafe, raw.size)
        when Columnar::BinaryViewArray
          raw = col.raw_bytes(r)
          hash_bytes(raw.to_unsafe, raw.size)
        when Columnar::BooleanArray    then hash_u64(col.raw_value(r) ? 1_u64 : 0_u64)
        when Columnar::ConstantArray   then hash_column_row(col.value, 0)
        when Columnar::DictionaryArray then hash_column_row(col.values, col.keys.raw_value(r).to_i32)
        else                                nil
        end
      end

      # Returns true if `dt` is supported for Bloom hashing.
      def supported_type?(dt : Columnar::DataType) : Bool
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?,
             .uint8?, .uint16?, .uint32?, .uint64?,
             .float32?, .float64?, .utf8_view?, .binary_view?,
             .boolean?, .date32?, .timestamp?, .duration?
          true
        else
          false
        end
      end
    end

    # Putze/Sanders/Singler 256-bit (8 x UInt32) cache-line-aligned Split-Block
    # Bloom Filter (SBBF), matching the Apache Parquet & DataFusion specification.
    #
    # Each insert or probe touches a single 32-byte (256-bit) block aligned on a
    # 64-byte cache-line boundary, setting/checking 1 bit in each of its 8 UInt32
    # lanes using the standard Parquet 8-salt multiplicative hash mask.
    class SplitBlockBloomFilter
      BYTES_PER_BLOCK = 32
      WORDS_PER_BLOCK =  8
      MIN_BYTES       = 32
      MAX_BYTES       = 128 * 1024 * 1024 # 128 MiB Parquet spec ceiling

      SALT = StaticArray[
        0x47b6137b_u32,
        0x44974d91_u32,
        0x8824ad5b_u32,
        0xa2b7289d_u32,
        0x705495c7_u32,
        0x2df1424b_u32,
        0x9efc4947_u32,
        0x5c6bfb31_u32,
      ]

      getter num_blocks : Int32
      getter num_bytes : Int32

      @backing : Bytes
      @blocks : Pointer(UInt32)

      # Computes optimal power-of-two byte size for `ndv` distinct values and
      # target false-positive probability `fpp` using the Parquet SBBF formula.
      def self.optimal_num_bytes(ndv : Int64, fpp : Float64 = 0.01) : Int32
        if ndv <= 0
          return MIN_BYTES
        end
        unless fpp > 0.0 && fpp < 1.0
          raise ArgumentError.new("fpp must be in (0.0, 1.0), got #{fpp}")
        end

        # Parquet SBBF formula: m = -8 * ndv / ln(1 - fpp^(1/8)) bits
        # => bytes = -ndv / ln(1 - fpp^(1/8))
        denom = Math.log(1.0 - (fpp ** (1.0 / 8.0)))
        raw_bytes = (-ndv.to_f64 / denom).ceil.to_i64
        raw_bytes = Math.max(MIN_BYTES.to_i64, raw_bytes)
        raw_bytes = Math.min(MAX_BYTES.to_i64, raw_bytes)

        # Round up to next power of 2 >= MIN_BYTES
        pow2 = MIN_BYTES.to_i64
        while pow2 < raw_bytes && pow2 < MAX_BYTES.to_i64
          pow2 <<= 1
        end
        pow2.to_i32
      end

      # Creates a SplitBlockBloomFilter sized for `ndv` expected distinct values
      # and target false-positive probability `fpp`.
      def self.for_expected_ndv(ndv : Int64, fpp : Float64 = 0.01) : SplitBlockBloomFilter
        new(optimal_num_bytes(ndv, fpp))
      end

      # Deserializes a Parquet-compatible SBBF byte buffer (raw little-endian 32-byte blocks).
      def self.from_bytes(bytes : Bytes) : SplitBlockBloomFilter
        if bytes.size < MIN_BYTES || (bytes.size % BYTES_PER_BLOCK) != 0
          raise ArgumentError.new(
            "Invalid SBBF byte length #{bytes.size}: must be a non-zero multiple of #{BYTES_PER_BLOCK}"
          )
        end
        bf = new(bytes.size)
        dst = bf.blocks_ptr
        words = bytes.size // 4
        {% if flag?(:big_endian) %}
          words.times do |i|
            off = i * 4
            dst[i] = bytes[off].to_u32 |
                     (bytes[off + 1].to_u32 << 8) |
                     (bytes[off + 2].to_u32 << 16) |
                     (bytes[off + 3].to_u32 << 24)
          end
        {% else %}
          Intrinsics.memcpy(dst.as(Void*), bytes.to_unsafe.as(Void*), bytes.size.to_u64, false)
        {% end %}
        bf
      end

      def initialize(num_bytes : Int32)
        if num_bytes < MIN_BYTES || (num_bytes % BYTES_PER_BLOCK) != 0
          raise ArgumentError.new(
            "num_bytes must be a multiple of #{BYTES_PER_BLOCK} (>= #{MIN_BYTES}), got #{num_bytes}"
          )
        end
        @num_bytes = num_bytes
        @num_blocks = num_bytes // BYTES_PER_BLOCK
        # Allocate with 64-byte padding to guarantee 64-byte cache-line alignment.
        @backing = Bytes.new(num_bytes + 64, 0_u8)
        base_addr = @backing.to_unsafe.address
        aligned_addr = (base_addr + 63_u64) & ~63_u64
        @blocks = Pointer(UInt32).new(aligned_addr)
      end

      def bit_size : Int64
        @num_bytes.to_i64 * 8_i64
      end

      def blocks_ptr : Pointer(UInt32)
        @blocks
      end

      # Inserts a pre-computed 64-bit hash into the SBBF (zero allocations).
      @[AlwaysInline]
      def insert_hash(h : UInt64) : Nil
        block_idx = (((h >> 32) &* @num_blocks.to_u64) >> 32).to_i32
        base = @blocks + (block_idx << 3)
        key = h.to_u32!

        base[0] |= 1_u32 << ((key &* SALT.unsafe_fetch(0)) >> 27)
        base[1] |= 1_u32 << ((key &* SALT.unsafe_fetch(1)) >> 27)
        base[2] |= 1_u32 << ((key &* SALT.unsafe_fetch(2)) >> 27)
        base[3] |= 1_u32 << ((key &* SALT.unsafe_fetch(3)) >> 27)
        base[4] |= 1_u32 << ((key &* SALT.unsafe_fetch(4)) >> 27)
        base[5] |= 1_u32 << ((key &* SALT.unsafe_fetch(5)) >> 27)
        base[6] |= 1_u32 << ((key &* SALT.unsafe_fetch(6)) >> 27)
        base[7] |= 1_u32 << ((key &* SALT.unsafe_fetch(7)) >> 27)
      end

      # Probes a pre-computed 64-bit hash against the SBBF (zero allocations).
      @[AlwaysInline]
      def might_contain_hash?(h : UInt64) : Bool
        block_idx = (((h >> 32) &* @num_blocks.to_u64) >> 32).to_i32
        base = @blocks + (block_idx << 3)
        key = h.to_u32!

        return false if (base[0] & (1_u32 << ((key &* SALT.unsafe_fetch(0)) >> 27))) == 0_u32
        return false if (base[1] & (1_u32 << ((key &* SALT.unsafe_fetch(1)) >> 27))) == 0_u32
        return false if (base[2] & (1_u32 << ((key &* SALT.unsafe_fetch(2)) >> 27))) == 0_u32
        return false if (base[3] & (1_u32 << ((key &* SALT.unsafe_fetch(3)) >> 27))) == 0_u32
        return false if (base[4] & (1_u32 << ((key &* SALT.unsafe_fetch(4)) >> 27))) == 0_u32
        return false if (base[5] & (1_u32 << ((key &* SALT.unsafe_fetch(5)) >> 27))) == 0_u32
        return false if (base[6] & (1_u32 << ((key &* SALT.unsafe_fetch(6)) >> 27))) == 0_u32
        (base[7] & (1_u32 << ((key &* SALT.unsafe_fetch(7)) >> 27))) != 0_u32
      end

      # Typed insert helpers
      def insert(value : Int64 | Int32 | Int16 | Int8 | UInt64 | UInt32 | UInt16 | UInt8 | Float64 | Float32 | String | Bytes | Bool) : Nil
        insert_hash(Hasher.hash_value(value))
      end

      # Typed membership test helpers
      def might_contain?(value : Int64 | Int32 | Int16 | Int8 | UInt64 | UInt32 | UInt16 | UInt8 | Float64 | Float32 | String | Bytes | Bool) : Bool
        might_contain_hash?(Hasher.hash_value(value))
      end

      def insert_scalar(sv : ScalarValue) : Bool
        if h = Hasher.hash_scalar(sv)
          insert_hash(h)
          true
        else
          false
        end
      end

      def might_contain_scalar?(sv : ScalarValue) : Bool
        if h = Hasher.hash_scalar(sv)
          might_contain_hash?(h)
        else
          false
        end
      end

      # Bitwise OR merge of another equal-sized SBBF into `self`.
      def merge!(other : SplitBlockBloomFilter) : self
        unless @num_blocks == other.num_blocks
          raise ArgumentError.new(
            "Cannot merge SBBFs of different sizes: #{@num_bytes} bytes vs #{other.num_bytes} bytes"
          )
        end
        qwords = @num_bytes // 8
        dst = @blocks.as(Pointer(UInt64))
        src = other.blocks_ptr.as(Pointer(UInt64))
        qwords.times do |i|
          dst[i] |= src[i]
        end
        self
      end

      # Serializes to Parquet SBBF-compatible little-endian raw bytes.
      def to_bytes : Bytes
        result = Bytes.new(@num_bytes)
        {% if flag?(:big_endian) %}
          words = @num_bytes // 4
          words.times do |i|
            w = @blocks[i]
            off = i * 4
            result[off] = (w & 0xff_u32).to_u8
            result[off + 1] = ((w >> 8) & 0xff_u32).to_u8
            result[off + 2] = ((w >> 16) & 0xff_u32).to_u8
            result[off + 3] = ((w >> 24) & 0xff_u32).to_u8
          end
        {% else %}
          Intrinsics.memcpy(result.to_unsafe.as(Void*), @blocks.as(Void*), @num_bytes.to_u64, false)
        {% end %}
        result
      end

      # Counts total set bits across all blocks using hardware popcount.
      def set_bit_count : Int64
        qwords = @num_bytes // 8
        ptr = @blocks.as(Pointer(UInt64))
        total = 0_i64
        qwords.times do |i|
          total += ptr[i].popcount.to_i64
        end
        total
      end

      def fill_ratio : Float64
        set_bit_count.to_f64 / bit_size.to_f64
      end

      # Inserts all non-null values from a `ColumnArray` (respecting optional
      # `SelectionVector`). Zero `String` allocations on `Utf8ViewArray`.
      # Returns the number of non-null rows inserted.
      def insert_column(col : Columnar::ColumnArray, selection : Columnar::SelectionVector? = nil) : Int64
        inserted = 0_i64
        has_nulls = col.null_count > 0

        case col
        when Columnar::Int64Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            insert_hash(Hasher.hash_i64(ptr[r]))
            inserted += 1_i64
          end
        when Columnar::Int32Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            insert_hash(Hasher.hash_i32(ptr[r]))
            inserted += 1_i64
          end
        when Columnar::UInt64Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            insert_hash(Hasher.hash_u64(ptr[r]))
            inserted += 1_i64
          end
        when Columnar::UInt32Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            insert_hash(Hasher.hash_u64(ptr[r].to_u64))
            inserted += 1_i64
          end
        when Columnar::Float64Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            insert_hash(Hasher.hash_f64(ptr[r]))
            inserted += 1_i64
          end
        when Columnar::Float32Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            insert_hash(Hasher.hash_f32(ptr[r]))
            inserted += 1_i64
          end
        when Columnar::Utf8ViewArray
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            raw = col.raw_bytes(r)
            insert_hash(Hasher.hash_bytes(raw.to_unsafe, raw.size))
            inserted += 1_i64
          end
        when Columnar::BinaryViewArray
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            raw = col.raw_bytes(r)
            insert_hash(Hasher.hash_bytes(raw.to_unsafe, raw.size))
            inserted += 1_i64
          end
        else
          each_physical_row(col.length, selection) do |r|
            if h = Hasher.hash_column_row(col, r)
              insert_hash(h)
              inserted += 1_i64
            end
          end
        end

        inserted
      end

      # Inserts composite multi-column keys into the SBBF (skipping rows where any key is null).
      def insert_columns(cols : Array(Columnar::ColumnArray), selection : Columnar::SelectionVector? = nil) : Int64
        return insert_column(cols[0], selection) if cols.size == 1
        return 0_i64 if cols.empty?

        inserted = 0_i64
        each_physical_row(cols[0].length, selection) do |r|
          h = hash_composite_row(cols, r)
          if h
            insert_hash(h)
            inserted += 1_i64
          end
        end
        inserted
      end

      # Vectorized batch filter: probes every active row of `col` against this
      # SBBF and returns a `Columnar::SelectionVector` of matching physical row
      # indices (allocated from `pool`). Zero `String` allocations on `Utf8ViewArray`.
      def filter_column(
        col : Columnar::ColumnArray,
        selection : Columnar::SelectionVector? = nil,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Columnar::SelectionVector
        n = selection ? selection.length : col.length
        buf = Columnar::AlignedBuffer.allocate(n * sizeof(UInt32), pool: pool, zero: false)
        out_ptr = buf.as_ptr(UInt32)
        count = 0
        has_nulls = col.null_count > 0

        case col
        when Columnar::Int64Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            if might_contain_hash?(Hasher.hash_i64(ptr[r]))
              out_ptr[count] = r.to_u32
              count += 1
            end
          end
        when Columnar::Int32Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            if might_contain_hash?(Hasher.hash_i32(ptr[r]))
              out_ptr[count] = r.to_u32
              count += 1
            end
          end
        when Columnar::UInt64Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            if might_contain_hash?(Hasher.hash_u64(ptr[r]))
              out_ptr[count] = r.to_u32
              count += 1
            end
          end
        when Columnar::UInt32Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            if might_contain_hash?(Hasher.hash_u64(ptr[r].to_u64))
              out_ptr[count] = r.to_u32
              count += 1
            end
          end
        when Columnar::Float64Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            if might_contain_hash?(Hasher.hash_f64(ptr[r]))
              out_ptr[count] = r.to_u32
              count += 1
            end
          end
        when Columnar::Float32Array
          ptr = col.values_ptr
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            if might_contain_hash?(Hasher.hash_f32(ptr[r]))
              out_ptr[count] = r.to_u32
              count += 1
            end
          end
        when Columnar::Utf8ViewArray
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            raw = col.raw_bytes(r)
            if might_contain_hash?(Hasher.hash_bytes(raw.to_unsafe, raw.size))
              out_ptr[count] = r.to_u32
              count += 1
            end
          end
        when Columnar::BinaryViewArray
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            raw = col.raw_bytes(r)
            if might_contain_hash?(Hasher.hash_bytes(raw.to_unsafe, raw.size))
              out_ptr[count] = r.to_u32
              count += 1
            end
          end
        else
          each_physical_row(col.length, selection) do |r|
            if h = Hasher.hash_column_row(col, r)
              if might_contain_hash?(h)
                out_ptr[count] = r.to_u32
                count += 1
              end
            end
          end
        end

        Columnar::SelectionVector.new(buf, count)
      end

      # Vectorized composite multi-key batch filter.
      def filter_columns(
        cols : Array(Columnar::ColumnArray),
        selection : Columnar::SelectionVector? = nil,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Columnar::SelectionVector
        return filter_column(cols[0], selection, pool) if cols.size == 1

        n = selection ? selection.length : (cols.empty? ? 0 : cols[0].length)
        buf = Columnar::AlignedBuffer.allocate(n * sizeof(UInt32), pool: pool, zero: false)
        out_ptr = buf.as_ptr(UInt32)
        count = 0

        unless cols.empty?
          each_physical_row(cols[0].length, selection) do |r|
            if h = hash_composite_row(cols, r)
              if might_contain_hash?(h)
                out_ptr[count] = r.to_u32
                count += 1
              end
            end
          end
        end

        Columnar::SelectionVector.new(buf, count)
      end

      @[AlwaysInline]
      private def hash_composite_row(cols : Array(Columnar::ColumnArray), r : Int32) : UInt64?
        h0 = Hasher.hash_column_row(cols[0], r)
        return nil unless h0
        acc = h0
        i = 1
        while i < cols.size
          hi = Hasher.hash_column_row(cols[i], r)
          return nil unless hi
          acc = Hasher.combine(acc, hi)
          i += 1
        end
        acc
      end

      @[AlwaysInline]
      private def each_physical_row(length : Int32, selection : Columnar::SelectionVector?, &)
        if sel = selection
          sel_ptr = sel.indices_ptr
          sel.length.times do |i|
            yield sel_ptr[i].to_i32
          end
        else
          length.times do |r|
            yield r
          end
        end
      end
    end
  end
end

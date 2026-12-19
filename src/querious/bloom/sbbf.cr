require "querious-columnar"

module Querious
  module Bloom
    # Official Apache Parquet SBBF XXH64 (seed = 0) zero-allocation hasher.
    #
    # Matches `parquet::bloom_filter::Sbbf` (`twox_hash::XxHash64::oneshot(0, bytes)`):
    # - `Int64` / `UInt64` -> 8 little-endian bytes (`xxh64_u64`)
    # - `Int32` / `UInt32` -> 4 little-endian bytes (`xxh64_u32`)
    # - `Float64` -> `unsafe_as(UInt64)` 8 little-endian bytes (`xxh64_u64`)
    # - `Float32` -> `unsafe_as(UInt32)` 4 little-endian bytes (`xxh64_u32`)
    # - `String` / `Bytes` -> raw UTF-8 / byte slice (`xxh64_bytes`)
    module Hasher
      extend self

      PRIME64_1 = 0x9E3779B185EBCA87_u64
      PRIME64_2 = 0xC2B2AE3D27D4EB4F_u64
      PRIME64_3 = 0x165667B19E3779F9_u64
      PRIME64_4 = 0x85EBCA77C2B2AE63_u64
      PRIME64_5 = 0x27D4EB2F165667C5_u64

      @[AlwaysInline]
      private def rotl64(x : UInt64, r : Int32) : UInt64
        x.unsafe_shl(r) | x.unsafe_shr(64 &- r)
      end

      @[AlwaysInline]
      private def xxh64_round(acc : UInt64, input : UInt64) : UInt64
        acc &+= input &* PRIME64_2
        acc = rotl64(acc, 31)
        acc &* PRIME64_1
      end

      @[AlwaysInline]
      private def xxh64_merge_round(acc : UInt64, val : UInt64) : UInt64
        v = xxh64_round(0_u64, val)
        acc ^= v
        acc &* PRIME64_1 &+ PRIME64_4
      end

      @[AlwaysInline]
      private def xxh64_avalanche(h : UInt64) : UInt64
        h ^= h.unsafe_shr(33)
        h &*= PRIME64_2
        h ^= h.unsafe_shr(29)
        h &*= PRIME64_3
        h ^ h.unsafe_shr(32)
      end

      # Spec-exact zero-branch XXH64 (seed = 0) for 8 little-endian bytes.
      @[AlwaysInline]
      def xxh64_u64(v : UInt64) : UInt64
        h = (PRIME64_5 &+ 8_u64) ^ (rotl64(v &* PRIME64_2, 31) &* PRIME64_1)
        h = rotl64(h, 27) &* PRIME64_1 &+ PRIME64_4
        xxh64_avalanche(h)
      end

      # Spec-exact zero-branch XXH64 (seed = 0) for 4 little-endian bytes.
      @[AlwaysInline]
      def xxh64_u32(v : UInt32) : UInt64
        h = (PRIME64_5 &+ 4_u64) ^ (v.to_u64 &* PRIME64_1)
        h = rotl64(h, 23) &* PRIME64_2 &+ PRIME64_3
        xxh64_avalanche(h)
      end

      @[AlwaysInline]
      def hash_u64(v : UInt64) : UInt64
        xxh64_u64(v)
      end

      @[AlwaysInline]
      def hash_i64(v : Int64) : UInt64
        xxh64_u64(v.to_u64!)
      end

      @[AlwaysInline]
      def hash_u32(v : UInt32) : UInt64
        xxh64_u32(v)
      end

      @[AlwaysInline]
      def hash_i32(v : Int32) : UInt64
        xxh64_u32(v.to_u32!)
      end

      @[AlwaysInline]
      def hash_f64(v : Float64) : UInt64
        xxh64_u64(v.unsafe_as(UInt64))
      end

      @[AlwaysInline]
      def hash_f32(v : Float32) : UInt64
        xxh64_u32(v.unsafe_as(UInt32))
      end

      @[AlwaysInline]
      def combine(h1 : UInt64, h2 : UInt64) : UInt64
        h = h1 ^ (rotl64(h2 &* PRIME64_2, 31) &* PRIME64_1)
        h = rotl64(h, 27) &* PRIME64_1 &+ PRIME64_4
        xxh64_avalanche(h)
      end

      @[AlwaysInline]
      private def read_u32_le(ptr : Pointer(UInt8)) : UInt32
        {% if flag?(:big_endian) %}
          ptr[0].to_u32 | (ptr[1].to_u32 << 8) | (ptr[2].to_u32 << 16) | (ptr[3].to_u32 << 24)
        {% else %}
          val = 0_u32
          Intrinsics.memcpy(pointerof(val).as(Void*), ptr.as(Void*), 4_u64, false)
          val
        {% end %}
      end

      @[AlwaysInline]
      private def read_u64_le(ptr : Pointer(UInt8)) : UInt64
        {% if flag?(:big_endian) %}
          read_u32_le(ptr).to_u64 | (read_u32_le(ptr + 4).to_u64 << 32)
        {% else %}
          val = 0_u64
          Intrinsics.memcpy(pointerof(val).as(Void*), ptr.as(Void*), 8_u64, false)
          val
        {% end %}
      end

      # Spec-exact Apache Parquet XXH64 (seed = 0) over raw byte pointers.
      def xxh64_bytes(ptr : Pointer(UInt8), len : Int32) : UInt64
        p = ptr
        end_ptr = ptr + len

        if len >= 32
          limit = end_ptr - 32
          v1 = PRIME64_1 &+ PRIME64_2
          v2 = PRIME64_2
          v3 = 0_u64
          v4 = 0_u64 &- PRIME64_1

          while p <= limit
            v1 = xxh64_round(v1, read_u64_le(p))
            v2 = xxh64_round(v2, read_u64_le(p + 8))
            v3 = xxh64_round(v3, read_u64_le(p + 16))
            v4 = xxh64_round(v4, read_u64_le(p + 24))
            p += 32
          end

          h64 = rotl64(v1, 1) &+ rotl64(v2, 7) &+ rotl64(v3, 12) &+ rotl64(v4, 18)
          h64 = xxh64_merge_round(h64, v1)
          h64 = xxh64_merge_round(h64, v2)
          h64 = xxh64_merge_round(h64, v3)
          h64 = xxh64_merge_round(h64, v4)
        else
          h64 = PRIME64_5
        end

        h64 &+= len.to_u64

        while p + 8 <= end_ptr
          k1 = xxh64_round(0_u64, read_u64_le(p))
          h64 ^= k1
          h64 = rotl64(h64, 27) &* PRIME64_1 &+ PRIME64_4
          p += 8
        end

        if p + 4 <= end_ptr
          h64 ^= read_u32_le(p).to_u64 &* PRIME64_1
          h64 = rotl64(h64, 23) &* PRIME64_2 &+ PRIME64_3
          p += 4
        end

        while p < end_ptr
          h64 ^= p.value.to_u64 &* PRIME64_5
          h64 = rotl64(h64, 11) &* PRIME64_1
          p += 1
        end

        xxh64_avalanche(h64)
      end

      @[AlwaysInline]
      def hash_bytes(ptr : Pointer(UInt8), len : Int32) : UInt64
        xxh64_bytes(ptr, len)
      end

      @[AlwaysInline]
      def hash_string(s : String) : UInt64
        xxh64_bytes(s.to_unsafe, s.bytesize)
      end

      @[AlwaysInline]
      def hash_slice(b : Bytes) : UInt64
        xxh64_bytes(b.to_unsafe, b.size)
      end

      @[AlwaysInline]
      def hash_value(v : Int64) : UInt64
        hash_i64(v)
      end

      @[AlwaysInline]
      def hash_value(v : Int32) : UInt64
        hash_i32(v)
      end

      @[AlwaysInline]
      def hash_value(v : Int16) : UInt64
        hash_i32(v.to_i32)
      end

      @[AlwaysInline]
      def hash_value(v : Int8) : UInt64
        hash_i32(v.to_i32)
      end

      @[AlwaysInline]
      def hash_value(v : UInt64) : UInt64
        hash_u64(v)
      end

      @[AlwaysInline]
      def hash_value(v : UInt32) : UInt64
        hash_u32(v)
      end

      @[AlwaysInline]
      def hash_value(v : UInt16) : UInt64
        hash_u32(v.to_u32)
      end

      @[AlwaysInline]
      def hash_value(v : UInt8) : UInt64
        hash_u32(v.to_u32)
      end

      @[AlwaysInline]
      def hash_value(v : Float64) : UInt64
        hash_f64(v)
      end

      @[AlwaysInline]
      def hash_value(v : Float32) : UInt64
        hash_f32(v)
      end

      @[AlwaysInline]
      def hash_value(v : String) : UInt64
        hash_string(v)
      end

      @[AlwaysInline]
      def hash_value(v : Bytes) : UInt64
        hash_slice(v)
      end

      @[AlwaysInline]
      def hash_value(v : Bool) : UInt64
        hash_u32(v ? 1_u32 : 0_u32)
      end

      def hash_scalar(sv : ScalarValue) : UInt64?
        return nil if sv.null?
        v = sv.value
        case v
        when Int64   then hash_i64(v)
        when Int32   then hash_i32(v)
        when Int16   then hash_i32(v.to_i32)
        when Int8    then hash_i32(v.to_i32)
        when UInt64  then hash_u64(v)
        when UInt32  then hash_u32(v)
        when UInt16  then hash_u32(v.to_u32)
        when UInt8   then hash_u32(v.to_u32)
        when Float64 then hash_f64(v)
        when Float32 then hash_f32(v)
        when String  then hash_string(v)
        when Bytes   then hash_slice(v)
        when Bool    then hash_u32(v ? 1_u32 : 0_u32)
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
        when Columnar::Int16Array   then hash_i32(col.raw_value(r).to_i32)
        when Columnar::Int8Array    then hash_i32(col.raw_value(r).to_i32)
        when Columnar::UInt64Array  then hash_u64(col.raw_value(r))
        when Columnar::UInt32Array  then hash_u32(col.raw_value(r))
        when Columnar::UInt16Array  then hash_u32(col.raw_value(r).to_u32)
        when Columnar::UInt8Array   then hash_u32(col.raw_value(r).to_u32)
        when Columnar::Float64Array then hash_f64(col.raw_value(r))
        when Columnar::Float32Array then hash_f32(col.raw_value(r))
        when Columnar::Utf8ViewArray
          raw = col.raw_bytes(r)
          xxh64_bytes(raw.to_unsafe, raw.size)
        when Columnar::BinaryViewArray
          raw = col.raw_bytes(r)
          xxh64_bytes(raw.to_unsafe, raw.size)
        when Columnar::BooleanArray    then hash_u32(col.raw_value(r) ? 1_u32 : 0_u32)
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

      @num_blocks_u64 : UInt64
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
        @num_blocks_u64 = @num_blocks.to_u64
        # Allocate with 64-byte padding to guarantee 64-byte cache-line alignment.
        # `Bytes.new(size)` allocates zero-initialized memory via GC.malloc_atomic.
        @backing = Bytes.new(num_bytes + 64)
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
      # Keeps 8 contiguous `UInt32` lanes so LLVM SLP-vectorizes directly to NEON/AVX2.
      @[AlwaysInline]
      def insert_hash(h : UInt64) : Nil
        block_idx = (h.unsafe_shr(32) &* @num_blocks_u64).unsafe_shr(32)
        base = @blocks + block_idx.unsafe_shl(3)
        key = h.to_u32!

        base[0] |= 1_u32.unsafe_shl((key &* 0x47b6137b_u32).unsafe_shr(27))
        base[1] |= 1_u32.unsafe_shl((key &* 0x44974d91_u32).unsafe_shr(27))
        base[2] |= 1_u32.unsafe_shl((key &* 0x8824ad5b_u32).unsafe_shr(27))
        base[3] |= 1_u32.unsafe_shl((key &* 0xa2b7289d_u32).unsafe_shr(27))
        base[4] |= 1_u32.unsafe_shl((key &* 0x705495c7_u32).unsafe_shr(27))
        base[5] |= 1_u32.unsafe_shl((key &* 0x2df1424b_u32).unsafe_shr(27))
        base[6] |= 1_u32.unsafe_shl((key &* 0x9efc4947_u32).unsafe_shr(27))
        base[7] |= 1_u32.unsafe_shl((key &* 0x5c6bfb31_u32).unsafe_shr(27))
      end

      # Branchless SBBF probe over a single 256-bit block (zero allocations,
      # zero branch mispredictions, LLVM SLP-vectorizable across 8 x UInt32 lanes).
      # All 8 lane bits are set iff `(~base[i] & mask[i]) == 0` for every lane `i` in `0..7`.
      @[AlwaysInline]
      def might_contain_hash?(h : UInt64) : Bool
        block_idx = (h.unsafe_shr(32) &* @num_blocks_u64).unsafe_shr(32)
        base = @blocks + block_idx.unsafe_shl(3)
        key = h.to_u32!

        m0 = 1_u32.unsafe_shl((key &* 0x47b6137b_u32).unsafe_shr(27))
        m1 = 1_u32.unsafe_shl((key &* 0x44974d91_u32).unsafe_shr(27))
        m2 = 1_u32.unsafe_shl((key &* 0x8824ad5b_u32).unsafe_shr(27))
        m3 = 1_u32.unsafe_shl((key &* 0xa2b7289d_u32).unsafe_shr(27))
        m4 = 1_u32.unsafe_shl((key &* 0x705495c7_u32).unsafe_shr(27))
        m5 = 1_u32.unsafe_shl((key &* 0x2df1424b_u32).unsafe_shr(27))
        m6 = 1_u32.unsafe_shl((key &* 0x9efc4947_u32).unsafe_shr(27))
        m7 = 1_u32.unsafe_shl((key &* 0x5c6bfb31_u32).unsafe_shr(27))

        ((~base[0] & m0) |
          (~base[1] & m1) |
          (~base[2] & m2) |
          (~base[3] & m3) |
          (~base[4] & m4) |
          (~base[5] & m5) |
          (~base[6] & m6) |
          (~base[7] & m7)) == 0_u32
      end

      # Typed insert helpers
      @[AlwaysInline]
      def insert(value : Int64 | Int32 | Int16 | Int8 | UInt64 | UInt32 | UInt16 | UInt8 | Float64 | Float32 | String | Bytes | Bool) : Nil
        insert_hash(Hasher.hash_value(value))
      end

      # Typed membership test helpers
      @[AlwaysInline]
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
          if !has_nulls && selection.nil?
            len = col.length
            r = 0
            while r < len
              insert_hash(Hasher.xxh64_u64(ptr[r].to_u64!))
              r += 1
            end
            return len.to_i64
          end
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            insert_hash(Hasher.hash_i64(ptr[r]))
            inserted += 1_i64
          end
        when Columnar::Int32Array
          ptr = col.values_ptr
          if !has_nulls && selection.nil?
            len = col.length
            r = 0
            while r < len
              insert_hash(Hasher.xxh64_u32(ptr[r].to_u32!))
              r += 1
            end
            return len.to_i64
          end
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
            insert_hash(Hasher.hash_u32(ptr[r]))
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
            insert_hash(Hasher.xxh64_bytes(raw.to_unsafe, raw.size))
            inserted += 1_i64
          end
        when Columnar::BinaryViewArray
          each_physical_row(col.length, selection) do |r|
            next if has_nulls && col.null?(r)
            raw = col.raw_bytes(r)
            insert_hash(Hasher.xxh64_bytes(raw.to_unsafe, raw.size))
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
          if !has_nulls && selection.nil?
            len = col.length
            r = 0
            while r < len
              if might_contain_hash?(Hasher.xxh64_u64(ptr[r].to_u64!))
                out_ptr[count] = r.to_u32
                count += 1
              end
              r += 1
            end
          else
            each_physical_row(col.length, selection) do |r|
              next if has_nulls && col.null?(r)
              if might_contain_hash?(Hasher.hash_i64(ptr[r]))
                out_ptr[count] = r.to_u32
                count += 1
              end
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
            if might_contain_hash?(Hasher.hash_u32(ptr[r]))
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

require "queryflow-common"
require "arrow-parquet"

module Arrow
  module Parquet
    # QueryFlow `ScalarValue` hashing extensions on `Arrow::Parquet::Hasher`.
    module Hasher
      # Hashes a non-null `QueryFlow::ScalarValue` using Parquet XXH64 semantics,
      # returning `nil` for nulls or unsupported scalar types.
      def hash_scalar(sv : QueryFlow::ScalarValue) : UInt64?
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
    end

    # QueryFlow `ScalarValue` insertion and probe extensions on `Arrow::Parquet::SplitBlockBloomFilter`.
    struct SplitBlockBloomFilter
      # Inserts a `QueryFlow::ScalarValue` into the filter. Returns `true` if the
      # scalar was hashed and inserted, or `false` if null/unsupported.
      def insert_scalar(sv : QueryFlow::ScalarValue) : Bool
        if h = Hasher.hash_scalar(sv)
          insert_hash(h)
          true
        else
          false
        end
      end

      # Returns `true` if `sv` might be present in the filter, or `false` if it
      # is definitely absent (or null/unsupported).
      def might_contain_scalar?(sv : QueryFlow::ScalarValue) : Bool
        if h = Hasher.hash_scalar(sv)
          might_contain_hash?(h)
        else
          false
        end
      end
    end
  end
end

module QueryFlow
  module Bloom
    # Parquet XXH64 hasher delegated to `Arrow::Parquet::Hasher`.
    alias Hasher = Arrow::Parquet::Hasher
    # 64-byte cache-line-aligned 256-bit Split-Block Bloom Filter delegated to
    # `Arrow::Parquet::SplitBlockBloomFilter`.
    alias SplitBlockBloomFilter = Arrow::Parquet::SplitBlockBloomFilter
  end
end

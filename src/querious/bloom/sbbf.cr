require "querious-common"
require "arrow-parquet"

module Arrow
  module Parquet
    module Hasher
      def hash_scalar(sv : Querious::ScalarValue) : UInt64?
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

    struct SplitBlockBloomFilter
      def insert_scalar(sv : Querious::ScalarValue) : Bool
        if h = Hasher.hash_scalar(sv)
          insert_hash(h)
          true
        else
          false
        end
      end

      def might_contain_scalar?(sv : Querious::ScalarValue) : Bool
        if h = Hasher.hash_scalar(sv)
          might_contain_hash?(h)
        else
          false
        end
      end
    end
  end
end

module Querious
  module Bloom
    alias Hasher = Arrow::Parquet::Hasher
    alias SplitBlockBloomFilter = Arrow::Parquet::SplitBlockBloomFilter
  end
end

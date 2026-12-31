require "./spec_helper"

describe "QueryFlow::Bloom::IndexedTableProvider.open" do
  it "owns and releases batches automatically on block exit" do
    pool = Arrow::MemoryPool.new
    schema = Arrow::Schema.new([
      Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
    ])
    batch = Arrow::RecordBatch.new(schema, [
      Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
      Arrow::Utf8ViewArray.from_values(["us-east", "eu-west", "us-east"], pool: pool),
    ] of Arrow::ColumnArray)

    count = QueryFlow::Bloom::IndexedTableProvider.open(schema, [batch]) do |indexed|
      indexed.add_bloom_index("id")
      indexed.batches.sum(&.row_count)
    end

    count.should eq(3)
    pool.used_bytes.should eq(0)
  end
end

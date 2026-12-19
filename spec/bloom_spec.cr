require "./spec_helper"

private def make_checked_pool : Querious::Columnar::MemoryPool
  Querious::Columnar::MemoryPool.new(max_cache_bytes: 0_i64)
end

private def collect_i64_column(batches : Array(Querious::Columnar::RecordBatch), col_idx : Int32) : Array(Int64)
  out = [] of Int64
  batches.each do |b|
    col = b[col_idx].as(Querious::Columnar::Int64Array)
    if sel = b.selection
      sel.length.times { |i| out << col.raw_value(sel[i].to_i32) }
    else
      b.physical_row_count.times { |r| out << col.raw_value(r) }
    end
  end
  out
end

private def collect_str_column(batches : Array(Querious::Columnar::RecordBatch), col_idx : Int32) : Array(String)
  out = [] of String
  batches.each do |b|
    col = b[col_idx].as(Querious::Columnar::Utf8ViewArray)
    if sel = b.selection
      sel.length.times { |i| out << String.new(col.raw_bytes(sel[i].to_i32)) }
    else
      b.physical_row_count.times { |r| out << String.new(col.raw_bytes(r)) }
    end
  end
  out
end

describe Querious::Bloom do
  describe Querious::Bloom::SplitBlockBloomFilter do
    it "achieves <= 2x target FPP on 50,000 keys with zero false negatives" do
      ndv = 50_000_i64
      target_fpp = 0.01
      bf = Querious::Bloom::SplitBlockBloomFilter.for_expected_ndv(ndv, target_fpp)

      # Verify 64-byte cache-line alignment
      (bf.blocks_ptr.address & 63_u64).should eq(0_u64)

      # Insert 50k distinct Int64 keys
      ndv.times { |i| bf.insert(i) }

      # Zero false negatives
      false_negatives = 0
      ndv.times do |i|
        false_negatives += 1 unless bf.might_contain?(i)
      end
      false_negatives.should eq(0)

      # Measure FPP on 50k disjoint probe keys
      probes = 50_000_i64
      false_positives = 0
      probes.times do |i|
        false_positives += 1 if bf.might_contain?(ndv + i + 1_000_000_i64)
      end
      actual_fpp = false_positives.to_f64 / probes.to_f64
      actual_fpp.should be <= (target_fpp * 2.0)
    end

    it "supports all typed values with Parquet XXH64 semantics and zero false negatives" do
      bf = Querious::Bloom::SplitBlockBloomFilter.for_expected_ndv(1_000_i64, 0.01)

      bf.insert(42_i64)
      bf.insert(-999_i32)
      bf.insert(123456789_u64)
      bf.insert(98765_u32)
      bf.insert(3.14159_f64)
      bf.insert(2.5_f32)
      bf.insert(-0.0_f64)
      bf.insert("short")
      bf.insert("a-longer-out-of-line-string-key-value-12345")
      bf.insert("a-much-longer-string-exceeding-64-bytes-for-xxh64-multi-stripe-hashing-path-0123456789")
      bf.insert(Bytes[0xde, 0xad, 0xbe, 0xef])

      bf.might_contain?(42_i64).should be_true
      bf.might_contain?(-999_i32).should be_true
      bf.might_contain?(123456789_u64).should be_true
      bf.might_contain?(98765_u32).should be_true
      bf.might_contain?(3.14159_f64).should be_true
      bf.might_contain?(2.5_f32).should be_true
      bf.might_contain?(-0.0_f64).should be_true
      bf.might_contain?("short").should be_true
      bf.might_contain?("a-longer-out-of-line-string-key-value-12345").should be_true
      bf.might_contain?("a-much-longer-string-exceeding-64-bytes-for-xxh64-multi-stripe-hashing-path-0123456789").should be_true
      bf.might_contain?(Bytes[0xde, 0xad, 0xbe, 0xef]).should be_true
    end

    it "matches official Apache Parquet XXH64 (seed=0) and Spark/parquet-mr SBBF fixture bit-for-bit" do
      # Official XXH64("", seed=0) test vector
      Querious::Bloom::Hasher.hash_string("").should eq(17241709254077376921_u64)

      # Verify inline fast paths match raw little-endian byte hashing identically
      [0_u64, 1_u64, 42_u64, 0x0102030405060708_u64, UInt64::MAX].each do |v|
        buf = Bytes.new(8)
        IO::ByteFormat::LittleEndian.encode(v, buf)
        Querious::Bloom::Hasher.xxh64_u64(v).should eq(Querious::Bloom::Hasher.xxh64_bytes(buf.to_unsafe, 8))
      end

      [0_u32, 1_u32, 42_u32, 0x01020304_u32, UInt32::MAX].each do |v|
        buf = Bytes.new(4)
        IO::ByteFormat::LittleEndian.encode(v, buf)
        Querious::Bloom::Hasher.xxh64_u32(v).should eq(Querious::Bloom::Hasher.xxh64_bytes(buf.to_unsafe, 4))
      end

      # Official Parquet SBBF fixture produced by parquet-mr / Spark for "a0".."a9"
      fixture = Bytes[
        200, 1, 80, 20, 64, 68, 8, 109, 6, 37, 4, 67, 144, 80, 96, 32,
        8, 132, 43, 33, 0, 5, 99, 65, 2, 0, 224, 44, 64, 78, 96, 4,
      ]
      loaded = Querious::Bloom::SplitBlockBloomFilter.from_bytes(fixture)
      10.times { |i| loaded.might_contain?("a#{i}").should be_true }

      rebuilt = Querious::Bloom::SplitBlockBloomFilter.new(32)
      10.times { |i| rebuilt.insert("a#{i}") }
      rebuilt.to_bytes.should eq(fixture)
    end

    it "supports bitwise OR merge! and Parquet-compatible binary serialization" do
      bf1 = Querious::Bloom::SplitBlockBloomFilter.for_expected_ndv(2_000_i64, 0.01)
      bf2 = Querious::Bloom::SplitBlockBloomFilter.for_expected_ndv(2_000_i64, 0.01)

      1_000.times { |i| bf1.insert("left-#{i}") }
      1_000.times { |i| bf2.insert("right-#{i}") }

      bf1.merge!(bf2)

      # Serialize and deserialize
      raw = bf1.to_bytes
      raw.size.should eq(bf1.num_bytes)
      (raw.size % 32).should eq(0)

      restored = Querious::Bloom::SplitBlockBloomFilter.from_bytes(raw)
      restored.num_blocks.should eq(bf1.num_blocks)
      restored.set_bit_count.should eq(bf1.set_bit_count)

      1_000.times do |i|
        restored.might_contain?("left-#{i}").should be_true
        restored.might_contain?("right-#{i}").should be_true
      end
    end

    it "filters Utf8ViewArray and Int64Array columns cleanly with zero MemoryPool leaks" do
      pool = make_checked_pool
      bf = Querious::Bloom::SplitBlockBloomFilter.for_expected_ndv(100_i64, 0.01)
      ["alpha", "beta", "long-out-of-line-string-match-key"].each { |s| bf.insert(s) }

      vals = [
        "alpha",
        "miss-1",
        "long-out-of-line-string-match-key",
        nil,
        "beta",
        "miss-long-out-of-line-string-nope",
      ]
      col = Querious::Columnar::Utf8ViewArray.from_nullable(vals, pool: pool)
      sel = bf.filter_column(col, nil, pool: pool)

      begin
        ids = sel.to_a
        ids.includes?(0_u32).should be_true
        ids.includes?(2_u32).should be_true
        ids.includes?(4_u32).should be_true
        ids.includes?(3_u32).should be_false # null excluded

        # Also test with an incoming SelectionVector
        sub_in = Querious::Columnar::SelectionVector.from_indices([0_u32, 1_u32, 3_u32, 4_u32], pool: pool)
        sub_out = bf.filter_column(col, sub_in, pool: pool)
        begin
          sub_ids = sub_out.to_a
          sub_ids.includes?(0_u32).should be_true
          sub_ids.includes?(4_u32).should be_true
          sub_ids.includes?(2_u32).should be_false
          sub_ids.includes?(3_u32).should be_false
        ensure
          sub_out.release
          sub_in.release
        end
      ensure
        sel.release
        col.release
      end

      pool.used_bytes.should eq(0_i64)
      pool.live_allocations.should eq(0_i64)
    end

    it "matches single-element insert bit-for-bit across all batch slice and column helpers" do
      pool = make_checked_pool

      # Test non-multiples of 4 (0, 1, 2, 3, 4, 5, 7, 17, 1001) across typed slice helpers
      [0, 1, 2, 3, 4, 5, 7, 17, 1001].each do |n|
        # Int64 slice
        i64_vals = Array(Int64).new(n) { |i| (i.to_i64 * 987654321_i64) - 500_i64 }
        ref_i64 = Querious::Bloom::SplitBlockBloomFilter.new(1024)
        bat_i64 = Querious::Bloom::SplitBlockBloomFilter.new(1024)
        i64_vals.each { |v| ref_i64.insert_i64(v) }
        bat_i64.insert_int64_slice(i64_vals)
        bat_i64.to_bytes.should eq(ref_i64.to_bytes)
        i64_vals.each { |v| bat_i64.might_contain_i64?(v).should be_true }

        # UInt64 slice
        u64_vals = Array(UInt64).new(n) { |i| (i.to_u64 &* 0x9E3779B185EBCA87_u64) ^ 0x55AA_u64 }
        ref_u64 = Querious::Bloom::SplitBlockBloomFilter.new(1024)
        bat_u64 = Querious::Bloom::SplitBlockBloomFilter.new(1024)
        u64_vals.each { |v| ref_u64.insert_u64(v) }
        bat_u64.insert_uint64_slice(u64_vals)
        bat_u64.to_bytes.should eq(ref_u64.to_bytes)
        u64_vals.each { |v| bat_u64.might_contain_u64?(v).should be_true }

        # Int32 slice
        i32_vals = Array(Int32).new(n) { |i| (i * 12345) - 7000 }
        ref_i32 = Querious::Bloom::SplitBlockBloomFilter.new(1024)
        bat_i32 = Querious::Bloom::SplitBlockBloomFilter.new(1024)
        i32_vals.each { |v| ref_i32.insert_i32(v) }
        bat_i32.insert_int32_slice(i32_vals)
        bat_i32.to_bytes.should eq(ref_i32.to_bytes)
        i32_vals.each { |v| bat_i32.might_contain_i32?(v).should be_true }

        # UInt32 slice
        u32_vals = Array(UInt32).new(n) { |i| (i.to_u32 &* 2654435761_u32) }
        ref_u32 = Querious::Bloom::SplitBlockBloomFilter.new(1024)
        bat_u32 = Querious::Bloom::SplitBlockBloomFilter.new(1024)
        u32_vals.each { |v| ref_u32.insert_u32(v) }
        bat_u32.insert_uint32_slice(u32_vals)
        bat_u32.to_bytes.should eq(ref_u32.to_bytes)
        u32_vals.each { |v| bat_u32.might_contain_u32?(v).should be_true }

        # Pre-computed hashes slice
        hashes = Array(UInt64).new(n) { |i| Querious::Bloom::Hasher.hash_i64(i.to_i64) }
        ref_h = Querious::Bloom::SplitBlockBloomFilter.new(1024)
        bat_h = Querious::Bloom::SplitBlockBloomFilter.new(1024)
        hashes.each { |h| ref_h.insert_hash(h) }
        bat_h.insert_hashes(hashes)
        bat_h.to_bytes.should eq(ref_h.to_bytes)
        hashes.each { |h| bat_h.check_hash(h).should be_true }
      end

      # Non-power-of-2 block count (96 bytes = 3 blocks) parity with Lemire formula
      np2_ref = Querious::Bloom::SplitBlockBloomFilter.new(96)
      np2_bat = Querious::Bloom::SplitBlockBloomFilter.new(96)
      vals_np2 = Array(Int64).new(33) { |i| i.to_i64 * 17_i64 }
      vals_np2.each { |v| np2_ref.insert(v) }
      np2_bat.insert_int64_slice(vals_np2)
      np2_bat.to_bytes.should eq(np2_ref.to_bytes)

      # Column insert + probe parity across all dense & nullable typed columns
      n_rows = 37
      c_i64 = Querious::Columnar::Int64Array.from_values(Array(Int64).new(n_rows) { |i| i.to_i64 * 11_i64 }, pool: pool)
      c_u64 = Querious::Columnar::UInt64Array.from_values(Array(UInt64).new(n_rows) { |i| i.to_u64 * 13_u64 }, pool: pool)
      c_i32 = Querious::Columnar::Int32Array.from_values(Array(Int32).new(n_rows) { |i| i.to_i32 - 10 }, pool: pool)
      c_u32 = Querious::Columnar::UInt32Array.from_values(Array(UInt32).new(n_rows) { |i| i.to_u32 + 100_u32 }, pool: pool)
      c_f64 = Querious::Columnar::Float64Array.from_values(Array(Float64).new(n_rows) { |i| i.to_f64 * 0.25 }, pool: pool)
      c_f32 = Querious::Columnar::Float32Array.from_values(Array(Float32).new(n_rows) { |i| i.to_f32 * 0.5_f32 }, pool: pool)
      c_str = Querious::Columnar::Utf8ViewArray.from_values(Array(String).new(n_rows) { |i| i.even? ? "k-#{i}" : "long-out-of-line-string-key-#{i}" }, pool: pool)
      c_null = Querious::Columnar::Int64Array.from_nullable(Array(Int64?).new(n_rows) { |i| (i % 3 == 0) ? nil : i.to_i64 }, pool: pool)

      begin
        [c_i64, c_u64, c_i32, c_u32, c_f64, c_f32, c_str, c_null].each do |col|
          bf_col = Querious::Bloom::SplitBlockBloomFilter.new(2048)
          bf_ref = Querious::Bloom::SplitBlockBloomFilter.new(2048)
          inserted = bf_col.insert_column(col)
          expected_non_null = 0_i64
          col.length.times do |r|
            if h = Querious::Bloom::Hasher.hash_column_row(col, r)
              bf_ref.insert_hash(h)
              expected_non_null += 1_i64
            end
          end
          inserted.should eq(expected_non_null)
          bf_col.to_bytes.should eq(bf_ref.to_bytes)

          sel = bf_col.probe_column(col, nil, pool: pool)
          begin
            sel.length.should eq(expected_non_null.to_i32)
          ensure
            sel.release
          end
        end
      ensure
        c_i64.release
        c_u64.release
        c_i32.release
        c_u32.release
        c_f64.release
        c_f32.release
        c_str.release
        c_null.release
      end

      pool.used_bytes.should eq(0_i64)
      pool.live_allocations.should eq(0_i64)
    end
  end

  describe Querious::Bloom::MinMaxFilter do
    it "tracks numeric and string bounds, overlap, and merge" do
      mm1 = Querious::Bloom::MinMaxFilter.new
      [10_i64, 50_i64, 25_i64].each { |v| mm1.update(v) }
      mm1.min_i64.should eq(10_i64)
      mm1.max_i64.should eq(50_i64)
      mm1.might_contain?(25_i64).should be_true
      mm1.might_contain?(9_i64).should be_false
      mm1.might_contain?(51_i64).should be_false
      mm1.overlaps_i64?(60_i64, 100_i64).should be_false
      mm1.overlaps_i64?(40_i64, 100_i64).should be_true

      mm2 = Querious::Bloom::MinMaxFilter.new
      [5_i64, 75_i64].each { |v| mm2.update(v) }
      mm1.merge!(mm2)
      mm1.min_i64.should eq(5_i64)
      mm1.max_i64.should eq(75_i64)

      mms = Querious::Bloom::MinMaxFilter.new
      ["banana", "cherry", "apple"].each { |s| mms.update(s) }
      mms.might_contain?("avocado").should be_true
      mms.might_contain?("aardvark").should be_false
      mms.might_contain?("date").should be_false
    end
  end

  describe Querious::Bloom::BloomPushdownRule do
    it "accelerates SQL INNER JOIN with high probe-row pruning and zero MemoryPool leaks" do
      pool = make_checked_pool
      env = Querious::RuntimeEnv.new(memory_pool: pool)
      session = Querious::Session.new(runtime_env: env)
      rule = Querious::Bloom::BloomPushdownRule.new(fpp: 0.01, max_build_rows: 100_000_i64)
      session.physical_optimizer.add_rule(rule)

      # Fact table: 20 batches x 1,000 rows = 20,000 rows (keys 0..19_999)
      fact_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("val", Querious::Columnar::DataType.int64, nullable: false),
      ])
      fact_batches = Array(Querious::Columnar::RecordBatch).new(20) do |b|
        base = b.to_i64 * 1_000_i64
        ids = Querious::Columnar::Int64Array.from_values(Array(Int64).new(1_000) { |i| base + i }, pool: pool)
        vals = Querious::Columnar::Int64Array.from_values(Array(Int64).new(1_000) { |i| (base + i) * 10_i64 }, pool: pool)
        Querious::Columnar::RecordBatch.new(fact_schema, [ids.as(Querious::Columnar::ColumnArray), vals.as(Querious::Columnar::ColumnArray)])
      end
      fact_tbl = session.register_batches("facts", fact_schema, fact_batches)

      # Dim table: only 50 selective keys in [500, 549]
      dim_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("dim_id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("tag", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])
      dim_ids = Querious::Columnar::Int64Array.from_values((500_i64...550_i64).to_a, pool: pool)
      dim_tags = Querious::Columnar::Utf8ViewArray.from_values((500...550).map { |i| "tag-#{i}" }, pool: pool)
      dim_batch = Querious::Columnar::RecordBatch.new(dim_schema, [dim_ids.as(Querious::Columnar::ColumnArray), dim_tags.as(Querious::Columnar::ColumnArray)])
      dim_tbl = session.register_batches("dims", dim_schema, [dim_batch])

      begin
        sql = "SELECT f.id, f.val, d.tag FROM facts f INNER JOIN dims d ON f.id = d.dim_id ORDER BY f.id"
        plan = session.create_physical_plan(session.sql(sql))
        plan.explain.should contain("BloomFilterBuildExec")
        plan.explain.should contain("BloomFilterProbeExec")

        rule.clear_states
        batches = session.collect(session.sql(sql))
        begin
          ids = collect_i64_column(batches, 0)
          vals = collect_i64_column(batches, 1)
          tags = collect_str_column(batches, 2)

          ids.should eq((500_i64...550_i64).to_a)
          vals.should eq((500_i64...550_i64).map { |i| i * 10_i64 })
          tags.first.should eq("tag-500")
          tags.last.should eq("tag-549")

          rule.states.size.should eq(1)
          st = rule.states.first
          st.bypassed?.should be_false
          st.rows_in.should eq(20_000_i64)
          # With MinMax [500, 549] + SBBF, 19 of 20 batches are pruned completely!
          st.batches_pruned.should eq(19_i64)
          st.rows_out.should be <= 100_i64
          st.rows_pruned.should be >= 19_900_i64
        ensure
          batches.each(&.release)
        end
      ensure
        fact_tbl.release
        dim_tbl.release
      end

      pool.used_bytes.should eq(0_i64)
      pool.live_allocations.should eq(0_i64)
    end

    it "accelerates SQL LEFT SEMI join (IN subquery / EXISTS) with exact results" do
      pool = make_checked_pool
      env = Querious::RuntimeEnv.new(memory_pool: pool)
      session = Querious::Session.new(runtime_env: env)
      rule = Querious::Bloom::BloomPushdownRule.new(fpp: 0.01)
      session.physical_optimizer.add_rule(rule)

      left_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("k", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false),
      ])
      left_batches = Array(Querious::Columnar::RecordBatch).new(10) do |b|
        ks = Querious::Columnar::Utf8ViewArray.from_values(Array(String).new(500) { |i| "user-key-#{b * 500 + i}" }, pool: pool)
        vs = Querious::Columnar::Int64Array.from_values(Array(Int64).new(500) { |i| (b * 500 + i).to_i64 }, pool: pool)
        Querious::Columnar::RecordBatch.new(left_schema, [ks.as(Querious::Columnar::ColumnArray), vs.as(Querious::Columnar::ColumnArray)])
      end
      left_tbl = session.register_batches("users", left_schema, left_batches)

      right_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("vip_k", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])
      vip_keys = ["user-key-10", "user-key-1234", "user-key-4999"]
      rk = Querious::Columnar::Utf8ViewArray.from_values(vip_keys, pool: pool)
      right_tbl = session.register_batches("vips", right_schema, [Querious::Columnar::RecordBatch.new(right_schema, [rk.as(Querious::Columnar::ColumnArray)])])

      begin
        # Build explicit LeftSemi logical plan (same as SQL IN subquery)
        lp = session.table("users")
          .join(session.table("vips"), on: [{"k", "vip_k"}], type: Querious::JoinType::LeftSemi)
          .sort([Querious::SortExpr.new(Querious.col("v"), asc: true)])

        rule.clear_states
        batches = session.collect(lp)
        begin
          got_v = collect_i64_column(batches, 1)
          got_v.should eq([10_i64, 1234_i64, 4999_i64])

          rule.states.size.should eq(1)
          st = rule.states.first
          st.bypassed?.should be_false
          st.rows_in.should eq(5_000_i64)
          st.rows_out.should be < 200_i64
        ensure
          batches.each(&.release)
        end
      ensure
        left_tbl.release
        right_tbl.release
      end

      pool.used_bytes.should eq(0_i64)
      pool.live_allocations.should eq(0_i64)
    end

    it "bypasses filter cleanly when build side exceeds max_build_rows threshold" do
      pool = make_checked_pool
      env = Querious::RuntimeEnv.new(memory_pool: pool)
      session = Querious::Session.new(runtime_env: env)
      rule = Querious::Bloom::BloomPushdownRule.new(fpp: 0.01, max_build_rows: 100_i64)
      session.physical_optimizer.add_rule(rule)

      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      ])
      left_col = Querious::Columnar::Int64Array.from_values((0_i64...500_i64).to_a, pool: pool)
      right_col = Querious::Columnar::Int64Array.from_values((250_i64...450_i64).to_a, pool: pool) # 200 rows > 100 limit
      t1 = session.register_batches("a", schema, [Querious::Columnar::RecordBatch.new(schema, [left_col.as(Querious::Columnar::ColumnArray)])])
      t2 = session.register_batches("b", schema, [Querious::Columnar::RecordBatch.new(schema, [right_col.as(Querious::Columnar::ColumnArray)])])

      begin
        batches = session.collect(session.sql("SELECT a.id FROM a INNER JOIN b ON a.id = b.id ORDER BY a.id"))
        begin
          got = collect_i64_column(batches, 0)
          got.should eq((250_i64...450_i64).to_a)
          rule.states.last.bypassed?.should be_true
        ensure
          batches.each(&.release)
        end
      ensure
        t1.release
        t2.release
      end

      pool.used_bytes.should eq(0_i64)
      pool.live_allocations.should eq(0_i64)
    end

    it "prunes 100% of probe batches when build side is empty and works with multi-partition parallel execution" do
      pool = make_checked_pool
      env = Querious::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: 4)
      session = Querious::Session.new(runtime_env: env)
      rule = Querious::Bloom::BloomPushdownRule.new(fpp: 0.01)
      session.physical_optimizer.add_rule(rule)

      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      ])
      probe_batches = Array(Querious::Columnar::RecordBatch).new(8) do |b|
        col = Querious::Columnar::Int64Array.from_values(Array(Int64).new(200) { |i| (b * 200 + i).to_i64 }, pool: pool)
        Querious::Columnar::RecordBatch.new(schema, [col.as(Querious::Columnar::ColumnArray)])
      end
      build_col = Querious::Columnar::Int64Array.from_values([] of Int64, pool: pool)

      t_probe = session.register_batches("probe_t", schema, probe_batches)
      t_build = session.register_batches("build_t", schema, [Querious::Columnar::RecordBatch.new(schema, [build_col.as(Querious::Columnar::ColumnArray)])])

      begin
        batches = session.collect(session.sql("SELECT probe_t.id FROM probe_t INNER JOIN build_t ON probe_t.id = build_t.id"))
        begin
          batches.sum(&.row_count).should eq(0)
          st = rule.states.last
          st.empty_build?.should be_true
          st.batches_pruned.should eq(8_i64)
          st.rows_out.should eq(0_i64)
        ensure
          batches.each(&.release)
        end
      ensure
        t_probe.release
        t_build.release
      end

      pool.used_bytes.should eq(0_i64)
      pool.live_allocations.should eq(0_i64)
    end
  end

  describe Querious::Bloom::IndexedTableProvider do
    it "prunes batches with BloomIndex, ZoneMapIndex, and exact rows with BitmapIndex" do
      pool = make_checked_pool
      env = Querious::RuntimeEnv.new(memory_pool: pool)
      session = Querious::Session.new(runtime_env: env)

      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: true),
        Querious::Columnar::Field.new("status", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("trace_id", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])

      # Build 10 batches of 500 rows each = 5,000 rows:
      # - id: monotonic 0..4999 (batch b has [b*500, b*500+499])
      # - ts: nil in batch 9 only, otherwise id * 100
      # - status: "ok" for 98%, "error" only in batches 2 and 7 (every 50th row)
      # - trace_id: unique "trace-<id>"
      batches = Array(Querious::Columnar::RecordBatch).new(10) do |b|
        base = b.to_i64 * 500_i64
        ids = Querious::Columnar::Int64Array.from_values(Array(Int64).new(500) { |i| base + i }, pool: pool)
        ts_vals = Array(Int64?).new(500) { |i| b == 9 ? nil : (base + i) * 100_i64 }
        tss = Querious::Columnar::Int64Array.from_nullable(ts_vals, pool: pool)
        statuses = Querious::Columnar::Utf8ViewArray.from_values(
          Array(String).new(500) { |i| ((b == 2 || b == 7) && (i % 50 == 0)) ? "error" : "ok" },
          pool: pool,
        )
        traces = Querious::Columnar::Utf8ViewArray.from_values(
          Array(String).new(500) { |i| "trace-#{base + i}" },
          pool: pool,
        )
        Querious::Columnar::RecordBatch.new(
          schema,
          [
            ids.as(Querious::Columnar::ColumnArray),
            tss.as(Querious::Columnar::ColumnArray),
            statuses.as(Querious::Columnar::ColumnArray),
            traces.as(Querious::Columnar::ColumnArray),
          ],
        )
      end

      provider = Querious::Bloom::IndexedTableProvider.new(schema, batches, owns_batches: true)
      provider.add_zone_map_index("id")
      provider.add_zone_map_index("ts")
      provider.add_bloom_index("trace_id", fpp: 0.005)
      provider.add_bitmap_index("status")
      session.register_table("events", provider)

      begin
        # 1. BloomIndex point lookup on high-cardinality string column
        provider.reset_counters
        res1 = session.collect(session.sql("SELECT id FROM events WHERE trace_id = 'trace-3456'"))
        begin
          collect_i64_column(res1, 0).should eq([3456_i64])
          provider.batches_pruned.should be >= 8_i64
          provider.batches_scanned.should be <= 2_i64
        ensure
          res1.each(&.release)
        end

        # 2. ZoneMapIndex BETWEEN range pruning
        provider.reset_counters
        res2 = session.collect(session.sql("SELECT COUNT(*) FROM events WHERE id BETWEEN 1000 AND 1499"))
        begin
          collect_i64_column(res2, 0).should eq([500_i64])
          provider.batches_pruned.should eq(9_i64)
          provider.batches_scanned.should eq(1_i64)
        ensure
          res2.each(&.release)
        end

        # 3. ZoneMapIndex IS NULL pruning (only batch 9 has nulls)
        provider.reset_counters
        res3 = session.collect(session.sql("SELECT COUNT(*) FROM events WHERE ts IS NULL"))
        begin
          collect_i64_column(res3, 0).should eq([500_i64])
          provider.batches_pruned.should eq(9_i64)
          provider.batches_scanned.should eq(1_i64)
        ensure
          res3.each(&.release)
        end

        # 4. BitmapIndex exact batch + row pruning on low-cardinality status = 'error'
        provider.reset_counters
        res4 = session.collect(session.sql("SELECT id FROM events WHERE status = 'error' ORDER BY id"))
        begin
          got = collect_i64_column(res4, 0)
          got.size.should eq(20)
          got.first.should eq(1000_i64)
          got.last.should eq(3950_i64)
          provider.batches_pruned.should eq(8_i64)
          provider.batches_scanned.should eq(2_i64)
          provider.rows_pruned_by_row_index.should eq(980_i64) # 1000 rows in 2 batches - 20 matching = 980 pruned!
        ensure
          res4.each(&.release)
        end

        # 5. Combined multi-index intersection: ZoneMap + Bitmap + Bloom
        provider.reset_counters
        res5 = session.collect(session.sql("SELECT id FROM events WHERE status = 'error' AND id >= 3500"))
        begin
          got = collect_i64_column(res5, 0)
          got.size.should eq(10)
          got.first.should eq(3500_i64)
          provider.batches_pruned.should eq(9_i64)
          provider.batches_scanned.should eq(1_i64)
        ensure
          res5.each(&.release)
        end
      ensure
        provider.release
      end

      pool.used_bytes.should eq(0_i64)
      pool.live_allocations.should eq(0_i64)
    end

    it "handles dense ChunkedBitmap promotion (> 4096 rows per value)" do
      bm = Querious::Bloom::ChunkedBitmap.new
      5_000_u32.times { |i| bm.add(i * 2_u32) }
      bm.cardinality.should eq(5_000)
      ids = bm.to_row_ids
      ids.size.should eq(5_000)
      ids.first.should eq(0_u32)
      ids.last.should eq(9_998_u32)
    end

    it "supports IN (...) lists, IS NOT NULL, Boolean false BitmapIndex, and IndexedTableProvider.from_table" do
      pool = make_checked_pool
      env = Querious::RuntimeEnv.new(memory_pool: pool)
      session = Querious::Session.new(runtime_env: env)

      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("flag", Querious::Columnar::DataType.boolean, nullable: false),
        Querious::Columnar::Field.new("note", Querious::Columnar::DataType.utf8_view, nullable: true),
      ])

      batches = Array(Querious::Columnar::RecordBatch).new(6) do |b|
        ks = Querious::Columnar::Int64Array.from_values(Array(Int64).new(100) { |i| (b * 100 + i).to_i64 }, pool: pool)
        flags = Querious::Columnar::BooleanArray.from_values(Array(Bool).new(100) { |i| b != 4 || i >= 10 }, pool: pool)
        notes = Querious::Columnar::Utf8ViewArray.from_nullable(
          Array(String?).new(100) { |i| b == 1 ? "present-#{i}" : nil },
          pool: pool,
        )
        Querious::Columnar::RecordBatch.new(
          schema,
          [
            ks.as(Querious::Columnar::ColumnArray),
            flags.as(Querious::Columnar::ColumnArray),
            notes.as(Querious::Columnar::ColumnArray),
          ],
        )
      end

      mem_tbl = Querious::MemoryTable.new(schema, batches)
      indexed = Querious::Bloom::IndexedTableProvider.from_table(mem_tbl)
      indexed.add_bloom_index("k", fpp: 0.005)
      indexed.add_bitmap_index("flag")
      indexed.add_zone_map_index("note")
      session.register_table("flags_tbl", indexed)

      begin
        # BloomIndex IN (...)
        indexed.reset_counters
        r1 = session.collect(session.sql("SELECT k FROM flags_tbl WHERE k IN (5, 305) ORDER BY k"))
        begin
          collect_i64_column(r1, 0).should eq([5_i64, 305_i64])
          indexed.batches_pruned.should be >= 3_i64
        ensure
          r1.each(&.release)
        end

        # BitmapIndex on Boolean false (only 10 rows in batch 4)
        indexed.reset_counters
        r2 = session.collect(session.sql("SELECT COUNT(*) FROM flags_tbl WHERE flag = false"))
        begin
          collect_i64_column(r2, 0).should eq([10_i64])
          indexed.batches_pruned.should eq(5_i64)
          indexed.rows_pruned_by_row_index.should eq(90_i64)
        ensure
          r2.each(&.release)
        end

        # ZoneMapIndex IS NOT NULL (only batch 1 has non-null notes)
        indexed.reset_counters
        r3 = session.collect(session.sql("SELECT COUNT(*) FROM flags_tbl WHERE note IS NOT NULL"))
        begin
          collect_i64_column(r3, 0).should eq([100_i64])
          indexed.batches_pruned.should eq(5_i64)
        ensure
          r3.each(&.release)
        end
      ensure
        mem_tbl.release
      end

      pool.used_bytes.should eq(0_i64)
      pool.live_allocations.should eq(0_i64)
    end
  end

  describe "composite keys and probe filter pushdown" do
    it "pushes BloomFilterProbeExec below FilterExec and handles composite multi-key INNER JOIN" do
      pool = make_checked_pool
      env = Querious::RuntimeEnv.new(memory_pool: pool)
      session = Querious::Session.new(runtime_env: env)
      rule = Querious::Bloom::BloomPushdownRule.new(fpp: 0.01)
      session.physical_optimizer.add_rule(rule)

      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("k1", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("k2", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false),
      ])

      left_batches = Array(Querious::Columnar::RecordBatch).new(5) do |b|
        k1s = Querious::Columnar::Int64Array.from_values(Array(Int64).new(400) { |i| (b * 400 + i).to_i64 }, pool: pool)
        k2s = Querious::Columnar::Utf8ViewArray.from_values(Array(String).new(400) { |i| "grp-#{(b * 400 + i) % 10}" }, pool: pool)
        vs = Querious::Columnar::Int64Array.from_values(Array(Int64).new(400) { |i| (i * 2).to_i64 }, pool: pool)
        Querious::Columnar::RecordBatch.new(schema, [k1s.as(Querious::Columnar::ColumnArray), k2s.as(Querious::Columnar::ColumnArray), vs.as(Querious::Columnar::ColumnArray)])
      end

      rk1 = Querious::Columnar::Int64Array.from_values([10_i64, 512_i64, 1995_i64], pool: pool)
      rk2 = Querious::Columnar::Utf8ViewArray.from_values(["grp-0", "grp-2", "grp-5"], pool: pool)
      rv = Querious::Columnar::Int64Array.from_values([100_i64, 200_i64, 300_i64], pool: pool)
      right_batch = Querious::Columnar::RecordBatch.new(schema, [rk1.as(Querious::Columnar::ColumnArray), rk2.as(Querious::Columnar::ColumnArray), rv.as(Querious::Columnar::ColumnArray)])

      tl = session.register_batches("big_c", schema, left_batches)
      tr = session.register_batches("small_c", schema, [right_batch])

      begin
        sql = "SELECT l.k1, r.v FROM big_c l INNER JOIN small_c r ON l.k1 = r.k1 AND l.k2 = r.k2 WHERE l.v >= 0 ORDER BY l.k1"
        plan_str = session.create_physical_plan(session.sql(sql)).explain
        # Verify BloomFilterProbeExec was pushed below FilterExec
        filter_pos = plan_str.index("FilterExec")
        probe_pos = plan_str.index("BloomFilterProbeExec")
        filter_pos.should_not be_nil
        probe_pos.should_not be_nil
        probe_pos.not_nil!.should be > filter_pos.not_nil!

        rule.clear_states
        res = session.collect(session.sql(sql))
        begin
          collect_i64_column(res, 0).should eq([10_i64, 512_i64, 1995_i64])
          collect_i64_column(res, 1).should eq([100_i64, 200_i64, 300_i64])
          rule.states.first.rows_pruned.should be >= 1900_i64
        ensure
          res.each(&.release)
        end
      ensure
        tl.release
        tr.release
      end

      pool.used_bytes.should eq(0_i64)
      pool.live_allocations.should eq(0_i64)
    end

    it "handles Int32 join pushdown (4-byte XXH64) and >4096-match dense Int64 spill with zero leaks" do
      pool = make_checked_pool
      env = Querious::RuntimeEnv.new(memory_pool: pool)
      session = Querious::Session.new(runtime_env: env)
      rule = Querious::Bloom::BloomPushdownRule.new(fpp: 0.01)
      session.physical_optimizer.add_rule(rule)

      # 1. Int32 join pushdown
      s32 = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int32, nullable: false),
      ])
      l32 = Querious::Columnar::Int32Array.from_values(Array(Int32).new(1000) { |i| i.to_i32 }, pool: pool)
      r32 = Querious::Columnar::Int32Array.from_values([10_i32, 500_i32, 999_i32], pool: pool)
      tl32 = session.register_batches("l32", s32, [Querious::Columnar::RecordBatch.new(s32, [l32.as(Querious::Columnar::ColumnArray)])])
      tr32 = session.register_batches("r32", s32, [Querious::Columnar::RecordBatch.new(s32, [r32.as(Querious::Columnar::ColumnArray)])])

      # 2. Dense Int64 join matching > 4096 rows in a single batch (exercises Phase 2 spill buffer)
      s64 = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: false),
      ])
      l64 = Querious::Columnar::Int64Array.from_values(Array(Int64).new(10_000) { |i| (i % 100).to_i64 }, pool: pool)
      r64 = Querious::Columnar::Int64Array.from_values(Array(Int64).new(60) { |i| i.to_i64 }, pool: pool)
      tl64 = session.register_batches("l64", s64, [Querious::Columnar::RecordBatch.new(s64, [l64.as(Querious::Columnar::ColumnArray)])])
      tr64 = session.register_batches("r64", s64, [Querious::Columnar::RecordBatch.new(s64, [r64.as(Querious::Columnar::ColumnArray)])])

      begin
        res32 = session.collect(session.sql("SELECT COUNT(*) FROM l32 INNER JOIN r32 ON l32.k = r32.k"))
        begin
          collect_i64_column(res32, 0).should eq([3_i64])
        ensure
          res32.each(&.release)
        end

        res64 = session.collect(session.sql("SELECT COUNT(*) FROM l64 INNER JOIN r64 ON l64.k = r64.k"))
        begin
          collect_i64_column(res64, 0).should eq([6_000_i64])
        ensure
          res64.each(&.release)
        end
      ensure
        tl32.release
        tr32.release
        tl64.release
        tr64.release
      end

      pool.used_bytes.should eq(0_i64)
      pool.live_allocations.should eq(0_i64)
    end
  end
end

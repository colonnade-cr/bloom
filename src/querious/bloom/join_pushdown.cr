require "querious-columnar"
require "querious-engine"
require "./sbbf"
require "./min_max_filter"

module Querious
  module Bloom
    # Thread-safe shared runtime filter state transferred from
    # `BloomFilterBuildExec` (wrapping a join's build side) to
    # `BloomFilterProbeExec` (inserted above the join's probe scan).
    class DynamicFilterState
      getter expected_ndv : Int64
      getter fpp : Float64
      getter max_build_rows : Int64
      getter key_count : Int32

      @mutex = Mutex.new
      @done_channel = Channel(Nil).new(1)
      @active_context_id : UInt64? = nil
      @expected_build_partitions : Int32 = 1
      @completed_build_partitions : Int32 = 0
      @ready : Bool = false
      @bypassed : Bool = false
      @empty_build : Bool = false
      @bloom_filter : SplitBlockBloomFilter? = nil
      @min_max_filter : MinMaxFilter? = nil

      @build_rows = Atomic(Int64).new(0_i64)
      @non_null_build_rows = Atomic(Int64).new(0_i64)
      @rows_in = Atomic(Int64).new(0_i64)
      @rows_out = Atomic(Int64).new(0_i64)
      @batches_in = Atomic(Int64).new(0_i64)
      @batches_pruned = Atomic(Int64).new(0_i64)

      def initialize(
        @expected_ndv : Int64 = 16_384_i64,
        @fpp : Float64 = 0.01,
        @max_build_rows : Int64 = 1_000_000_i64,
        @key_count : Int32 = 1,
      )
      end

      def build_rows : Int64
        @build_rows.get
      end

      def rows_in : Int64
        @rows_in.get
      end

      def rows_out : Int64
        @rows_out.get
      end

      def rows_pruned : Int64
        @rows_in.get - @rows_out.get
      end

      def batches_in : Int64
        @batches_in.get
      end

      def batches_pruned : Int64
        @batches_pruned.get
      end

      def ready? : Bool
        @mutex.synchronize { @ready }
      end

      def bypassed? : Bool
        @mutex.synchronize { @bypassed }
      end

      def empty_build? : Bool
        @mutex.synchronize { @empty_build }
      end

      def bloom_filter : SplitBlockBloomFilter?
        @mutex.synchronize { @bloom_filter }
      end

      def min_max_filter : MinMaxFilter?
        @mutex.synchronize { @min_max_filter }
      end

      # Initializes or resets per-execution state when a build partition starts.
      def register_build_start(context_id : UInt64, expected_partitions : Int32) : Nil
        @mutex.synchronize do
          if @active_context_id != context_id
            @active_context_id = context_id
            @expected_build_partitions = Math.max(1, expected_partitions)
            @completed_build_partitions = 0
            @ready = false
            @bypassed = false
            @empty_build = false
            @bloom_filter = nil
            @min_max_filter = nil
            @done_channel = Channel(Nil).new(1)
            @build_rows.set(0_i64)
            @non_null_build_rows.set(0_i64)
            @rows_in.set(0_i64)
            @rows_out.set(0_i64)
            @batches_in.set(0_i64)
            @batches_pruned.set(0_i64)
          end
        end
      end

      # Merges a completed build partition's local Bloom + Min/Max filter and
      # signals all waiting probe streams once all build partitions finish.
      def finish_build_partition!(
        local_bf : SplitBlockBloomFilter?,
        local_mm : MinMaxFilter?,
        rows : Int64,
        non_null_rows : Int64,
        bypassed : Bool,
      ) : Nil
        @mutex.synchronize do
          return if @ready

          total_build = @build_rows.add(rows) + rows
          total_non_null = @non_null_build_rows.add(non_null_rows) + non_null_rows

          if bypassed || total_build > @max_build_rows
            @bypassed = true
            @bloom_filter = nil
            @min_max_filter = nil
          elsif !@bypassed
            if bf = local_bf
              if existing = @bloom_filter
                existing.merge!(bf)
              else
                @bloom_filter = bf
              end
            end
            if mm = local_mm
              if existing_mm = @min_max_filter
                existing_mm.merge!(mm)
              else
                @min_max_filter = mm
              end
            end
          end

          @completed_build_partitions += 1
          if @completed_build_partitions >= @expected_build_partitions
            @empty_build = !@bypassed && total_non_null == 0_i64
            @ready = true
            @done_channel.close
          end
        end
      end

      # Unblocks all waiting probe streams in bypass mode if the build side
      # fails or closes early before completing.
      def abort_build! : Nil
        @mutex.synchronize do
          return if @ready
          @bypassed = true
          @bloom_filter = nil
          @min_max_filter = nil
          @empty_build = false
          @ready = true
          @done_channel.close
        end
      end

      # Waits (non-blockingly via channel latch) until the build side finishes
      # constructing the dynamic filter, respecting cooperative cancellation.
      def wait_ready(cancellation : CancellationToken) : Nil
        ch = @mutex.synchronize do
          return if @ready
          @done_channel
        end

        loop do
          cancellation.check!
          select
          when ch.receive?
            break
          when timeout(10.milliseconds)
            cancellation.check!
            return if ready?
          end
        end
        cancellation.check!
      end

      @[AlwaysInline]
      def record_probe_batch(rows_in : Int64, rows_out : Int64, pruned_batch : Bool) : Nil
        @batches_in.add(1_i64)
        @rows_in.add(rows_in) if rows_in > 0_i64
        @rows_out.add(rows_out) if rows_out > 0_i64
        @batches_pruned.add(1_i64) if pruned_batch
      end
    end

    # Transparent passthrough operator wrapping the build side of a `HashJoinExec`.
    # Populates a `SplitBlockBloomFilter` (+ `MinMaxFilter` for single keys) as
    # build batches stream past, automatically bypassing if row count exceeds
    # `state.max_build_rows`.
    class BloomFilterBuildExec < ExecutionPlan
      getter input : ExecutionPlan
      getter key_indices : Array(Int32)
      getter state : DynamicFilterState

      def initialize(
        @input : ExecutionPlan,
        @key_indices : Array(Int32),
        @state : DynamicFilterState,
      )
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      def output_ordering : Array(Physical::PhysicalSortExpr)?
        @input.output_ordering
      end

      def statistics : TableStatistics?
        @input.statistics
      end

      def estimated_row_count : Int64?
        @input.estimated_row_count
      end

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        BloomFilterBuildExec.new(children[0], @key_indices, @state)
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        @state.register_build_start(context.object_id, @input.output_partitions)
        est_ndv = Math.max(
          256_i64,
          Math.min(@state.max_build_rows, @input.estimated_row_count || @state.expected_ndv)
        )
        upstream = @input.execute(partition, context)
        BuildStream.new(upstream, @key_indices, @state, est_ndv)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        names = @key_indices.map { |i| "#{schema[i].name}@#{i}" }
        write_line(
          io,
          indent,
          "BloomFilterBuildExec: keys=[#{names.join(", ")}], max_build_rows=#{@state.max_build_rows}"
        )
        @input.describe(io, indent + 1)
      end

      private class BuildStream < RecordBatchStream
        @inner : RecordBatchStream
        @key_indices : Array(Int32)
        @state : DynamicFilterState
        @bf : SplitBlockBloomFilter?
        @mm : MinMaxFilter?
        @rows : Int64 = 0_i64
        @non_null_rows : Int64 = 0_i64
        @bypassed : Bool = false
        @finished = Atomic(Bool).new(false)

        def initialize(
          @inner : RecordBatchStream,
          @key_indices : Array(Int32),
          @state : DynamicFilterState,
          est_ndv : Int64,
        )
          @bf = SplitBlockBloomFilter.for_expected_ndv(est_ndv, @state.fpp)
          @mm = @key_indices.size == 1 ? MinMaxFilter.new : nil
        end

        def schema : Columnar::Schema
          @inner.schema
        end

        def next_message : StreamMessage
          msg = @inner.next_message
          case msg
          when Columnar::RecordBatch
            if !@bypassed && !msg.empty?
              rc = msg.row_count.to_i64
              @rows += rc
              if @rows > @state.max_build_rows
                @bypassed = true
                @bf = nil
                @mm = nil
              else
                if bf = @bf
                  if @key_indices.size == 1
                    col = msg[@key_indices[0]]
                    @non_null_rows += bf.insert_column(col, msg.selection)
                    @mm.try(&.update_column(col, msg.selection))
                  else
                    cols = @key_indices.map { |idx| msg[idx] }
                    @non_null_rows += bf.insert_columns(cols, msg.selection)
                  end
                end
              end
            end
          when EndOfStream
            complete_once!
          when StreamError
            abort_once!
          end
          msg
        rescue ex
          abort_once!
          raise ex
        end

        def close : Nil
          abort_once!
          @inner.close
        end

        private def complete_once! : Nil
          return if @finished.swap(true)
          @state.finish_build_partition!(@bf, @mm, @rows, @non_null_rows, @bypassed)
        end

        private def abort_once! : Nil
          return if @finished.swap(true)
          @state.abort_build!
        end
      end
    end

    # Runtime probe filter operator inserted above a join's probe-side scan.
    # Waits for the paired `BloomFilterBuildExec` completion latch, then filters
    # probe batches early via `MinMaxFilter` + `SplitBlockBloomFilter` with
    # zero-copy `SelectionVector` attachment and whole-batch pruning.
    class BloomFilterProbeExec < ExecutionPlan
      getter input : ExecutionPlan
      getter key_indices : Array(Int32)
      getter state : DynamicFilterState

      def initialize(
        @input : ExecutionPlan,
        @key_indices : Array(Int32),
        @state : DynamicFilterState,
      )
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      def output_ordering : Array(Physical::PhysicalSortExpr)?
        @input.output_ordering
      end

      def statistics : TableStatistics?
        @input.statistics
      end

      def estimated_row_count : Int64?
        @input.estimated_row_count
      end

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        BloomFilterProbeExec.new(children[0], @key_indices, @state)
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        upstream = @input.execute(partition, context)
        ProbeStream.new(upstream, @key_indices, @state, context)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        names = @key_indices.map { |i| "#{schema[i].name}@#{i}" }
        write_line(io, indent, "BloomFilterProbeExec: keys=[#{names.join(", ")}]")
        @input.describe(io, indent + 1)
      end

      private class ProbeStream < RecordBatchStream
        @inner : RecordBatchStream
        @key_indices : Array(Int32)
        @state : DynamicFilterState
        @context : TaskContext
        @waited : Bool = false
        @bypassed : Bool = false
        @empty_build : Bool = false
        @bf : SplitBlockBloomFilter? = nil
        @mm : MinMaxFilter? = nil
        @closed = Atomic(Bool).new(false)

        def initialize(
          @inner : RecordBatchStream,
          @key_indices : Array(Int32),
          @state : DynamicFilterState,
          @context : TaskContext,
        )
        end

        def schema : Columnar::Schema
          @inner.schema
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed.get
          @context.check_cancelled!

          unless @waited
            @state.wait_ready(@context.cancellation)
            @waited = true
            @bypassed = @state.bypassed?
            @empty_build = @state.empty_build?
            @bf = @state.bloom_filter
            @mm = @state.min_max_filter
          end

          loop do
            @context.check_cancelled!
            msg = @inner.next_message
            case msg
            when Columnar::RecordBatch
              in_rows = msg.row_count.to_i64
              if in_rows == 0_i64
                msg.release
                next
              end

              if @bypassed
                @state.record_probe_batch(in_rows, in_rows, pruned_batch: false)
                return msg
              end

              if @empty_build
                msg.release
                @state.record_probe_batch(in_rows, 0_i64, pruned_batch: true)
                next
              end

              bf = @bf
              unless bf
                @state.record_probe_batch(in_rows, in_rows, pruned_batch: false)
                return msg
              end

              sel = probe_batch_selection(msg, bf, @mm, @context.memory_pool)
              if sel.empty?
                sel.release
                msg.release
                @state.record_probe_batch(in_rows, 0_i64, pruned_batch: true)
                next
              elsif sel.length.to_i64 == in_rows
                sel.release
                @state.record_probe_batch(in_rows, in_rows, pruned_batch: false)
                return msg
              else
                out_rows = sel.length.to_i64
                out_batch = begin
                  Columnar::RecordBatch.new(
                    msg.schema,
                    msg.columns.map(&.retain),
                    msg.physical_row_count,
                    sel,
                    msg.ops.try(&.retain),
                  )
                rescue ex
                  sel.release
                  msg.release
                  raise ex
                end
                msg.release
                @state.record_probe_batch(in_rows, out_rows, pruned_batch: false)
                return out_batch
              end
            else
              return msg
            end
          end
        end

        def close : Nil
          return if @closed.swap(true)
          @inner.close
        end

        private def probe_batch_selection(
          batch : Columnar::RecordBatch,
          bf : SplitBlockBloomFilter,
          mm : MinMaxFilter?,
          pool : Columnar::MemoryPool,
        ) : Columnar::SelectionVector
          if @key_indices.size == 1
            col = batch[@key_indices[0]]
            if mm && !mm.empty?
              return probe_single_with_minmax(col, batch.selection, bf, mm, pool)
            else
              return bf.filter_column(col, batch.selection, pool)
            end
          else
            cols = @key_indices.map { |idx| batch[idx] }
            bf.filter_columns(cols, batch.selection, pool)
          end
        end

        # Combined Min/Max range check + SBBF probe in a single tight vectorized
        # pass with zero String allocations.
        private def probe_single_with_minmax(
          col : Columnar::ColumnArray,
          selection : Columnar::SelectionVector?,
          bf : SplitBlockBloomFilter,
          mm : MinMaxFilter,
          pool : Columnar::MemoryPool,
        ) : Columnar::SelectionVector
          n = selection ? selection.length : col.length
          buf = Columnar::AlignedBuffer.allocate(n * sizeof(UInt32), pool: pool, zero: false)
          out_ptr = buf.as_ptr(UInt32)
          count = 0
          has_nulls = col.null_count > 0

          case col
          when Columnar::Int64Array
            lo = mm.min_i64
            hi = mm.max_i64
            ptr = col.values_ptr
            each_row(col.length, selection) do |r|
              next if has_nulls && col.null?(r)
              v = ptr[r]
              next if v < lo || v > hi
              if bf.might_contain_hash?(Hasher.hash_i64(v))
                out_ptr[count] = r.to_u32
                count += 1
              end
            end
          when Columnar::Int32Array
            lo = mm.min_i64
            hi = mm.max_i64
            ptr = col.values_ptr
            each_row(col.length, selection) do |r|
              next if has_nulls && col.null?(r)
              v = ptr[r].to_i64
              next if v < lo || v > hi
              if bf.might_contain_hash?(Hasher.hash_i64(v))
                out_ptr[count] = r.to_u32
                count += 1
              end
            end
          when Columnar::Float64Array
            lo = mm.min_f64
            hi = mm.max_f64
            ptr = col.values_ptr
            each_row(col.length, selection) do |r|
              next if has_nulls && col.null?(r)
              v = ptr[r]
              next if v.nan? || v < lo || v > hi
              if bf.might_contain_hash?(Hasher.hash_f64(v))
                out_ptr[count] = r.to_u32
                count += 1
              end
            end
          when Columnar::Utf8ViewArray
            each_row(col.length, selection) do |r|
              next if has_nulls && col.null?(r)
              raw = col.raw_bytes(r)
              next unless mm.might_contain_bytes?(raw)
              if bf.might_contain_hash?(Hasher.hash_bytes(raw.to_unsafe, raw.size))
                out_ptr[count] = r.to_u32
                count += 1
              end
            end
          else
            buf.release
            return bf.filter_column(col, selection, pool)
          end

          Columnar::SelectionVector.new(buf, count)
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

    # `PhysicalOptimizerRule` that automatically detects eligible `HashJoinExec`
    # nodes (`JoinType::Inner`, `JoinType::LeftSemi` with bounded build side and
    # equi-join keys) and rewrites the physical plan to inject paired
    # `BloomFilterBuildExec` + `BloomFilterProbeExec` dynamic runtime filters.
    class BloomPushdownRule
      include Querious::PhysicalOptimizerRule

      getter fpp : Float64
      getter max_build_rows : Int64
      getter default_expected_ndv : Int64
      getter states : Array(DynamicFilterState)

      def initialize(
        @fpp : Float64 = 0.01,
        @max_build_rows : Int64 = 1_000_000_i64,
        @default_expected_ndv : Int64 = 16_384_i64,
      )
        @states = [] of DynamicFilterState
      end

      def name : String
        "bloom_pushdown"
      end

      def clear_states : Nil
        @states.clear
      end

      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        rewrite(plan)
      end

      private def rewrite(node : ExecutionPlan) : ExecutionPlan
        kids = node.children
        current = if kids.empty?
                    node
                  else
                    changed = false
                    new_kids = Array(ExecutionPlan).new(kids.size)
                    kids.each do |c|
                      opt_c = rewrite(c)
                      changed = true unless opt_c.same?(c)
                      new_kids << opt_c
                    end
                    changed ? node.with_new_children(new_kids) : node
                  end

        if current.is_a?(Physical::HashJoinExec) && eligible_join?(current)
          return inject_bloom_filter(current)
        end

        current
      end

      private def eligible_join?(join : Physical::HashJoinExec) : Bool
        return false unless join.join_type.inner? || join.join_type.left_semi?
        return false if join.left_key_indices.empty?
        return false unless join.left_key_indices.size == join.right_key_indices.size

        build_plan = join.build_left? ? join.left : join.right
        probe_plan = join.build_left? ? join.right : join.left
        return false unless build_plan.boundedness.bounded?

        # Avoid double-wrapping if rule is invoked twice
        return false if build_plan.is_a?(BloomFilterBuildExec)
        return false if probe_plan.is_a?(BloomFilterProbeExec)

        # Verify key column types are compatible & supported by SBBF hasher
        build_keys = join.build_left? ? join.left_key_indices : join.right_key_indices
        probe_keys = join.build_left? ? join.right_key_indices : join.left_key_indices
        build_keys.size.times do |i|
          bt = build_plan.schema[build_keys[i]].data_type
          pt = probe_plan.schema[probe_keys[i]].data_type
          return false unless bt.kind == pt.kind && Hasher.supported_type?(bt)
        end

        true
      end

      private def inject_bloom_filter(join : Physical::HashJoinExec) : ExecutionPlan
        build_plan = join.build_left? ? join.left : join.right
        probe_plan = join.build_left? ? join.right : join.left
        build_keys = join.build_left? ? join.left_key_indices : join.right_key_indices
        probe_keys = join.build_left? ? join.right_key_indices : join.left_key_indices

        est_ndv = Math.max(
          256_i64,
          Math.min(@max_build_rows, build_plan.estimated_row_count || @default_expected_ndv)
        )
        state = DynamicFilterState.new(
          expected_ndv: est_ndv,
          fpp: @fpp,
          max_build_rows: @max_build_rows,
          key_count: build_keys.size,
        )
        @states << state

        wrapped_build = BloomFilterBuildExec.new(build_plan, build_keys, state)
        wrapped_probe = push_probe_below(probe_plan, probe_keys, state)

        if join.build_left?
          join.with_new_children([wrapped_build, wrapped_probe] of ExecutionPlan)
        else
          join.with_new_children([wrapped_probe, wrapped_build] of ExecutionPlan)
        end
      end

      # Pushes `BloomFilterProbeExec` down past unary `FilterExec` and pure-column
      # `ProjectionExec` nodes so probe rows are pruned right above the leaf scan!
      private def push_probe_below(
        node : ExecutionPlan,
        key_indices : Array(Int32),
        state : DynamicFilterState,
      ) : ExecutionPlan
        case node
        when Physical::FilterExec
          new_in = push_probe_below(node.input, key_indices, state)
          Physical::FilterExec.new(new_in, node.predicate, node.compact_threshold)
        when Physical::ProjectionExec
          if pure = node.pure_column_indices
            mapped = key_indices.map { |k| pure[k] }
            new_in = push_probe_below(node.input, mapped, state)
            Physical::ProjectionExec.new(new_in, node.exprs, node.schema)
          else
            BloomFilterProbeExec.new(node, key_indices, state)
          end
        else
          BloomFilterProbeExec.new(node, key_indices, state)
        end
      end
    end
  end
end

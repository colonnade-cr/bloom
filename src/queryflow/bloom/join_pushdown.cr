require "sync"
require "queryflow-common"
require "queryflow-engine"
require "./sbbf"
require "./min_max_filter"

module QueryFlow
  module Bloom
    # Thread-safe shared runtime filter state transferred from
    # `BloomFilterBuildExec` (wrapping a join's build side) to
    # `BloomFilterProbeExec` (inserted above the join's probe scan).
    #
    # ```
    # state = QueryFlow::Bloom::DynamicFilterState.new(
    #   expected_ndv: 10_000_i64,
    #   fpp: 0.01,
    #   max_build_rows: 1_000_000_i64,
    # )
    # state.ready? # => false
    # ```
    class DynamicFilterState
      # Estimated number of distinct build-side join keys used to size the SBBF.
      getter expected_ndv : Int64
      # Target false-positive probability for the constructed `SplitBlockBloomFilter`.
      getter fpp : Float64
      # Maximum build-side row count before dynamic filtering automatically bypasses.
      getter max_build_rows : Int64
      # Number of join key columns hashed into the dynamic filter.
      getter key_count : Int32

      @mutex = Sync::Mutex.new
      @done_channel : Channel(Nil)? = nil
      @ready_flag = Atomic(Bool).new(false)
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

      # Creates a new `DynamicFilterState` configured with `expected_ndv`,
      # false-positive probability `fpp`, bypass threshold `max_build_rows`,
      # and join key arity `key_count`.
      def initialize(
        @expected_ndv : Int64 = 16_384_i64,
        @fpp : Float64 = 0.01,
        @max_build_rows : Int64 = 1_000_000_i64,
        @key_count : Int32 = 1,
      )
      end

      # Total rows observed by the build side.
      def build_rows : Int64
        @build_rows.get
      end

      # Total probe rows evaluated by `BloomFilterProbeExec`.
      def rows_in : Int64
        @rows_in.get
      end

      # Total probe rows surviving the dynamic filter.
      def rows_out : Int64
        @rows_out.get
      end

      # Total probe rows eliminated by the dynamic filter.
      def rows_pruned : Int64
        @rows_in.get - @rows_out.get
      end

      # Total probe batches evaluated.
      def batches_in : Int64
        @batches_in.get
      end

      # Total probe batches pruned in full without emitting downstream.
      def batches_pruned : Int64
        @batches_pruned.get
      end

      # Returns `true` once all build partitions have finished (or aborted).
      def ready? : Bool
        return true if @ready_flag.get(:acquire)
        @mutex.synchronize { @ready }
      end

      # Returns `true` if build row count exceeded `max_build_rows` or aborted.
      def bypassed? : Bool
        return @bypassed if @ready_flag.get(:acquire)
        @mutex.synchronize { @bypassed }
      end

      # Returns `true` if the build side produced zero non-null keys.
      def empty_build? : Bool
        return @empty_build if @ready_flag.get(:acquire)
        @mutex.synchronize { @empty_build }
      end

      # Returns the merged `SplitBlockBloomFilter` once ready, or `nil` if
      # not yet built or bypassed.
      def bloom_filter : SplitBlockBloomFilter?
        return @bloom_filter if @ready_flag.get(:acquire)
        @mutex.synchronize { @bloom_filter }
      end

      # Returns the merged single-key `MinMaxFilter` once ready, or `nil` if
      # not yet built, multi-key, or bypassed.
      def min_max_filter : MinMaxFilter?
        return @min_max_filter if @ready_flag.get(:acquire)
        @mutex.synchronize { @min_max_filter }
      end

      # Lock-free snapshot of immutable filter state after `wait_ready` succeeds.
      @[AlwaysInline]
      def ready_snapshot : {Bool, Bool, SplitBlockBloomFilter?, MinMaxFilter?}
        if @ready_flag.get(:acquire)
          {@bypassed, @empty_build, @bloom_filter, @min_max_filter}
        else
          @mutex.synchronize { {@bypassed, @empty_build, @bloom_filter, @min_max_filter} }
        end
      end

      # Initializes or resets per-execution state when a build partition starts.
      def register_build_start(context_id : UInt64, expected_partitions : Int32) : Nil
        @mutex.synchronize do
          if @active_context_id != context_id
            @active_context_id = context_id
            @expected_build_partitions = Math.max(1, expected_partitions)
            @completed_build_partitions = 0
            @ready = false
            @ready_flag.set(false, :release)
            @bypassed = false
            @empty_build = false
            @bloom_filter = nil
            @min_max_filter = nil
            @done_channel = nil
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
            @ready_flag.set(true, :release)
            @done_channel.try(&.close)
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
          @ready_flag.set(true, :release)
          @done_channel.try(&.close)
        end
      end

      # Waits (non-blockingly via channel latch) until the build side finishes
      # constructing the dynamic filter, respecting cooperative cancellation.
      # Atomic acquire fast path avoids all mutex and channel overhead once ready.
      def wait_ready(cancellation : CancellationToken) : Nil
        return if @ready_flag.get(:acquire)

        ch = @mutex.synchronize do
          return if @ready
          @done_channel ||= Channel(Nil).new(1)
        end

        loop do
          cancellation.check!
          select
          when ch.receive?
            break
          when timeout(10.milliseconds)
            cancellation.check!
            return if @ready_flag.get(:acquire)
          end
        end
        cancellation.check!
      end

      # Records atomic telemetry for a processed probe batch.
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
    #
    # ```
    # state = QueryFlow::Bloom::DynamicFilterState.new
    # build_exec = QueryFlow::Bloom::BloomFilterBuildExec.new(build_plan, [0], state)
    # ```
    class BloomFilterBuildExec < ExecutionPlan
      # Wrapped build-side child execution plan.
      getter input : ExecutionPlan
      # Column indices in `#schema` representing the join build keys.
      getter key_indices : Array(Int32)
      # Shared `DynamicFilterState` published to the paired `BloomFilterProbeExec`.
      getter state : DynamicFilterState

      # Wraps `input` to populate `state` from columns at `key_indices`.
      def initialize(
        @input : ExecutionPlan,
        @key_indices : Array(Int32),
        @state : DynamicFilterState,
      )
      end

      # Returns the output schema inherited from `#input`.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns the output partitioning inherited from `#input`.
      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      # Returns the output sort ordering inherited from `#input`.
      def output_ordering : Array(Physical::PhysicalSortExpr)?
        @input.output_ordering
      end

      # Returns table statistics inherited from `#input`.
      def statistics : TableStatistics?
        @input.statistics
      end

      # Returns the estimated row count inherited from `#input`.
      def estimated_row_count : Int64?
        @input.estimated_row_count
      end

      # Returns `[input]` as the single child execution plan.
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Returns a new `BloomFilterBuildExec` wrapping `children[0]` with the same keys and state.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        BloomFilterBuildExec.new(children[0], @key_indices, @state)
      end

      # Executes `partition` of `#input`, passively populating `#state` as batches stream through.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        @state.register_build_start(context.object_id, @input.output_partitions)
        est_ndv = Math.max(
          256_i64,
          Math.min(@state.max_build_rows, @input.estimated_row_count || @state.expected_ndv)
        )
        upstream = @input.execute(partition, context)
        BuildStream.new(upstream, @key_indices, @state, est_ndv)
      end

      # Writes a human-readable EXPLAIN representation of this operator and its child to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        names = @key_indices.map { |i| "#{schema[i].name}@#{i}" }
        write_line(
          io,
          indent,
          "BloomFilterBuildExec: keys=[#{names.join(", ")}], max_build_rows=#{@state.max_build_rows}"
        )
        @input.describe(io, indent + 1)
      end

      # Passthrough `RecordBatchStream` that populates a partition-local SBBF and
      # optional `MinMaxFilter` as build batches flow through, merging into `#state` at EOS.
      private class BuildStream < RecordBatchStream
        @inner : RecordBatchStream
        @key_indices : Array(Int32)
        @single_key_idx : Int32
        @state : DynamicFilterState
        @bf : SplitBlockBloomFilter?
        @mm : MinMaxFilter?
        @rows : Int64 = 0_i64
        @non_null_rows : Int64 = 0_i64
        @bypassed : Bool = false
        @finished = Atomic(Bool).new(false)

        # Wraps `inner` to hash columns at `key_indices` into partition-local filters sized for `est_ndv`.
        def initialize(
          @inner : RecordBatchStream,
          @key_indices : Array(Int32),
          @state : DynamicFilterState,
          est_ndv : Int64,
        )
          @single_key_idx = @key_indices.size == 1 ? @key_indices[0] : -1
          @bf = SplitBlockBloomFilter.for_expected_ndv(est_ndv, @state.fpp)
          @mm = @single_key_idx >= 0 ? MinMaxFilter.new : nil
        end

        # Returns the schema of the wrapped upstream stream.
        def schema : Arrow::Schema
          @inner.schema
        end

        # Reads the next message from `@inner`, updating local filters on record batches
        # and finalizing or aborting `@state` on stream completion or error.
        def next_message : StreamMessage
          msg = @inner.next_message
          case msg
          when Arrow::RecordBatch
            if !@bypassed && !msg.empty?
              rc = msg.row_count.to_i64
              @rows += rc
              if @rows > @state.max_build_rows
                @bypassed = true
                @bf = nil
                @mm = nil
              elsif bf = @bf
                if @single_key_idx >= 0
                  col = msg[@single_key_idx]
                  if col.is_a?(Arrow::Int64Array) && col.null_count == 0 && msg.selection.nil?
                    ingest_i64_fast(col, bf, @mm)
                    @non_null_rows += rc
                  else
                    @non_null_rows += bf.insert_column(col, msg.selection)
                    @mm.try(&.update_column(col, msg.selection))
                  end
                else
                  cols = @key_indices.map { |idx| msg[idx] }
                  @non_null_rows += bf.insert_columns(cols, msg.selection)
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

        # Fused single-pass zero-allocation Int64 build updating SBBF + MinMax together.
        private def ingest_i64_fast(
          col : Arrow::Int64Array,
          bf : SplitBlockBloomFilter,
          mm : MinMaxFilter?,
        ) : Nil
          len = col.length
          return if len == 0
          ptr = col.values_ptr
          lo = ptr[0]
          hi = lo
          r = 0
          while r < len
            v = ptr[r]
            lo = v if v < lo
            hi = v if v > hi
            bf.insert_hash(Hasher.xxh64_u64(v.to_u64!))
            r += 1
          end
          mm.try(&.update_range_i64(lo, hi, len.to_i64))
        end

        # Aborts the build state if not yet completed and closes the wrapped stream.
        def close : Nil
          abort_once!
          @inner.close
        end

        # Atomically publishes partition-local filters to `@state` at most once.
        private def complete_once! : Nil
          return if @finished.swap(true)
          @state.finish_build_partition!(@bf, @mm, @rows, @non_null_rows, @bypassed)
        end

        # Atomically aborts `@state` in bypass mode at most once.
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
    #
    # ```
    # probe_exec = QueryFlow::Bloom::BloomFilterProbeExec.new(probe_plan, [0], state)
    # ```
    class BloomFilterProbeExec < ExecutionPlan
      # Wrapped probe-side child execution plan.
      getter input : ExecutionPlan
      # Column indices in `#schema` representing the join probe keys.
      getter key_indices : Array(Int32)
      # Shared `DynamicFilterState` populated by the paired `BloomFilterBuildExec`.
      getter state : DynamicFilterState

      # Wraps `input` to prune probe batches using the dynamic filter in `state`.
      def initialize(
        @input : ExecutionPlan,
        @key_indices : Array(Int32),
        @state : DynamicFilterState,
      )
      end

      # Returns the output schema inherited from `#input`.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns the output partitioning inherited from `#input`.
      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      # Returns the output sort ordering inherited from `#input`.
      def output_ordering : Array(Physical::PhysicalSortExpr)?
        @input.output_ordering
      end

      # Returns table statistics inherited from `#input`.
      def statistics : TableStatistics?
        @input.statistics
      end

      # Returns the estimated row count inherited from `#input`.
      def estimated_row_count : Int64?
        @input.estimated_row_count
      end

      # Returns `[input]` as the single child execution plan.
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Returns a new `BloomFilterProbeExec` wrapping `children[0]` with the same keys and state.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        BloomFilterProbeExec.new(children[0], @key_indices, @state)
      end

      # Executes `partition` of `#input`, waiting for `#state` and filtering probe rows early.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        upstream = @input.execute(partition, context)
        ProbeStream.new(upstream, @key_indices, @state, context)
      end

      # Writes a human-readable EXPLAIN representation of this operator and its child to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        names = @key_indices.map { |i| "#{schema[i].name}@#{i}" }
        write_line(io, indent, "BloomFilterProbeExec: keys=[#{names.join(", ")}]")
        @input.describe(io, indent + 1)
      end

      # Probe-side `RecordBatchStream` that waits for `DynamicFilterState` completion
      # and prunes non-matching probe rows/batches via `MinMaxFilter` + `SplitBlockBloomFilter`.
      private class ProbeStream < RecordBatchStream
        # Stack staging buffer capacity for zero-allocation selective `Int64` probing.
        STACK_CAP = 4096

        @inner : RecordBatchStream
        @key_indices : Array(Int32)
        @single_key_idx : Int32
        @state : DynamicFilterState
        @context : TaskContext
        @waited : Bool = false
        @bypassed : Bool = false
        @empty_build : Bool = false
        @bf : SplitBlockBloomFilter? = nil
        @mm : MinMaxFilter? = nil
        @closed = Atomic(Bool).new(false)

        # Wraps `inner` to filter probe rows on `key_indices` using `state`.
        def initialize(
          @inner : RecordBatchStream,
          @key_indices : Array(Int32),
          @state : DynamicFilterState,
          @context : TaskContext,
        )
          @single_key_idx = @key_indices.size == 1 ? @key_indices[0] : -1
        end

        # Returns the schema of the wrapped upstream stream.
        def schema : Arrow::Schema
          @inner.schema
        end

        # Waits once for build completion, then yields surviving filtered probe batches
        # with zero-copy `SelectionVector` attachment or skips fully pruned batches.
        def next_message : StreamMessage
          return EndOfStream.new if @closed.get
          @context.check_cancelled!

          unless @waited
            @state.wait_ready(@context.cancellation)
            @waited = true
            @bypassed, @empty_build, @bf, @mm = @state.ready_snapshot
          end

          loop do
            @context.check_cancelled!
            msg = @inner.next_message
            case msg
            when Arrow::RecordBatch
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

              matched, sel = probe_batch_selection(msg, bf, @mm, @context.memory_pool)
              if matched == 0
                sel.try(&.release)
                msg.release
                @state.record_probe_batch(in_rows, 0_i64, pruned_batch: true)
                next
              elsif matched.to_i64 == in_rows
                sel.try(&.release)
                @state.record_probe_batch(in_rows, in_rows, pruned_batch: false)
                return msg
              else
                sel_vec = sel.not_nil!
                out_rows = matched.to_i64
                out_batch = begin
                  Arrow::RecordBatch.new(
                    msg.schema,
                    msg.columns.map(&.retain),
                    msg.physical_row_count,
                    sel_vec,
                    msg.ops.try(&.retain),
                  )
                rescue ex
                  sel_vec.release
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

        # Marks this stream closed and closes the wrapped upstream stream.
        def close : Nil
          return if @closed.swap(true)
          @inner.close
        end

        # Evaluates `bf` (and optional `mm`) against `batch` join key columns,
        # returning `{matched_count, optional_selection_vector}`.
        private def probe_batch_selection(
          batch : Arrow::RecordBatch,
          bf : SplitBlockBloomFilter,
          mm : MinMaxFilter?,
          pool : Arrow::MemoryPool,
        ) : {Int32, Arrow::SelectionVector?}
          if @single_key_idx >= 0
            col = batch[@single_key_idx]
            if mm && !mm.empty?
              return probe_single_with_minmax(col, batch.selection, bf, mm, pool)
            else
              sel = bf.filter_column(col, batch.selection, pool)
              return {sel.length, sel}
            end
          else
            cols = @key_indices.map { |idx| batch[idx] }
            sel = bf.filter_columns(cols, batch.selection, pool)
            {sel.length, sel}
          end
        end

        # Ultra-fast specialized Int64 single-key probe (no nulls, no incoming selection):
        # stages up to STACK_CAP matching row indices on the stack to avoid large upfront
        # MemoryPool allocations (zero allocations when 0% or 100% match, exact-sized
        # SelectionVector when <= 4096 rows match).
        private def probe_i64_dense_fast(
          col : Arrow::Int64Array,
          bf : SplitBlockBloomFilter,
          mm : MinMaxFilter,
          pool : Arrow::MemoryPool,
        ) : {Int32, Arrow::SelectionVector?}
          len = col.length
          ptr = col.values_ptr
          lo = mm.min_i64
          hi = mm.max_i64
          range = (hi &- lo).to_u64!

          stack_buf = uninitialized StaticArray(UInt32, STACK_CAP)
          out_ptr = stack_buf.to_unsafe
          stack_limit = STACK_CAP - 1
          count = 0
          r = 0

          # Phase 1: branchless conditional-increment into stack buffer (covers all
          # selective batches with <= 4095 matches with zero heap allocation or capacity checks).
          while r < len && count < stack_limit
            v = ptr[r]
            if (v &- lo).to_u64! <= range
              out_ptr[count] = r.to_u32
              count += bf.might_contain_hash?(Hasher.xxh64_u64(v.to_u64!)) ? 1 : 0
            end
            r += 1
          end

          heap_buf : Arrow::AlignedBuffer? = nil
          if r < len
            # Phase 2: spill once to exact worst-case pool buffer (+1 slot for branchless store)
            new_buf = Arrow::AlignedBuffer.allocate((len + 1) * sizeof(UInt32), pool: pool, zero: false)
            heap_ptr = new_buf.as_ptr(UInt32)
            Intrinsics.memcpy(heap_ptr.as(Void*), out_ptr.as(Void*), (count * sizeof(UInt32)).to_u64, false)
            heap_buf = new_buf
            while r < len
              v = ptr[r]
              if (v &- lo).to_u64! <= range
                heap_ptr[count] = r.to_u32
                count += bf.might_contain_hash?(Hasher.xxh64_u64(v.to_u64!)) ? 1 : 0
              end
              r += 1
            end
          end

          if count == 0
            return {0, nil}
          elsif count == len
            heap_buf.try(&.release)
            return {len, nil}
          elsif hb = heap_buf
            return {count, Arrow::SelectionVector.new(hb, count)}
          else
            exact_buf = Arrow::AlignedBuffer.allocate(count * sizeof(UInt32), pool: pool, zero: false)
            Intrinsics.memcpy(exact_buf.as_ptr(UInt32).as(Void*), stack_buf.to_unsafe.as(Void*), (count * sizeof(UInt32)).to_u64, false)
            return {count, Arrow::SelectionVector.new(exact_buf, count)}
          end
        end

        # Combined Min/Max range check + SBBF probe in a single tight vectorized
        # pass with zero String allocations.
        private def probe_single_with_minmax(
          col : Arrow::ColumnArray,
          selection : Arrow::SelectionVector?,
          bf : SplitBlockBloomFilter,
          mm : MinMaxFilter,
          pool : Arrow::MemoryPool,
        ) : {Int32, Arrow::SelectionVector?}
          has_nulls = col.null_count > 0

          if col.is_a?(Arrow::Int64Array) && !has_nulls && selection.nil?
            return probe_i64_dense_fast(col, bf, mm, pool)
          end

          n = selection ? selection.length : col.length
          buf = Arrow::AlignedBuffer.allocate(n * sizeof(UInt32), pool: pool, zero: false)
          out_ptr = buf.as_ptr(UInt32)
          count = 0

          case col
          when Arrow::Int64Array
            lo = mm.min_i64
            hi = mm.max_i64
            range = (hi &- lo).to_u64!
            ptr = col.values_ptr
            each_row(col.length, selection) do |r|
              next if has_nulls && col.null?(r)
              v = ptr[r]
              next unless (v &- lo).to_u64! <= range
              if bf.might_contain_hash?(Hasher.xxh64_u64(v.to_u64!))
                out_ptr[count] = r.to_u32
                count += 1
              end
            end
          when Arrow::Int32Array
            lo = mm.min_i64
            hi = mm.max_i64
            ptr = col.values_ptr
            each_row(col.length, selection) do |r|
              next if has_nulls && col.null?(r)
              raw_v = ptr[r]
              v = raw_v.to_i64
              next if v < lo || v > hi
              if bf.might_contain_hash?(Hasher.hash_i32(raw_v))
                out_ptr[count] = r.to_u32
                count += 1
              end
            end
          when Arrow::Float64Array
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
          when Arrow::Utf8ViewArray
            each_row(col.length, selection) do |r|
              next if has_nulls && col.null?(r)
              raw = col.raw_bytes(r)
              next unless mm.might_contain_bytes?(raw)
              if bf.might_contain_hash?(Hasher.xxh64_bytes(raw.to_unsafe, raw.size))
                out_ptr[count] = r.to_u32
                count += 1
              end
            end
          else
            buf.release
            sel = bf.filter_column(col, selection, pool)
            return {sel.length, sel}
          end

          if count == 0
            buf.release
            {0, nil}
          elsif count == n
            buf.release
            {n, nil}
          else
            {count, Arrow::SelectionVector.new(buf, count)}
          end
        end

        # Iterates over physical row indices in `0...length`, respecting `selection` when present.
        @[AlwaysInline]
        private def each_row(length : Int32, selection : Arrow::SelectionVector?, &)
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
    #
    # ```
    # require "queryflow-bloom"
    #
    # session = QueryFlow::Session.new
    # rule = QueryFlow::Bloom::BloomPushdownRule.new(fpp: 0.01, max_build_rows: 1_000_000_i64)
    # session.physical_optimizer.add_rule(rule)
    # ```
    class BloomPushdownRule
      include QueryFlow::PhysicalOptimizerRule

      # Target false-positive probability for injected Bloom filters.
      getter fpp : Float64
      # Build-side row threshold above which injected dynamic filters bypass.
      getter max_build_rows : Int64
      # Fallback expected NDV used when build-side row count statistics are unavailable.
      getter default_expected_ndv : Int64
      # Collected `DynamicFilterState` instances created by prior `#optimize` runs.
      getter states : Array(DynamicFilterState)

      # Creates a join Bloom-pushdown rule with target false-positive probability
      # `fpp`, build-side bypass ceiling `max_build_rows`, and fallback cardinality
      # estimate `default_expected_ndv`.
      def initialize(
        @fpp : Float64 = 0.01,
        @max_build_rows : Int64 = 1_000_000_i64,
        @default_expected_ndv : Int64 = 16_384_i64,
      )
        @states = [] of DynamicFilterState
      end

      # Returns the optimizer rule identifier (`"bloom_pushdown"`).
      def name : String
        "bloom_pushdown"
      end

      # Clears accumulated `DynamicFilterState` telemetry entries from prior plans.
      def clear_states : Nil
        @states.clear
      end

      # Rewrites eligible `HashJoinExec` nodes in `plan` to attach dynamic Bloom
      # build and probe operators.
      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        rewrite(plan)
      end

      # Recursively walks `node` bottom-up, injecting dynamic Bloom filters around eligible `HashJoinExec` nodes.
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

      # Returns `true` if `join` is a bounded inner/left-semi equi-join with SBBF-supported key types
      # and has not already been wrapped with dynamic Bloom operators.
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

      # Wraps `join`'s build child with `BloomFilterBuildExec` and pushes a paired
      # `BloomFilterProbeExec` down into `join`'s probe child.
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

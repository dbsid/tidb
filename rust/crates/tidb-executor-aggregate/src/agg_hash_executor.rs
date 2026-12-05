// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/executor/aggregate/agg_hash_executor.go`: `HashAggExec`, over
//! Go's `aggfuncs`.
//!
//! The serial `unparallelExec` (an aggregate-local ORDER BY, or both
//! concurrencies 1) keeps one `AggPartialResultMapper` and spills the rows of
//! groups it does not hold once the spill action raises `inSpillMode`. The
//! parallel path is Go's: a data fetcher, `partialConcurrency` partial
//! workers that each shuffle one mapper to every final worker, and
//! `finalConcurrency` final workers that merge and send -- each a thread, as
//! each is a goroutine in Go, connected by Go's channels.

use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tidb_goruntime::goroutine::GiveBack;
use crossbeam_channel::{bounded, select, Receiver, Sender};
use tidb_chunk::chunk::Chunk;
use tidb_chunk::chunk_in_disk::DataInDiskByChunks;
use tidb_datatype::FieldType;
use tidb_driver_error::ExecError;
use tidb_executor_aggfuncs::agg_func::{new_agg_partial_result_mapper, AggFunc, AggPartialResultMapper, PartialResult};
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;
use tidb_goruntime::GoString;
use tidb_memory::{ActionOnExceed, ArcAction, Tracker};
use tidb_set::StringSetWithMemoryUsage;
use tidb_variable::mem_quota::StatementMemory;

use crate::agg_hash_base_worker::BaseHashAggWorker;
use crate::agg_hash_final_worker::HashAggFinalWorker;
use crate::agg_hash_partial_worker::{HashAggInput, HashAggPartialWorker, PartialWorkerSpillState};
use crate::agg_spill::{AggSpillDiskAction, ParallelAggSpillDiskAction, ParallelHashAggSpillHelper};
use crate::agg_util::{get_group_key, recover_hash_agg, AfFinalResult, GroupKeys, WaitGroup};
use crate::stats::HashAggRuntimeStats;

/// The construction a `HashAggExec` needs from Go's executor builder.
pub struct HashAggExecBuild {
    /// Go `PartialAggFuncs`: every function in the unparallel path, the
    /// partial halves in the parallel one.
    pub partial_agg_funcs: Vec<Box<dyn AggFunc>>,
    /// Go `FinalAggFuncs`.
    pub final_agg_funcs: Vec<Box<dyn AggFunc>>,
    /// Go `GroupByItems`.
    pub group_by_items: Vec<Expression>,
    /// Go `DefaultVal`.
    pub default_val: Option<Chunk>,
    /// Go `IsUnparallelExec`.
    pub is_unparallel_exec: bool,
    /// Go `HasDistinct`.
    pub has_distinct: bool,
    /// Go `HashAggPartialConcurrency()` and `HashAggFinalConcurrency()`.
    pub partial_concurrency: usize,
    pub final_concurrency: usize,
    /// Go `TrackAggregateMemoryUsage`.
    pub track_aggregate_memory_usage: bool,
    /// Go `EnableParallelHashaggSpill`.
    pub enable_parallel_hashagg_spill: bool,
}

/// The parallel path's channels and workers between `Open` and `Close`.
struct ParallelExec<C: Columns + Send + Sync + 'static> {
    /// Go `finishCh`; dropping it is Go's `close(e.finishCh)`.
    finish_ch: Option<Sender<()>>,
    final_output_ch: Receiver<AfFinalResult>,
    /// The workers and the fetcher's ends, started by the first `Next`.
    pending: Option<PendingWorkers<C>>,
    /// The child while the fetcher owns it: Go's `fetchChildData` calls
    /// `exec.Next(e.Children(0))` and the executor does not touch the child
    /// until `Close` has drained `finalOutputCh`, which closes only after
    /// the fetcher ends. The fetcher gives it back when it ends.
    child_back: Option<Receiver<Box<dyn Executor>>>,
}

struct PendingWorkers<C: Columns + Send + Sync + 'static> {
    input_ch: Receiver<HashAggInput>,
    partial_input_chs: Vec<Sender<Option<Chunk>>>,
    final_output_sender: Sender<AfFinalResult>,
    finish_rx: Receiver<()>,
    partial_workers: Vec<HashAggPartialWorker<C>>,
    final_workers: Vec<HashAggFinalWorker<C>>,
    partial_states: Vec<Arc<Mutex<PartialWorkerSpillState>>>,
    inflight_chunk_sync: Arc<WaitGroup>,
}

/// Go `HashAggExec`.
pub struct HashAggExec<C: Columns + Send + Sync + 'static> {
    meta: ExecutorMeta,
    /// `None` while the parallel path's fetcher owns it
    /// ([`ParallelExec::child_back`]).
    child: Option<Box<dyn Executor>>,
    child_schema: Schema,
    child_field_types: Vec<FieldType>,
    ctx: Arc<C>,
    memory: StatementMemory,

    partial_agg_funcs: Arc<Vec<Box<dyn AggFunc>>>,
    final_agg_funcs: Arc<Vec<Box<dyn AggFunc>>>,
    group_by_items: Arc<Vec<Expression>>,
    default_val: Option<Chunk>,
    /// Go `IsChildReturnEmpty`.
    is_child_return_empty: bool,
    is_unparallel_exec: bool,
    has_distinct: bool,
    partial_concurrency: usize,
    final_concurrency: usize,
    track_aggregate_memory_usage: bool,
    in_explain_analyze: bool,

    // The unparallel path.
    partial_result_map: AggPartialResultMapper,
    group_set: StringSetWithMemoryUsage,
    group_keys: Vec<GoString>,
    cursor_4_group_key: usize,
    group_key_buffer: GroupKeys,
    child_result: Chunk,
    prepared: bool,
    executed: bool,
    data_in_disk: Option<DataInDiskByChunks>,
    num_of_spilled_chks: usize,
    offset_of_spilled_chks: usize,
    /// Go `inSpillMode`, raised by the spill action.
    in_spill_mode: Arc<AtomicBool>,
    is_child_drained: bool,
    tmp_chk_for_spill: Chunk,
    spill_action: Option<Arc<AggSpillDiskAction>>,

    // The parallel path.
    parallel: Option<ParallelExec<C>>,
    parallel_exec_valid: bool,
    enable_parallel_hashagg_spill: bool,
    spill_helper: Option<Arc<ParallelHashAggSpillHelper>>,
    parallel_agg_spill_action: Option<Arc<ParallelAggSpillDiskAction>>,

    mem_tracker: Arc<Tracker>,
    /// Go `e.diskTracker`: nil until the executor may spill.
    disk_tracker: Option<Arc<tidb_disk::Tracker>>,
    stats: Option<Arc<HashAggRuntimeStats>>,
    runtime_stats: Option<(Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>, i64)>,
}

impl<C: Columns + Send + Sync + 'static> HashAggExec<C> {
    /// Go `buildHashAggFromChildExec`'s executor.
    #[must_use]
    pub fn new(meta: ExecutorMeta, child: Box<dyn Executor>, ctx: C, memory: StatementMemory, build: HashAggExecBuild) -> Self {
        let child_schema = child.schema().clone();
        let child_field_types = child.ret_field_types().to_vec();
        // Go leaves `childResult` and `tmpChkForSpill` nil until
        // `initForUnparallelExec` takes them from the pool; a parallel
        // aggregate never does.
        let child_result = Chunk::new(&child_field_types, 0, 0);
        let tmp_chk_for_spill = Chunk::new(&child_field_types, 0, 0);
        let mem_tracker = memory.operator_tracker(meta.id());
        Self {
            meta,
            child: Some(child),
            child_schema,
            child_field_types,
            ctx: Arc::new(ctx),
            memory,
            partial_agg_funcs: Arc::new(build.partial_agg_funcs),
            final_agg_funcs: Arc::new(build.final_agg_funcs),
            group_by_items: Arc::new(build.group_by_items),
            default_val: build.default_val,
            is_child_return_empty: true,
            is_unparallel_exec: build.is_unparallel_exec,
            has_distinct: build.has_distinct,
            partial_concurrency: build.partial_concurrency,
            final_concurrency: build.final_concurrency,
            track_aggregate_memory_usage: build.track_aggregate_memory_usage,
            in_explain_analyze: false,
            partial_result_map: new_agg_partial_result_mapper(),
            group_set: StringSetWithMemoryUsage::new(std::iter::empty::<GoString>()).0,
            group_keys: Vec::new(),
            cursor_4_group_key: 0,
            group_key_buffer: GroupKeys::new(),
            child_result,
            prepared: false,
            executed: false,
            data_in_disk: None,
            num_of_spilled_chks: 0,
            offset_of_spilled_chks: 0,
            in_spill_mode: Arc::new(AtomicBool::new(false)),
            is_child_drained: false,
            tmp_chk_for_spill,
            spill_action: None,
            parallel: None,
            parallel_exec_valid: false,
            enable_parallel_hashagg_spill: build.enable_parallel_hashagg_spill,
            spill_helper: None,
            parallel_agg_spill_action: None,
            mem_tracker,
            disk_tracker: None,
            stats: None,
            runtime_stats: None,
        }
    }

    /// Go `StmtCtx.RuntimeStatsColl` and the plan `Close` registers
    /// `HashAggRuntimeStats` on.
    pub fn set_runtime_stats(&mut self, source: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>>, plan_id: i64) {
        self.runtime_stats = source.map(|source| (source, plan_id));
    }

    fn stmt_child(&mut self) -> &mut Box<dyn Executor> {
        self.child.as_mut().expect("the executor owns its child outside the parallel run")
    }

    /// Go `OpenSelf`: the executor opened over its already open child
    /// (Go's index join builds one over each task's reader).
    ///
    /// # Errors
    /// As Go's.
    pub fn open_self(&mut self) -> Result<(), ExecError> {
        self.prepared = false;
        self.mem_tracker.reset();
        if self.track_aggregate_memory_usage {
            self.mem_tracker.attach_to(self.memory.stmt_tracker());
        }
        if self.is_unparallel_exec {
            self.init_for_unparallel_exec()?;
            return Ok(());
        }
        if self.partial_concurrency == 0 || self.final_concurrency == 0 {
            return Err(ExecError::internal("partialConcurrency or finalConcurrency is 0"));
        }
        if cfg!(not(test))
            && !tidb_failpoint::has_active_failpoints()
            && ((!self.has_distinct && self.can_exec_single_chunk_first_row())
                || self.can_exec_single_chunk_general())
        {
            self.is_child_return_empty = true;
            self.executed = false;
            self.parallel_exec_valid = false;
            return Ok(());
        }
        self.init_for_parallel_exec()
    }

    /// Go `initForUnparallelExec`.
    fn init_for_unparallel_exec(&mut self) -> Result<(), ExecError> {
        let (group_set, set_size) = StringSetWithMemoryUsage::new(std::iter::empty::<GoString>());
        self.group_set = group_set;
        self.partial_result_map = new_agg_partial_result_mapper();
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic");
        self.mem_tracker.consume(self.partial_result_map.bytes() as i64 + set_size)?;
        self.group_key_buffer = GroupKeys::new();
        let child_result = self.stmt_child().new_chunk();
        self.child_result = child_result;
        self.mem_tracker.consume(self.child_result.memory_usage())?;

        self.offset_of_spilled_chks = 0;
        self.num_of_spilled_chks = 0;
        self.executed = false;
        self.is_child_drained = false;
        let mut data_in_disk = DataInDiskByChunks::new(self.child_field_types.clone(), "", self.memory.spill_storage());
        let tmp_chk_for_spill = self.stmt_child().new_chunk();
        self.tmp_chk_for_spill = tmp_chk_for_spill;
        if self.track_aggregate_memory_usage && self.memory.tmp_storage_on_oom() {
            let disk_tracker = self.reset_disk_tracker();
            disk_tracker.attach_to(self.memory.stmt_disk_tracker());
            data_in_disk.disk_tracker().attach_to(&disk_tracker);
            let (action, in_spill_mode) = AggSpillDiskAction::new(&self.mem_tracker);
            self.in_spill_mode = in_spill_mode;
            self.memory.session_tracker().fallback_old_and_set_new_action_for_soft_limit(Arc::clone(&action) as ArcAction);
            self.spill_action = Some(action);
        }
        self.data_in_disk = Some(data_in_disk);
        Ok(())
    }

    /// Go `initForParallelExec`, `initPartialWorkers` and `initFinalWorkers`.
    /// Go `if e.diskTracker != nil { e.diskTracker.Reset() } else {
    /// e.diskTracker = disk.NewTracker(e.ID(), -1) }`.
    fn reset_disk_tracker(&mut self) -> Arc<tidb_disk::Tracker> {
        match &self.disk_tracker {
            Some(tracker) => {
                tracker.reset();
                Arc::clone(tracker)
            }
            None => {
                let tracker = self.memory.new_operator_disk_tracker(self.meta.id());
                self.disk_tracker = Some(Arc::clone(&tracker));
                tracker
            }
        }
    }

    fn init_for_parallel_exec(&mut self) -> Result<(), ExecError> {
        let (partial_concurrency, final_concurrency) = (self.partial_concurrency, self.final_concurrency);
        if partial_concurrency == 0 || final_concurrency == 0 {
            return Err(ExecError::internal("partialConcurrency or finalConcurrency is 0"));
        }
        self.is_child_return_empty = true;
        let (final_output_sender, final_output_ch) = bounded(final_concurrency + partial_concurrency + 1);
        let (input_sender, input_ch) = bounded::<HashAggInput>(partial_concurrency);
        let (finish_sender, finish_rx) = bounded::<()>(1);
        let partial_input: Vec<(Sender<Option<Chunk>>, Receiver<Option<Chunk>>)> = (0..partial_concurrency).map(|_| bounded(1)).collect();
        let partial_output: Vec<(Sender<AggPartialResultMapper>, Receiver<AggPartialResultMapper>)> =
            (0..final_concurrency).map(|_| bounded(partial_concurrency)).collect();

        let inflight_chunk_sync = WaitGroup::new(0);
        let is_tracker_enabled = self.track_aggregate_memory_usage && self.memory.tmp_storage_on_oom();
        // The intermediate results spill too: one more column.
        let base_ret_type_num = self.meta.ret_field_types().len();
        let mut spill_chunk_field_types = vec![FieldType::new(tidb_datatype::FieldTypeCode::VarString); base_ret_type_num];
        spill_chunk_field_types.push(FieldType::new(tidb_datatype::FieldTypeCode::String));
        let spill_helper = Arc::new(ParallelHashAggSpillHelper::new(
            &self.mem_tracker,
            Arc::clone(&self.partial_agg_funcs),
            Arc::clone(&self.final_agg_funcs),
            spill_chunk_field_types,
            self.meta.init_cap(),
            self.meta.max_chunk_size(),
            self.memory.spill_storage(),
        )?);
        if is_tracker_enabled && self.enable_parallel_hashagg_spill && !self.has_distinct {
            let disk_tracker = self.reset_disk_tracker();
            disk_tracker.attach_to(self.memory.stmt_disk_tracker());
            *spill_helper.disk_tracker.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(disk_tracker);
            let action = ParallelAggSpillDiskAction::new_for_helper(&self.mem_tracker, Arc::clone(&spill_helper));
            self.memory.session_tracker().fallback_old_and_set_new_action_for_soft_limit(Arc::clone(&action) as ArcAction);
            self.parallel_agg_spill_action = Some(action);
        }
        self.spill_helper = Some(Arc::clone(&spill_helper));

        // Go `initRuntimeStats`.
        // Go appends each worker's stats here, on Open's goroutine; they are
        // shared once Open is done.
        let mut stats = self.runtime_stats.as_ref().map(|_| HashAggRuntimeStats::new(partial_concurrency, final_concurrency));

        let max_chunk_size = self.meta.max_chunk_size();
        let mut mem_usage = 0;
        let mut partial_workers = Vec::with_capacity(partial_concurrency);
        let mut partial_states = Vec::with_capacity(partial_concurrency);
        for (id_for_test, (sender, receiver)) in partial_input.iter().enumerate() {
            let mut partial_results_map = Vec::with_capacity(final_concurrency);
            let mut sz = 0;
            for _ in 0..final_concurrency {
                let r = new_agg_partial_result_mapper();
                sz += r.bytes() as i64;
                partial_results_map.push(r);
            }
            let mut base = BaseHashAggWorker::new(finish_rx.clone(), Arc::clone(&self.partial_agg_funcs), max_chunk_size, Arc::clone(&self.mem_tracker));
            base.stats = stats.as_mut().map(HashAggRuntimeStats::partial_worker);
            // Go `e.NewChunkWithCapacity(e.Children(0).RetFieldTypes(), 0,
            // e.MaxChunkSize())`: the executor's `AllocPool`.
            let chk = self.meta.new_chunk_with_capacity(&self.child_field_types, 0, max_chunk_size);
            mem_usage += chk.memory_usage();
            let state = Arc::new(Mutex::new(PartialWorkerSpillState::new(partial_results_map)));
            partial_states.push(Arc::clone(&state));
            let mut worker = HashAggPartialWorker {
                partial_result_num_in_row: 0,
                state,
                spill_helper: Arc::clone(&spill_helper),
                inflight_chunk_sync: Arc::clone(&inflight_chunk_sync),
                input_closed: false,
                holding_inflight: false,
                id_for_test,
                base,
                ctx: Arc::clone(&self.ctx),
                input_ch: receiver.clone(),
                input_ch_sender: sender.clone(),
                output_chs: partial_output.iter().map(|(sender, _)| sender.clone()).collect(),
                global_output_ch: final_output_sender.clone(),
                give_back_ch: input_sender.clone(),
                group_by_items: Arc::clone(&self.group_by_items),
                group_key_buf: GroupKeys::new(),
                chk,
            };
            worker.partial_result_num_in_row = worker.base.get_partial_result_slice_len_consider_byte_align();
            // There is a bucket in each empty mapper.
            tidb_failpoint::eval(
                "github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic",
            );
            self.mem_tracker.consume(sz)?;
            let input = HashAggInput { chk: Chunk::new(&self.child_field_types, 0, max_chunk_size), give_back_ch: sender.clone() };
            mem_usage += input.chk.memory_usage();
            input_sender.send(input).expect("inputCh holds one input per partial worker");
            partial_workers.push(worker);
        }
        self.mem_tracker.consume(mem_usage)?;

        let mut final_workers = Vec::with_capacity(final_concurrency);
        for (_, receiver) in &partial_output {
            let mut base = BaseHashAggWorker::new(finish_rx.clone(), Arc::clone(&self.final_agg_funcs), max_chunk_size, Arc::clone(&self.mem_tracker));
            base.stats = stats.as_mut().map(HashAggRuntimeStats::final_worker);
            let partial_result_map = new_agg_partial_result_mapper();
            // There is a bucket in the empty mapper.
            self.mem_tracker.consume(partial_result_map.bytes() as i64)?;
            let (holder_sender, holder_receiver) = bounded(1);
            holder_sender.send(Chunk::new(self.meta.ret_field_types(), 0, max_chunk_size)).expect("an empty holder channel");
            final_workers.push(HashAggFinalWorker {
                base,
                ctx: Arc::clone(&self.ctx),
                partial_result_map,
                input_ch: receiver.clone(),
                output_ch: final_output_sender.clone(),
                final_result_holder_ch: holder_receiver,
                final_result_holder_sender: holder_sender,
                spill_helper: Arc::clone(&spill_helper),
                restored_agg_result_mapper_mem: 0,
            });
        }
        self.parallel = Some(ParallelExec {
            finish_ch: Some(finish_sender),
            final_output_ch,
            pending: Some(PendingWorkers {
                input_ch,
                partial_input_chs: partial_input.into_iter().map(|(sender, _)| sender).collect(),
                final_output_sender,
                finish_rx,
                partial_workers,
                final_workers,
                partial_states,
                inflight_chunk_sync,
            }),
            child_back: None,
        });
        self.stats = stats.map(Arc::new);
        self.parallel_exec_valid = true;
        self.executed = false;
        Ok(())
    }

    /// Go `prepare4ParallelExec`: the fetcher, the partial workers and the
    /// final workers, each on its own lane (Go's goroutine).
    fn prepare_4_parallel_exec(&mut self) {
        self.prepare_4_parallel_exec_with_prefetched(Vec::new());
    }

    fn prepare_4_parallel_exec_with_prefetched(&mut self, mut prefetched: Vec<Chunk>) {
        let Some(pending) = self.parallel.as_mut().and_then(|parallel| parallel.pending.take()) else {
            return;
        };
        let PendingWorkers { input_ch, partial_input_chs, final_output_sender, finish_rx, partial_workers, final_workers, partial_states, inflight_chunk_sync } = pending;
        let spill_helper = Arc::clone(self.spill_helper.as_ref().expect("the parallel path has its spill helper"));

        // Go `fetchChildData`.
        let (child_tx, child_rx) = bounded::<Box<dyn Executor>>(1);
        if let Some(parallel) = self.parallel.as_mut() {
            parallel.child_back = Some(child_rx);
        }
        // The fetcher's hold on the child: however the fetcher ends, the
        // child goes back.
        let fetcher_child = GiveBack::new(
            self.child.take().expect("the executor owns its child before the parallel run"),
            move |child| {
                let _ = child_tx.send(child);
            },
        );
        let fetcher = {
            let mut fetcher_child = fetcher_child;
            let mem_tracker = Arc::clone(&self.mem_tracker);
            let finish_rx = finish_rx.clone();
            let input_ch = input_ch.clone();
            let final_output_sender = final_output_sender.clone();
            // Go hands the fetcher `ctx`: its child's regions open under
            // this `Next`'s.
            let span = tidb_tracing::current_span();
            let acc = tidb_executor_internal_exec::ruv2::current_next_io_acc();
            let inflight_chunk_sync = Arc::clone(&inflight_chunk_sync);
            let spill_helper = Arc::clone(&spill_helper);
            let agg_funcs = Arc::clone(&self.partial_agg_funcs);
            // Go `spill`: every partial worker's maps to disk, in parallel.
            let spill = {
                let spill_helper = Arc::clone(&spill_helper);
                let mem_tracker = Arc::clone(&mem_tracker);
                let final_output_sender = final_output_sender.clone();
                let partial_states = partial_states.clone();
                move || {
                    spill_helper.set_in_spilling();
                    let handles: Vec<_> = partial_states
                        .iter()
                        .map(|state| {
                            let (state, agg_funcs, spill_helper, mem_tracker, final_output_sender) =
                                (Arc::clone(state), Arc::clone(&agg_funcs), Arc::clone(&spill_helper), Arc::clone(&mem_tracker), final_output_sender.clone());
                            tidb_goruntime::worker_pool::spawn_lane("hashagg-spill", move || {
                                let output = final_output_sender.clone();
                                recover_hash_agg(&output, || {
                                    let mut state = state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                                    if let Err(error) = state.spill_data_to_disk(&agg_funcs, &spill_helper, &mem_tracker) {
                                        let _ = final_output_sender.send(AfFinalResult { chk: None, err: Some(error), give_back_ch: None });
                                        spill_helper.set_error();
                                    }
                                });
                            })
                        })
                        .collect();
                    for handle in handles {
                        let _ = handle.recv();
                    }
                    spill_helper.set_spill_triggered();
                }
            };
            move || {
                let _span = tidb_tracing::with_thread_span(span);
                let _acc = tidb_executor_internal_exec::ruv2::with_next_io_acc(acc);
                let output = final_output_sender.clone();
                recover_hash_agg(&output, || loop {
                    let mut input = select! {
                        recv(finish_rx) -> _ => break,
                        recv(input_ch) -> input => match input {
                            Ok(input) => input,
                            Err(_) => break,
                        },
                    };
                    let m_size = input.chk.memory_usage();
                    let result = if let Some(pre) = prefetched.pop() {
                        input.chk = pre;
                        Ok(())
                    } else {
                        fetcher_child.get_mut().next(&mut input.chk)
                    };
                    if let Err(error) = result {
                        let _ = final_output_sender.send(AfFinalResult { chk: None, err: Some(error), give_back_ch: None });
                        let _ = mem_tracker.consume(-m_size);
                        break;
                    }
                    if input.chk.num_rows() == 0 {
                        let _ = mem_tracker.consume(-m_size);
                        break;
                    }
                    tidb_failpoint::eval(
                        "github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic",
                    );
                    // Go `recoveryHashAgg`: a kill met here is the fetcher's
                    // error on `finalOutputCh`.
                    if let Err(stop) = mem_tracker.consume(input.chk.memory_usage() - m_size) {
                        let _ = final_output_sender.send(AfFinalResult { chk: None, err: Some(stop.into()), give_back_ch: None });
                        break;
                    }
                    inflight_chunk_sync.add();
                    let _ = input.give_back_ch.send(Some(input.chk));
                    // Go `spillIfNeed`.
                    if spill_helper.check_error() {
                        let _ = mem_tracker.consume(-m_size);
                        break;
                    }
                    if spill_helper.check_need_spill() {
                        // Wait for every partial worker to finish its chunk.
                        inflight_chunk_sync.wait();
                        spill();
                    }
                });
                // Wait for every partial worker to finish its chunk.
                inflight_chunk_sync.wait();
                if !spill_helper.is_no_spill() && !spill_helper.check_error() {
                    // Spill the remaining data.
                    spill();
                    for state in &partial_states {
                        let ios = std::mem::take(&mut state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).spilled_chunks_io);
                        spill_helper.add_list_in_disks(ios);
                    }
                }
                // An error may leave disk files open.
                for state in &partial_states {
                    for io in &mut state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).spilled_chunks_io {
                        io.close();
                    }
                }
                // Go `close(e.partialInputChs[i])`.
                for partial_input_ch in partial_input_chs {
                    let _ = partial_input_ch.send(None);
                }
            }
        };
        tidb_goruntime::worker_pool::spawn_lane_detached("hashagg-fetch", fetcher);

        let partial_remaining = Arc::new(std::sync::atomic::AtomicUsize::new(partial_workers.len()));
        let partial_start = Instant::now();
        let final_start = Instant::now();
        let mem_tracker = Arc::clone(&self.mem_tracker);
        let stats = self.stats.clone();
        let final_handoff = Arc::new(std::sync::Mutex::new(Some((
            input_ch,
            final_workers,
            mem_tracker,
            stats,
        ))));
        for worker in partial_workers {
            let partial_remaining = Arc::clone(&partial_remaining);
            let final_handoff = Arc::clone(&final_handoff);
            tidb_goruntime::worker_pool::spawn_lane_detached("hashagg-partial", move || {
                worker.run();
                if partial_remaining.fetch_sub(1, std::sync::atomic::Ordering::AcqRel) == 1 {
                    if let Some((input_ch, mut final_workers, mem_tracker, stats)) = final_handoff
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .take()
                    {
                        while let Ok(input) = input_ch.try_recv() {
                            let _ = mem_tracker.consume(-input.chk.memory_usage());
                        }
                        if let Some(stats) = &stats {
                            stats.add_partial_wall_time(partial_start);
                        }
                        let final_count = final_workers.len();
                        let final_remaining =
                            Arc::new(std::sync::atomic::AtomicUsize::new(final_count));
                        let last_worker = final_workers.pop();
                        for fworker in final_workers {
                            let final_remaining = Arc::clone(&final_remaining);
                            let stats = stats.clone();
                            tidb_goruntime::worker_pool::spawn_lane_detached("hashagg-final", move || {
                                    fworker.run();
                                    if final_remaining
                                        .fetch_sub(1, std::sync::atomic::Ordering::AcqRel)
                                        == 1
                                    {
                                        if let Some(stats) = stats {
                                            stats.add_final_wall_time(final_start);
                                        }
                                    }
                                },
                            );
                        }
                        if let Some(last_worker) = last_worker {
                            last_worker.run();
                            if final_remaining
                                .fetch_sub(1, std::sync::atomic::Ordering::AcqRel)
                                == 1
                            {
                                if let Some(stats) = stats {
                                    stats.add_final_wall_time(final_start);
                                }
                            }
                        } else if let Some(stats) = stats {
                            stats.add_final_wall_time(final_start);
                        }
                    }
                }
            });
        }
        drop(final_output_sender);
    }

    fn can_exec_single_chunk_first_row(&self) -> bool {
        use tidb_datatype::{EvalType, FieldTypeCode};
        use tidb_expr::expression::Expression;

        if self.group_by_items.len() != 1
            || self.partial_agg_funcs.len() != self.final_agg_funcs.len()
        {
            return false;
        }
        let Expression::Column(group_col) = &self.group_by_items[0] else {
            return false;
        };
        if usize::try_from(group_col.index).is_err() {
            return false;
        }
        let Some(field_type) = self.group_by_items[0].static_type() else {
            return false;
        };
        let key_type = crate::group_key::group_key_type(field_type);
        let eval_type = key_type.eval_type();
        let col_code = field_type.code();
        let is_direct_string = eval_type == EvalType::String
            && matches!(
                col_code,
                FieldTypeCode::String
                    | FieldTypeCode::VarString
                    | FieldTypeCode::Varchar
                    | FieldTypeCode::Blob
                    | FieldTypeCode::TinyBlob
                    | FieldTypeCode::MediumBlob
                    | FieldTypeCode::LongBlob
            );
        let is_direct_int = eval_type == EvalType::Int
            && matches!(
                col_code,
                FieldTypeCode::Tiny
                    | FieldTypeCode::Short
                    | FieldTypeCode::Int24
                    | FieldTypeCode::Long
                    | FieldTypeCode::LongLong
                    | FieldTypeCode::Year
            );
        if !is_direct_string && !is_direct_int {
            return false;
        }
        self.partial_agg_funcs
            .iter()
            .zip(self.final_agg_funcs.iter())
            .all(|(p_af, f_af)| {
                matches!(
                    (p_af.direct_first_row_col(), f_af.direct_first_row_col()),
                    (Some(p_col), Some(f_col)) if p_col.1 == f_col.1 && p_col.2 == f_col.2
                )
            })
    }

    /// Fast inline path for single-chunk `SELECT DISTINCT` / `GROUP BY` queries
    /// where the group key is a single direct string or integer column and every
    /// aggregate function is a direct `FirstRow` pass-through. Preserves exact
    /// SQL NULL collapsing and collation semantics without spawning workers,
    /// channels, `GoString` keys, or `Box<dyn Any>` partial results.
    pub(crate) fn try_exec_single_chunk_first_row(
        &self,
        first_chk: &Chunk,
        out_chk: &mut Chunk,
    ) -> Result<bool, ExecError> {
        use tidb_datatype::{EvalType, FieldTypeCode, RuntimeCollator};
        use tidb_executor_aggfuncs::agg_func::DirectFirstRowKind;
        use tidb_expr::expression::Expression;

        if self.group_by_items.len() != 1
            || self.partial_agg_funcs.len() != self.final_agg_funcs.len()
            || self.partial_agg_funcs.len() != out_chk.num_cols()
            || first_chk.sel().is_some()
            || first_chk.num_rows() > out_chk.capacity()
        {
            return Ok(false);
        }
        let Expression::Column(group_col) = &self.group_by_items[0] else {
            return Ok(false);
        };
        let Ok(group_col_idx) = usize::try_from(group_col.index) else {
            return Ok(false);
        };
        if group_col_idx >= first_chk.num_cols() {
            return Ok(false);
        }
        let Some(field_type) = self.group_by_items[0].static_type() else {
            return Ok(false);
        };
        let key_type = crate::group_key::group_key_type(field_type);
        let eval_type = key_type.eval_type();
        let col_code = field_type.code();
        let is_direct_string = eval_type == EvalType::String
            && matches!(
                col_code,
                FieldTypeCode::String
                    | FieldTypeCode::VarString
                    | FieldTypeCode::Varchar
                    | FieldTypeCode::Blob
                    | FieldTypeCode::TinyBlob
                    | FieldTypeCode::MediumBlob
                    | FieldTypeCode::LongBlob
            );
        let is_direct_int = eval_type == EvalType::Int
            && matches!(
                col_code,
                FieldTypeCode::Tiny
                    | FieldTypeCode::Short
                    | FieldTypeCode::Int24
                    | FieldTypeCode::Long
                    | FieldTypeCode::LongLong
                    | FieldTypeCode::Year
            );
        if !is_direct_string && !is_direct_int {
            return Ok(false);
        }

        let mut direct_cols: Vec<(usize, usize, DirectFirstRowKind)> =
            Vec::with_capacity(self.partial_agg_funcs.len());
        for (p_af, f_af) in self
            .partial_agg_funcs
            .iter()
            .zip(self.final_agg_funcs.iter())
        {
            let (Some(p_col), Some(f_col)) =
                (p_af.direct_first_row_col(), f_af.direct_first_row_col())
            else {
                return Ok(false);
            };
            if p_col.1 != f_col.1 || p_col.2 != f_col.2 || p_col.0 >= first_chk.num_cols() {
                return Ok(false);
            }
            direct_cols.push(p_col);
        }

        let num_rows = first_chk.num_rows();
        let cap = (num_rows.saturating_mul(2)).next_power_of_two().max(16);
        let mask = cap - 1;
        let mut selected: Vec<usize> = Vec::with_capacity(num_rows);
        let mut seen_null = false;

        let col_read = first_chk.column(group_col_idx);
        let has_nulls = col_read.null_count() > 0;

        if is_direct_string {
            let collator = key_type.runtime_collator();
            let borrowed_data = col_read.borrow_var_data();
            let mut table: Vec<(u64, u32)> = vec![(0, u32::MAX); cap];
            for row in 0..num_rows {
                if has_nulls && col_read.is_null(row) {
                    if !seen_null {
                        seen_null = true;
                        selected.push(row);
                    }
                    continue;
                }
                let cell_guard;
                let cell_bytes: &[u8] = if let Some(data) = borrowed_data {
                    col_read.slice_var_cell(data, row)
                } else {
                    cell_guard = col_read.get_bytes(row);
                    &cell_guard
                };
                let sort_key = collator.immutable_key(cell_bytes);
                let mut h: u64 = 0xcbf29ce484222325;
                for &b in sort_key.as_ref() {
                    h ^= u64::from(b);
                    h = h.wrapping_mul(0x100000001b3);
                }
                let mut slot = (h as usize) & mask;
                loop {
                    let (slot_h, slot_row) = table[slot];
                    if slot_row == u32::MAX {
                        table[slot] = (h, row as u32);
                        selected.push(row);
                        break;
                    }
                    if slot_h == h {
                        let existing_guard;
                        let existing_bytes: &[u8] = if let Some(data) = borrowed_data {
                            col_read.slice_var_cell(data, slot_row as usize)
                        } else {
                            existing_guard = col_read.get_bytes(slot_row as usize);
                            &existing_guard
                        };
                        let existing_key = collator.immutable_key(existing_bytes);
                        if existing_key.as_ref() == sort_key.as_ref() {
                            break;
                        }
                    }
                    slot = (slot + 1) & mask;
                }
            }
        } else {
            let mut table: Vec<(i64, u32)> = vec![(0, u32::MAX); cap];
            for row in 0..num_rows {
                if has_nulls && col_read.is_null(row) {
                    if !seen_null {
                        seen_null = true;
                        selected.push(row);
                    }
                    continue;
                }
                let val = col_read.get_int64(row);
                let h = (val as u64).wrapping_mul(0x9e3779b97f4a7c15);
                let mut slot = ((h ^ (h >> 32)) as usize) & mask;
                loop {
                    let (slot_val, slot_row) = table[slot];
                    if slot_row == u32::MAX {
                        table[slot] = (val, row as u32);
                        selected.push(row);
                        break;
                    }
                    if slot_val == val {
                        break;
                    }
                    slot = (slot + 1) & mask;
                }
            }
        }

        if direct_cols.len() == first_chk.num_cols()
            && direct_cols.iter().all(|&(in_col, out_ord, _)| in_col == out_ord)
        {
            out_chk.reserve_var_bytes_from(first_chk, selected.len());
        }
        for &(in_col, out_ord, kind) in &direct_cols {
            let src_col = first_chk.column(in_col);
            let src_has_nulls = src_col.null_count() > 0;
            match kind {
                DirectFirstRowKind::String => {
                    let borrowed = src_col.borrow_var_data();
                    if let Some(data) = borrowed {
                        for &row in &selected {
                            if src_has_nulls && src_col.is_null(row) {
                                out_chk.append_null(out_ord);
                            } else {
                                out_chk.append_bytes(out_ord, src_col.slice_var_cell(data, row));
                            }
                        }
                    } else {
                        for &row in &selected {
                            if src_has_nulls && src_col.is_null(row) {
                                out_chk.append_null(out_ord);
                            } else {
                                let bytes = src_col.get_bytes(row);
                                out_chk.append_bytes(out_ord, &bytes);
                            }
                        }
                    }
                }
                DirectFirstRowKind::Int => {
                    for &row in &selected {
                        if src_has_nulls && src_col.is_null(row) {
                            out_chk.append_null(out_ord);
                        } else {
                            out_chk.append_int64(out_ord, src_col.get_int64(row));
                        }
                    }
                }
            }
        }
        Ok(true)
    }

    /// Marks whether this executor runs inside `EXPLAIN ANALYZE`, where Go
    /// reports exact parallel worker memory/disk trackers rather than taking
    /// the single-chunk inline fast path.
    #[must_use]
    pub fn with_in_explain_analyze(mut self, enabled: bool) -> Self {
        self.in_explain_analyze = enabled;
        self
    }

    fn can_exec_single_chunk_general(&self) -> bool {
        !self.in_explain_analyze
            && !self.in_spill_mode.load(SeqCst)
            && !self.partial_agg_funcs.is_empty()
            && self.partial_agg_funcs.len() == self.final_agg_funcs.len()
    }

    /// Small-input inline fast path for general (ungrouped or small grouped)
    /// HashAgg. Avoids spawning fetcher + partial + final worker-pool lanes and
    /// bounded MPMC channels when the entire child output is small (even when
    /// split across a few chunks, e.g. `UnionScan` returning mem-buffer and
    /// snapshot chunks on TPC-C DELIVERY `SELECT SUM(ol_amount)` or STOCK_LEVEL
    /// `COUNT(DISTINCT s_i_id)`).
    fn try_exec_small_general(
        &mut self,
        chunks: &[Chunk],
        out_chk: &mut Chunk,
    ) -> Result<bool, ExecError> {
        if self.in_explain_analyze
            || self.in_spill_mode.load(SeqCst)
            || self.partial_agg_funcs.is_empty()
            || self.partial_agg_funcs.len() != self.final_agg_funcs.len()
            || self.final_agg_funcs.len() != out_chk.num_cols()
            || chunks.is_empty()
        {
            return Ok(false);
        }
        let total_mem: i64 = chunks.iter().map(Chunk::memory_usage).sum();
        let limit = self.memory.session_tracker().get_bytes_limit();
        if limit > 0
            && self.memory.session_tracker().bytes_consumed() + total_mem * 4 >= limit
        {
            return Ok(false);
        }
        if self.group_by_items.is_empty() {
            let mut partial_results = Vec::with_capacity(self.partial_agg_funcs.len());
            let mut mem_delta: i64 = 0;
            for af in self.partial_agg_funcs.iter() {
                let (pr, delta) = af.alloc_partial_result();
                partial_results.push(pr);
                mem_delta += delta;
            }
            let mut rows_buf: Vec<tidb_chunk::row::Row<'_>> = Vec::new();
            for chunk in chunks {
                let num_rows = chunk.num_rows();
                rows_buf.clear();
                rows_buf.reserve(num_rows);
                for i in 0..num_rows {
                    rows_buf.push(chunk.get_row(i));
                }
                for (af, pr) in self.partial_agg_funcs.iter().zip(partial_results.iter_mut()) {
                    mem_delta += af.update_partial_result(&*self.ctx, &rows_buf, pr)?;
                }
            }
            if self.track_aggregate_memory_usage && mem_delta != 0 {
                self.mem_tracker.consume(mem_delta)?;
            }
            for (faf, p_pr) in self.final_agg_funcs.iter().zip(partial_results.iter_mut()) {
                let (mut f_pr, _) = faf.alloc_partial_result();
                faf.merge_partial_result(&*self.ctx, p_pr, &mut f_pr)?;
                faf.append_final_result_2_chunk(&*self.ctx, &mut f_pr, out_chk)?;
            }
            if self.track_aggregate_memory_usage && mem_delta != 0 {
                let _ = self.mem_tracker.consume(-mem_delta);
            }
            tidb_failpoint::eval(
                "github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic",
            );
            self.memory.check().map_err(ExecError::from)?;
            return Ok(true);
        }
        let mut rows_buf: Vec<tidb_chunk::row::Row<'_>> = Vec::with_capacity(16);
        let mut key_bufs: Vec<GroupKeys> = Vec::new();
        let groups: Vec<Vec<(usize, usize)>> = if chunks.len() == 1 {
            let first_chk = &chunks[0];
            let num_rows = first_chk.num_rows();
            get_group_key(
                &*self.ctx,
                first_chk,
                &mut self.group_key_buffer,
                &self.group_by_items,
            )?;
            let mut group_indices: std::collections::HashMap<&[u8], usize> =
                std::collections::HashMap::with_capacity(num_rows.min(64));
            let mut groups: Vec<Vec<(usize, usize)>> = Vec::with_capacity(num_rows.min(64));
            for row_idx in 0..num_rows {
                let key = self.group_key_buffer.key(row_idx);
                if let Some(&gid) = group_indices.get(key) {
                    groups[gid].push((0, row_idx));
                } else {
                    if groups.len() >= out_chk.capacity() {
                        return Ok(false);
                    }
                    let gid = groups.len();
                    group_indices.insert(key, gid);
                    groups.push(vec![(0, row_idx)]);
                }
            }
            groups
        } else {
            key_bufs.reserve(chunks.len());
            let mut total_rows = 0usize;
            for chunk in chunks {
                total_rows += chunk.num_rows();
                let mut kb = GroupKeys::new();
                get_group_key(&*self.ctx, chunk, &mut kb, &self.group_by_items)?;
                key_bufs.push(kb);
            }
            let mut group_indices: std::collections::HashMap<&[u8], usize> =
                std::collections::HashMap::with_capacity(total_rows.min(256));
            let mut groups: Vec<Vec<(usize, usize)>> = Vec::with_capacity(total_rows.min(256));
            for (ci, kb) in key_bufs.iter().enumerate() {
                let num_rows = chunks[ci].num_rows();
                for row_idx in 0..num_rows {
                    let key = kb.key(row_idx);
                    if let Some(&gid) = group_indices.get(key) {
                        groups[gid].push((ci, row_idx));
                    } else {
                        if groups.len() >= out_chk.capacity() {
                            return Ok(false);
                        }
                        let gid = groups.len();
                        group_indices.insert(key, gid);
                        groups.push(vec![(ci, row_idx)]);
                    }
                }
            }
            groups
        };
        for group in &groups {
            rows_buf.clear();
            for &(ci, row_idx) in group {
                rows_buf.push(chunks[ci].get_row(row_idx));
            }
            let mut mem_delta: i64 = 0;
            for (af, faf) in self
                .partial_agg_funcs
                .iter()
                .zip(self.final_agg_funcs.iter())
            {
                let (mut p_pr, d1) = af.alloc_partial_result();
                let (mut f_pr, d2) = faf.alloc_partial_result();
                mem_delta += d1 + d2;
                mem_delta += af.update_partial_result(&*self.ctx, &rows_buf, &mut p_pr)?;
                mem_delta += faf.merge_partial_result(&*self.ctx, &mut p_pr, &mut f_pr)?;
                faf.append_final_result_2_chunk(&*self.ctx, &mut f_pr, out_chk)?;
            }
            if self.track_aggregate_memory_usage && mem_delta != 0 {
                self.mem_tracker.consume(mem_delta)?;
                let _ = self.mem_tracker.consume(-mem_delta);
            }
        }
        tidb_failpoint::eval(
            "github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic",
        );
        self.memory.check().map_err(ExecError::from)?;
        Ok(true)
    }

    /// Go `parallelExec`.
    fn parallel_exec(&mut self, chk: &mut Chunk) -> Result<(), ExecError> {
        let mut injected = Ok(());
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/executor/aggregate/parallelHashAggError",
            |value| {
                if value.bool() {
                    injected = Err(ExecError::internal("HashAggExec.parallelExec error"));
                }
            },
        );
        injected?;
        if !self.prepared {
            self.prepared = true;
            if !self.parallel_exec_valid {
                let mut first_chk = self.meta.new_chunk_with_capacity(
                    &self.child_field_types,
                    self.meta.init_cap(),
                    self.meta.max_chunk_size(),
                );
                self.stmt_child().next(&mut first_chk)?;
                if first_chk.num_rows() == 0 {
                    self.executed = true;
                    self.is_child_return_empty = true;
                    if self.runtime_stats.is_some() {
                        self.stats = Some(Arc::new(HashAggRuntimeStats::new(
                            self.partial_concurrency,
                            self.final_concurrency,
                        )));
                    }
                    if let Some(default_val) = &self.default_val {
                        chk.append_row(default_val.get_row(0));
                    }
                    return Ok(());
                }
                let mut second_chk = Chunk::new(
                    &self.child_field_types,
                    1,
                    self.meta.max_chunk_size(),
                );
                self.stmt_child().next(&mut second_chk)?;
                if second_chk.num_rows() == 0 {
                    self.mem_tracker.consume(first_chk.memory_usage())?;
                    if self.try_exec_single_chunk_first_row(&first_chk, chk)? {
                        self.is_child_return_empty = false;
                        self.executed = true;
                        if self.runtime_stats.is_some() {
                            self.stats = Some(Arc::new(HashAggRuntimeStats::new(self.partial_concurrency, self.final_concurrency)));
                        }
                        return Ok(());
                    }
                    let single = std::slice::from_ref(&first_chk);
                    if self.try_exec_small_general(single, chk)? {
                        self.is_child_return_empty = false;
                        self.executed = true;
                        if self.runtime_stats.is_some() {
                            self.stats = Some(Arc::new(HashAggRuntimeStats::new(
                                self.partial_concurrency,
                                self.final_concurrency,
                            )));
                        }
                        return Ok(());
                    }
                    self.mem_tracker.consume(-first_chk.memory_usage())?;
                    self.init_for_parallel_exec()?;
                    self.prepare_4_parallel_exec_with_prefetched(vec![first_chk]);
                } else if self.can_exec_single_chunk_general() {
                    const MAX_INLINE_CHUNKS: usize = 16;
                    const MAX_INLINE_ROWS: usize = 2048;
                    let mut total_rows = first_chk.num_rows() + second_chk.num_rows();
                    let mut prefetched = Vec::with_capacity(4);
                    prefetched.push(first_chk);
                    prefetched.push(second_chk);
                    let mut drained = false;
                    while prefetched.len() < MAX_INLINE_CHUNKS && total_rows <= MAX_INLINE_ROWS {
                        let mut next_chk = Chunk::new(
                            &self.child_field_types,
                            self.meta.init_cap().min(64),
                            self.meta.max_chunk_size(),
                        );
                        self.stmt_child().next(&mut next_chk)?;
                        if next_chk.num_rows() == 0 {
                            drained = true;
                            break;
                        }
                        total_rows += next_chk.num_rows();
                        prefetched.push(next_chk);
                    }
                    if drained {
                        let total_mem: i64 = prefetched.iter().map(Chunk::memory_usage).sum();
                        self.mem_tracker.consume(total_mem)?;
                        if self.try_exec_small_general(&prefetched, chk)? {
                            self.is_child_return_empty = false;
                            self.executed = true;
                            if self.runtime_stats.is_some() {
                                self.stats = Some(Arc::new(HashAggRuntimeStats::new(
                                    self.partial_concurrency,
                                    self.final_concurrency,
                                )));
                            }
                            return Ok(());
                        }
                        self.mem_tracker.consume(-total_mem)?;
                    }
                    prefetched.reverse();
                    self.init_for_parallel_exec()?;
                    self.prepare_4_parallel_exec_with_prefetched(prefetched);
                } else {
                    self.init_for_parallel_exec()?;
                    self.prepare_4_parallel_exec_with_prefetched(vec![second_chk, first_chk]);
                }
            } else {
                self.prepare_4_parallel_exec();
            }
        }
        if self.executed {
            return Ok(());
        }
        let final_output_ch = self.parallel.as_ref().expect("the parallel path is open").final_output_ch.clone();
        loop {
            let Ok(result) = final_output_ch.recv() else {
                self.executed = true;
                if self.is_child_return_empty {
                    if let Some(default_val) = &self.default_val {
                        chk.append_row(default_val.get_row(0));
                    }
                }
                return Ok(());
            };
            if let Some(error) = result.err {
                // A worker's kill panic carries the kill error's text; the
                // statement's killer holds the error itself.
                return Err(self.memory.check().err().map_or(error, ExecError::from));
            }
            let mut result_chk = result.chk.expect("a final result carries a chunk");
            chk.swap_columns(&mut result_chk);
            result_chk.reset();
            // So that the chunk is reused.
            if let Some(give_back_ch) = result.give_back_ch {
                let _ = give_back_ch.send(result_chk);
            }
            if chk.num_rows() > 0 {
                self.is_child_return_empty = false;
                return Ok(());
            }
        }
    }

    /// Go `unparallelExec`.
    fn unparallel_exec(&mut self, chk: &mut Chunk) -> Result<(), ExecError> {
        chk.reset();
        loop {
            if self.prepared {
                // Return the groups in first-seen order, not the set's.
                while self.cursor_4_group_key < self.group_keys.len() {
                    let group_key = self.group_keys[self.cursor_4_group_key].clone();
                    self.get_partial_results(&group_key)?;
                    if self.partial_agg_funcs.is_empty() {
                        chk.set_num_virtual_rows(chk.num_rows() + 1);
                    }
                    let partial_results = self.partial_result_map.get_mut(&group_key).expect("the group's results exist");
                    for (af, partial_result) in self.partial_agg_funcs.iter().zip(partial_results.iter_mut()) {
                        af.append_final_result_2_chunk(&*self.ctx, partial_result, chk)?;
                    }
                    self.cursor_4_group_key += 1;
                    if chk.is_full() {
                        return Ok(());
                    }
                }
                self.reset_spill_mode();
            }
            if self.executed {
                return Ok(());
            }
            self.execute()?;
            if self.group_set.is_empty() && self.group_by_items.is_empty() {
                // No group by and no data: one empty group (`select
                // count(c) from t` answers [0]).
                self.mem_tracker.consume(self.group_set.insert(GoString::default()))?;
                self.group_keys.push(GoString::default());
            }
            self.prepared = true;
        }
    }

    /// Go `resetSpillMode`.
    fn reset_spill_mode(&mut self) {
        self.cursor_4_group_key = 0;
        self.group_keys.clear();
        let (group_set, set_size) = StringSetWithMemoryUsage::new(std::iter::empty::<GoString>());
        self.group_set = group_set;
        self.partial_result_map = new_agg_partial_result_mapper();
        self.prepared = false;
        let num_chunks = self.data_in_disk.as_ref().map_or(0, DataInDiskByChunks::num_chunks);
        // No data spills again: every row is processed.
        self.executed = self.num_of_spilled_chks == num_chunks;
        self.num_of_spilled_chks = num_chunks;
        let _ = self.mem_tracker.replace_bytes_used(set_size);
        self.in_spill_mode.store(false, SeqCst);
    }

    /// Go `execute`: fetches the child's chunks and updates each group's
    /// partial results.
    fn execute(&mut self) -> Result<(), ExecError> {
        let result = self.execute_rounds();
        if result.is_ok() && self.tmp_chk_for_spill.num_rows() > 0 {
            if let Some(data_in_disk) = self.data_in_disk.as_mut() {
                data_in_disk.add(&self.tmp_chk_for_spill).map_err(|error| ExecError::internal(error.to_string()))?;
            }
            self.tmp_chk_for_spill.reset();
        }
        result
    }

    fn execute_rounds(&mut self) -> Result<(), ExecError> {
        loop {
            let m_size = self.child_result.memory_usage();
            self.get_next_chunk()?;
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic");
            self.mem_tracker.consume(self.child_result.memory_usage() - m_size)?;

            let mut injected = Ok(());
            tidb_failpoint::inject(
                "github.com/pingcap/tidb/pkg/executor/aggregate/unparallelHashAggError",
                |value| {
                    if value.bool() {
                        injected = Err(ExecError::internal("HashAggExec.unparallelExec error"));
                    }
                },
            );
            injected?;

            // No more data.
            if self.child_result.num_rows() == 0 {
                return Ok(());
            }
            get_group_key(&*self.ctx, &self.child_result, &mut self.group_key_buffer, &self.group_by_items)?;

            let mut all_mem_delta = 0;
            let num_rows = self.child_result.num_rows();
            let mut sel = Vec::with_capacity(num_rows);
            for j in 0..num_rows {
                // A copy: the key buffer is reused.
                let group_key = GoString::from(self.group_key_buffer.key(j).to_vec());
                if !self.group_set.contains(&group_key) {
                    if self.in_spill_mode.load(SeqCst) && !self.group_set.is_empty() {
                        sel.push(j);
                        continue;
                    }
                    all_mem_delta += self.group_set.insert(group_key.clone());
                    self.group_keys.push(group_key.clone());
                }
                self.get_partial_results(&group_key)?;
                let rows = [self.child_result.get_row(j)];
                let partial_results = self.partial_result_map.get_mut(&group_key).expect("the group's results exist");
                for (af, partial_result) in self.partial_agg_funcs.iter().zip(partial_results.iter_mut()) {
                    all_mem_delta += af.update_partial_result(&*self.ctx, &rows, partial_result)?;
                }
            }

            // Spill the unprocessed rows.
            if !sel.is_empty() {
                let is_full_chk = sel.len() == num_rows;
                self.child_result.set_sel(Some(sel));
                self.spill_unprocessed_data(is_full_chk)?;
            }
            tidb_failpoint::eval(
                "github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic",
            );
            self.mem_tracker.consume(all_mem_delta)?;
        }
    }

    /// Go `spillUnprocessedData`.
    fn spill_unprocessed_data(&mut self, is_full_chk: bool) -> Result<(), ExecError> {
        let data_in_disk = self.data_in_disk.as_mut().expect("a spilling aggregation has its disk");
        let to_exec = |error: tidb_chunk::chunk_in_disk::DiskError| ExecError::internal(error.to_string());
        if is_full_chk {
            return data_in_disk.add(&self.child_result).map_err(to_exec);
        }
        for i in 0..self.child_result.num_rows() {
            self.tmp_chk_for_spill.append_row(self.child_result.get_row(i));
            if self.tmp_chk_for_spill.is_full() {
                data_in_disk.add(&self.tmp_chk_for_spill).map_err(to_exec)?;
                self.tmp_chk_for_spill.reset();
            }
        }
        Ok(())
    }

    /// Go `getNextChunk`: the child's next chunk, then each spilled one.
    fn get_next_chunk(&mut self) -> Result<(), ExecError> {
        self.child_result.reset();
        if !self.is_child_drained {
            self.child.as_mut().expect("the serial path owns its child").next(&mut self.child_result)?;
            if self.child_result.num_rows() != 0 {
                return Ok(());
            }
            self.is_child_drained = true;
        }
        if self.offset_of_spilled_chks < self.num_of_spilled_chks {
            let data_in_disk = self.data_in_disk.as_mut().expect("spilled chunks are on disk");
            self.child_result = data_in_disk.get_chunk(self.offset_of_spilled_chks).map_err(|error| ExecError::internal(error.to_string()))?;
            self.offset_of_spilled_chks += 1;
        }
        Ok(())
    }

    /// Go `getPartialResults`: the group's partial results, allocated the
    /// first time the group appears.
    fn get_partial_results(&mut self, group_key: &GoString) -> Result<(), ExecError> {
        if self.partial_result_map.contains_key(group_key) {
            return Ok(());
        }
        let mut all_mem_delta = 0;
        let mut partial_results: Vec<PartialResult> = Vec::with_capacity(self.partial_agg_funcs.len());
        for af in self.partial_agg_funcs.iter() {
            let (partial_result, mem_delta) = af.alloc_partial_result();
            partial_results.push(partial_result);
            all_mem_delta += mem_delta;
        }
        let delta_bytes = self.partial_result_map.set(group_key.clone(), partial_results);
        all_mem_delta += group_key.len() as i64;
        if delta_bytes > 0 {
            self.mem_tracker.consume(delta_bytes)?;
        }
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic");
        self.mem_tracker.consume(all_mem_delta)?;
        Ok(())
    }
}

impl<C: Columns + Send + Sync + 'static> Executor for HashAggExec<C> {
    fn agg_tree_input_empty(&self) -> bool {
        self.is_child_return_empty
    }

    fn open(&mut self) -> Result<(), ExecError> {
        let mut injected = Ok(());
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/aggregate/mockHashAggExecBaseExecutorOpenReturnedError", |value| {
            if value.as_bool() == Some(true) {
                injected = Err(ExecError::internal("mock HashAggExec.baseExecutor.Open returned error"));
            }
        });
        injected?;
        self.stmt_child().open()?;
        self.open_self()
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        if self.is_unparallel_exec {
            return self.unparallel_exec(req);
        }
        self.parallel_exec(req)
    }

    fn close(&mut self) -> Result<(), ExecError> {
        if let (Some((source, plan_id)), Some(stats)) = (&self.runtime_stats, self.stats.take()) {
            source.register_stats(*plan_id, Box::new(stats.snapshot()));
        }
        if self.is_unparallel_exec {
            self.group_set = StringSetWithMemoryUsage::new(std::iter::empty::<GoString>()).0;
            self.partial_result_map = new_agg_partial_result_mapper();
            self.group_keys.clear();
            self.mem_tracker.replace_bytes_used(0)?;
            if let Some(data_in_disk) = self.data_in_disk.as_mut() {
                data_in_disk.close();
            }
            if let Some(action) = self.spill_action.take() {
                action.set_finished();
            }
            self.data_in_disk = None;
        } else if !self.parallel_exec_valid {
            self.executed = false;
            self.mem_tracker.replace_bytes_used(0)?;
        } else if self.parallel_exec_valid {
            if let Some(mut parallel) = self.parallel.take() {
                // Go `close(e.finishCh)`, then `channel.Clear(e.finalOutputCh)`,
                // which returns once the fetcher and every worker have ended
                // and `waitAllWorkersAndCloseFinalOutputCh` closed it.
                parallel.pending = None;
                parallel.finish_ch = None;
                while parallel.final_output_ch.recv().is_ok() {}
                if let Some(child_back) = parallel.child_back.take() {
                    self.child = Some(child_back.recv().expect("the fetcher gives the child back when it ends"));
                }
            }
            self.executed = false;
            self.mem_tracker.replace_bytes_used(0)?;
            self.parallel_exec_valid = false;
            if let Some(action) = self.parallel_agg_spill_action.take() {
                action.set_finished();
                if let Some(spill_helper) = self.spill_helper.take() {
                    spill_helper.close();
                }
            }
        }
        let result = self.stmt_child().close();
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/executor/aggregate/injectHashAggClosePanic",
            |value| {
                if value.bool() && self.memory.session_tracker().session_id.load(SeqCst) != 0 {
                    panic!("test");
                }
            },
        );
        result
    }

    fn schema(&self) -> &Schema {
        self.meta.schema()
    }

    fn ret_field_types(&self) -> &[FieldType] {
        self.meta.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.meta.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.meta.max_chunk_size()
    }

    fn new_chunk(&self) -> Chunk {
        self.meta.new_chunk()
    }
}

#[cfg(test)]
mod finalization_error_tests {
    use super::{HashAggExec, HashAggExecBuild};
    use tidb_chunk::chunk::Chunk;
    use tidb_datatype::{Datum, FieldType, FieldTypeCode};
    use tidb_driver_error::ExecError;
    use tidb_executor_aggfuncs::agg_func::{AggFunc, AggFuncUpdateContext, PartialResult};
    use tidb_executor_internal_exec::{Executor, ExecutorMeta};
    use tidb_expr::expression::Expression;
    use tidb_expr::schema::Schema;
    use tidb_exprctx::NoColumns;

    /// Go `finalizationErrorAggFunc`: the wrapped function, failing in
    /// `AppendFinalResult2Chunk`.
    struct FinalizationErrorAggFunc(Box<dyn AggFunc>);

    impl AggFunc for FinalizationErrorAggFunc {
        fn alloc_partial_result(&self) -> (PartialResult, i64) {
            self.0.alloc_partial_result()
        }
        fn reset_partial_result(&self, pr: &mut PartialResult) {
            self.0.reset_partial_result(pr);
        }
        fn update_partial_result(
            &self,
            sctx: &AggFuncUpdateContext,
            rows_in_group: &[tidb_chunk::row::Row<'_>],
            pr: &mut PartialResult,
        ) -> Result<i64, ExecError> {
            self.0.update_partial_result(sctx, rows_in_group, pr)
        }
        fn merge_partial_result(
            &self,
            sctx: &AggFuncUpdateContext,
            src: &mut PartialResult,
            dst: &mut PartialResult,
        ) -> Result<i64, ExecError> {
            self.0.merge_partial_result(sctx, src, dst)
        }
        fn append_final_result_2_chunk(
            &self,
            _sctx: &AggFuncUpdateContext,
            _pr: &mut PartialResult,
            _chk: &mut Chunk,
        ) -> Result<(), ExecError> {
            Err(ExecError::internal("finalization failed"))
        }
    }

    /// One chunk of `key` values, then the end.
    struct Rows {
        meta: ExecutorMeta,
        rows: Option<Vec<i64>>,
    }

    impl Executor for Rows {
        fn open(&mut self) -> Result<(), ExecError> {
            Ok(())
        }
        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            req.reset();
            for key in self.rows.take().unwrap_or_default() {
                req.append_datum(0, &Datum::Int(key));
            }
            Ok(())
        }
        fn close(&mut self) -> Result<(), ExecError> {
            Ok(())
        }
        fn schema(&self) -> &Schema {
            self.meta.schema()
        }
        fn ret_field_types(&self) -> &[FieldType] {
            self.meta.ret_field_types()
        }
        fn init_cap(&self) -> usize {
            self.meta.init_cap()
        }
        fn max_chunk_size(&self) -> usize {
            self.meta.max_chunk_size()
        }
        fn new_chunk(&self) -> Chunk {
            self.meta.new_chunk()
        }
    }

    fn meta(fields: &[FieldType]) -> ExecutorMeta {
        let schema = Schema::new(
            fields
                .iter()
                .enumerate()
                .map(|(index, field)| tidb_expr::column::Column::new(index as i64, field.clone()))
                .collect(),
        );
        ExecutorMeta::new(schema, 0, 32, 32)
    }

    /// Go `Tracker.Consume` panics with the kill a quota's cancel action
    /// raised, and the unparallel HashAgg's `Next` unwinds with it: the
    /// aggregation's own consumption reports 8175, over a child that never
    /// checks the killer.
    #[test]
    fn an_unparallel_hash_agg_stops_at_the_consumption_that_meets_the_kill() {
        let key_type = FieldType::new(FieldTypeCode::LongLong);
        let key = Expression::Column(tidb_expr::column::Column::new(0, key_type.clone()));
        let desc = tidb_expression_aggregation::AggFuncDesc::new(&NoColumns, "count", vec![key.clone()], false).unwrap();
        let partial_agg_funcs = vec![tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &desc, 0).unwrap()];
        let child = Rows { meta: meta(&[key_type.clone()]), rows: Some((0..1000).collect()) };
        let memory = tidb_variable::mem_quota::StatementMemory::new(2048, tidb_vardef::OomAction::Cancel, 7);
        let mut exec = HashAggExec::new(
            meta(&[FieldType::new(FieldTypeCode::LongLong)]),
            Box::new(child),
            NoColumns,
            memory,
            HashAggExecBuild {
                partial_agg_funcs,
                final_agg_funcs: Vec::new(),
                group_by_items: vec![key],
                default_val: None,
                is_unparallel_exec: true,
                has_distinct: false,
                partial_concurrency: 1,
                final_concurrency: 1,
                track_aggregate_memory_usage: true,
                enable_parallel_hashagg_spill: false,
            },
        );
        exec.open().unwrap();
        let mut chunk = exec.new_chunk();
        let error = exec.next(&mut chunk).expect_err("the kill reaches Next");
        assert!(matches!(error, ExecError::MemoryExceedForQuery { conn_id: 7 }), "{error:?}");
        exec.close().unwrap();
    }

    /// Go master `TestHashAggFinalizationErrorPropagation` (65cf2f0a62d,
    /// the unspilled case): a parallel HashAgg whose second final function
    /// fails after the first appended its column answers that error with
    /// no rows, rather than logging it and returning a short row.
    #[test]
    fn test_hash_agg_finalization_error_propagation() {
        let key_type = FieldType::new(FieldTypeCode::LongLong);
        let key = Expression::Column(tidb_expr::column::Column::new(0, key_type.clone()));
        let mut partial_agg_funcs = Vec::new();
        let mut final_agg_funcs: Vec<Box<dyn AggFunc>> = Vec::new();
        for (i, name) in ["count", "count"].iter().enumerate() {
            let desc = tidb_expression_aggregation::AggFuncDesc::new(&NoColumns, name, vec![key.clone()], false).unwrap();
            let (partial_desc, final_desc) = desc.split(&[i]);
            partial_agg_funcs.push(tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &partial_desc, i).unwrap());
            let final_func = tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &final_desc, i).unwrap();
            final_agg_funcs.push(if i == 1 { Box::new(FinalizationErrorAggFunc(final_func)) } else { final_func });
        }
        let child = Rows { meta: meta(&[key_type.clone()]), rows: Some((0..100).map(|row| row % 10).collect()) };
        let out_type = FieldType::new(FieldTypeCode::LongLong);
        let mut exec = HashAggExec::new(
            meta(&[out_type.clone(), out_type]),
            Box::new(child),
            NoColumns,
            tidb_variable::mem_quota::StatementMemory::default(),
            HashAggExecBuild {
                partial_agg_funcs,
                final_agg_funcs,
                group_by_items: vec![key],
                default_val: None,
                is_unparallel_exec: false,
                has_distinct: false,
                partial_concurrency: 2,
                final_concurrency: 2,
                track_aggregate_memory_usage: true,
                enable_parallel_hashagg_spill: true,
            },
        );
        exec.open().unwrap();
        let mut chunk = exec.new_chunk();
        let error = exec.next(&mut chunk).expect_err("the finalization error reaches Next");
        assert!(matches!(&error, ExecError::Internal(message) if message == "finalization failed"), "{error:?}");
        assert_eq!(chunk.num_rows(), 0);
        exec.close().unwrap();
    }

    /// Go `generateData`'s shape: `row_num` rows over `ndv` random keys,
    /// each with a random value, in chunks of `chunk_size`.
    struct KeyValueRows {
        meta: ExecutorMeta,
        rows: Vec<(i64, i64)>,
        emitted: usize,
    }

    impl KeyValueRows {
        fn generate(row_num: usize, ndv: i32, chunk_size: usize) -> Self {
            let rows = (0..row_num)
                .map(|_| {
                    (
                        i64::from(tidb_go_rand::int31n(ndv)),
                        i64::from(tidb_go_rand::int31n(10_000_000)),
                    )
                })
                .collect();
            let key_type = FieldType::new(FieldTypeCode::LongLong);
            let schema = Schema::new(
                (0..2)
                    .map(|index| tidb_expr::column::Column::new(index, key_type.clone()))
                    .collect(),
            );
            Self {
                meta: ExecutorMeta::new(schema, 0, chunk_size, chunk_size),
                rows,
                emitted: 0,
            }
        }

        fn rewound(&self) -> Self {
            Self {
                meta: self.meta.clone(),
                rows: self.rows.clone(),
                emitted: 0,
            }
        }
    }

    impl Executor for KeyValueRows {
        fn open(&mut self) -> Result<(), ExecError> {
            self.emitted = 0;
            Ok(())
        }
        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            req.reset();
            let end = (self.emitted + self.meta.max_chunk_size()).min(self.rows.len());
            for &(key, value) in &self.rows[self.emitted..end] {
                req.append_datum(0, &Datum::Int(key));
                req.append_datum(1, &Datum::Int(value));
            }
            self.emitted = end;
            Ok(())
        }
        fn close(&mut self) -> Result<(), ExecError> {
            Ok(())
        }
        fn schema(&self) -> &Schema {
            self.meta.schema()
        }
        fn ret_field_types(&self) -> &[FieldType] {
            self.meta.ret_field_types()
        }
        fn init_cap(&self) -> usize {
            self.meta.init_cap()
        }
        fn max_chunk_size(&self) -> usize {
            self.meta.max_chunk_size()
        }
        fn new_chunk(&self) -> Chunk {
            self.meta.new_chunk()
        }
    }

    fn spill_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("tidb_rust_agg_spill_test_{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("scratch temp dir");
        dir
    }

    fn spill_memory(
        dir: &std::path::Path,
        hard_limit: i64,
    ) -> tidb_variable::mem_quota::StatementMemory {
        let storage = std::sync::Arc::new(
            tidb_spill_storage::SpillStorage::open(tidb_spill_storage::SpillStorageSpec {
                path: dir.to_owned(),
                quota_bytes: -1,
                encryption: tidb_spill_storage::SpillEncryptionMethod::Plaintext,
            })
            .expect("test spill storage"),
        );
        tidb_variable::mem_quota::StatementMemory::new(hard_limit, tidb_vardef::OomAction::Log, 0)
            .with_spill_storage(storage)
    }

    /// Go `buildHashAggExecutor`, with `sum(col1)` and `count(col1)` grouped
    /// by `col0`: a parallel HashAgg with five partial and five final
    /// workers that may spill.
    fn build_hash_agg_executor(
        child: KeyValueRows,
        memory: tidb_variable::mem_quota::StatementMemory,
    ) -> HashAggExec<NoColumns> {
        let int_type = FieldType::new(FieldTypeCode::LongLong);
        let key = Expression::Column(tidb_expr::column::Column::new(0, int_type.clone()));
        let mut value_column = tidb_expr::column::Column::new(1, int_type.clone());
        value_column.index = 1;
        let value = Expression::Column(value_column);
        let mut partial_agg_funcs = Vec::new();
        let mut final_agg_funcs = Vec::new();
        let mut out_types = Vec::new();
        for (i, name) in ["sum", "count"].iter().enumerate() {
            let desc = tidb_expression_aggregation::AggFuncDesc::new(
                &NoColumns,
                name,
                vec![value.clone()],
                false,
            )
            .unwrap();
            out_types.push(desc.base.ret_type.clone());
            let (partial_desc, final_desc) = desc.split(&[i]);
            partial_agg_funcs.push(
                tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &partial_desc, i).unwrap(),
            );
            final_agg_funcs.push(
                tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &final_desc, i).unwrap(),
            );
        }
        HashAggExec::new(
            meta(&out_types),
            Box::new(child),
            NoColumns,
            memory,
            HashAggExecBuild {
                partial_agg_funcs,
                final_agg_funcs,
                group_by_items: vec![key],
                default_val: None,
                is_unparallel_exec: false,
                has_distinct: false,
                partial_concurrency: 5,
                final_concurrency: 5,
                track_aggregate_memory_usage: true,
                enable_parallel_hashagg_spill: true,
            },
        )
    }

    fn spill_files_in(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir)
            .map(|entries| entries.count())
            .unwrap_or(0)
    }

    /// Go `TestGetCorrectResult`: a parallel HashAgg that spills, with some
    /// partial workers slowed, answers every group's sum and count.
    #[test]
    fn test_get_correct_result() {
        let dir = spill_dir("TestGetCorrectResult");
        let source = KeyValueRows::generate(100_000, 50_000, 256);
        let mut expected: std::collections::BTreeMap<i64, (i64, i64)> =
            std::collections::BTreeMap::new();
        for &(key, value) in &source.rows {
            let entry = expected.entry(key).or_default();
            entry.0 += value;
            entry.1 += 1;
        }

        let _slow = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/aggregate/slowSomePartialWorkers",
            "return(true)",
        );
        for _ in 0..2 {
            let mut exec = build_hash_agg_executor(source.rewound(), spill_memory(&dir, 6_000_000));
            exec.open().unwrap();
            let mut got: Vec<(String, i64)> = Vec::new();
            loop {
                let mut chunk = exec.new_chunk();
                exec.next(&mut chunk).unwrap();
                if chunk.num_rows() == 0 {
                    break;
                }
                for row in 0..chunk.num_rows() {
                    let row = chunk.get_row(row);
                    let sum = String::from_utf8(row.get_my_decimal(0).to_string_bytes()).unwrap();
                    got.push((sum, row.get_int64(1)));
                }
            }
            // Go `IsSpillTriggeredForTest`, read before `Close` releases the
            // spill helper.
            assert!(exec
                .spill_helper
                .as_ref()
                .is_some_and(|helper| !helper.is_spilled_chunks_io_empty()));
            exec.close().unwrap();
            let mut got_counts: Vec<i64> = got.iter().map(|(_, count)| *count).collect();
            let mut want_counts: Vec<i64> = expected.values().map(|(_, count)| *count).collect();
            got_counts.sort_unstable();
            want_counts.sort_unstable();
            assert_eq!(got_counts, want_counts);
            let mut got_sums: Vec<String> = got.into_iter().map(|(sum, _)| sum).collect();
            let mut want_sums: Vec<String> = expected
                .values()
                .map(|(sum, _)| {
                    String::from_utf8(tidb_datatype::MyDecimal::from_int(*sum).to_string_bytes())
                        .unwrap()
                })
                .collect();
            got_sums.sort_unstable();
            want_sums.sort_unstable();
            assert_eq!(got_sums, want_sums);
        }
        assert_eq!(spill_files_in(&dir), 0, "util.CheckNoLeakFiles");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Go `TestRandomFail` / `randomFailTest`: injected panics, errors and
    /// spill-file read failures end each run with an error or the full
    /// result, never a hang, and `Close` always succeeds and leaves no file.
    #[test]
    fn test_random_fail() {
        let dir = spill_dir("TestRandomFail");
        let _intest = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/aggregate/enableAggSpillIntest",
            "return(true)",
        );
        let _disk = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/util/chunk/ChunkInDiskError",
            "return(true)",
        );
        let row_num = 100_000 + tidb_go_rand::int31n(100_000) as usize;
        let ndv = 50_000 + tidb_go_rand::int31n(50_000);
        let source = KeyValueRows::generate(row_num, ndv, 32);
        for _ in 0..10 {
            let mut exec = build_hash_agg_executor(source.rewound(), spill_memory(&dir, 5_000_000));
            exec.open().unwrap();
            loop {
                let mut chunk = exec.new_chunk();
                match exec.next(&mut chunk) {
                    Ok(()) if chunk.num_rows() == 0 => break,
                    Ok(()) => {}
                    Err(_) => break,
                }
            }
            exec.close().unwrap();
        }
        assert_eq!(spill_files_in(&dir), 0, "util.CheckNoLeakFiles");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn single_chunk_first_row_fast_path_preserves_nulls_and_collation() {
        let str_type = FieldType::new(FieldTypeCode::Varchar).with_collation_name("utf8mb4_general_ci");
        let col = Expression::Column(tidb_expr::column::Column::new(0, str_type.clone()));
        let desc = tidb_expression_aggregation::AggFuncDesc::new(
            &NoColumns,
            "firstrow",
            vec![col.clone()],
            false,
        )
        .unwrap();
        let (partial_desc, final_desc) = desc.split(&[0]);
        let partial_af =
            tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &partial_desc, 0).unwrap();
        let final_af =
            tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &final_desc, 0).unwrap();
        let exec = HashAggExec::new(
            meta(std::slice::from_ref(&str_type)),
            Box::new(KeyValueRows::generate(0, 1, 32)),
            NoColumns,
            tidb_variable::mem_quota::StatementMemory::default(),
            HashAggExecBuild {
                partial_agg_funcs: vec![partial_af],
                final_agg_funcs: vec![final_af],
                group_by_items: vec![col],
                default_val: None,
                is_unparallel_exec: false,
                has_distinct: false,
                partial_concurrency: 4,
                final_concurrency: 5,
                track_aggregate_memory_usage: false,
                enable_parallel_hashagg_spill: false,
            },
        );

        let mut input = Chunk::new(std::slice::from_ref(&str_type), 16, 1024);
        input.append_bytes(0, b"Alpha");
        input.append_null(0);
        input.append_bytes(0, b"alpha  ");
        input.append_bytes(0, b"Beta");
        input.append_null(0);
        input.append_bytes(0, b"BETA");

        let mut out = Chunk::new(std::slice::from_ref(&str_type), 16, 1024);
        assert!(exec.try_exec_single_chunk_first_row(&input, &mut out).unwrap());
        assert_eq!(out.num_rows(), 3);
        assert_eq!(out.get_row(0).get_bytes(0).as_ref(), b"Alpha");
        assert!(out.get_row(1).is_null(0));
        assert_eq!(out.get_row(2).get_bytes(0).as_ref(), b"Beta");

        let int_type = FieldType::new(FieldTypeCode::LongLong);
        let int_col = Expression::Column(tidb_expr::column::Column::new(0, int_type.clone()));
        let int_desc = tidb_expression_aggregation::AggFuncDesc::new(
            &NoColumns,
            "firstrow",
            vec![int_col.clone()],
            false,
        )
        .unwrap();
        let (p_int, f_int) = int_desc.split(&[0]);
        let int_exec = HashAggExec::new(
            meta(std::slice::from_ref(&int_type)),
            Box::new(KeyValueRows::generate(0, 1, 32)),
            NoColumns,
            tidb_variable::mem_quota::StatementMemory::default(),
            HashAggExecBuild {
                partial_agg_funcs: vec![
                    tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &p_int, 0).unwrap(),
                ],
                final_agg_funcs: vec![
                    tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &f_int, 0).unwrap(),
                ],
                group_by_items: vec![int_col],
                default_val: None,
                is_unparallel_exec: false,
                has_distinct: false,
                partial_concurrency: 4,
                final_concurrency: 5,
                track_aggregate_memory_usage: false,
                enable_parallel_hashagg_spill: false,
            },
        );
        let mut i_in = Chunk::new(std::slice::from_ref(&int_type), 16, 1024);
        i_in.append_int64(0, 7);
        i_in.append_null(0);
        i_in.append_int64(0, 7);
        i_in.append_int64(0, -42);
        i_in.append_null(0);
        let mut i_out = Chunk::new(std::slice::from_ref(&int_type), 16, 1024);
        assert!(int_exec.try_exec_single_chunk_first_row(&i_in, &mut i_out).unwrap());
        assert_eq!(i_out.num_rows(), 3);
        assert_eq!(i_out.get_row(0).get_int64(0), 7);
        assert!(i_out.get_row(1).is_null(0));
        assert_eq!(i_out.get_row(2).get_int64(0), -42);

        // Chunks with virtual selection vectors must fall back rather than reading
        // raw physical column indices.
        let mut sel_in = Chunk::new(std::slice::from_ref(&int_type), 16, 1024);
        sel_in.append_int64(0, 10);
        sel_in.append_int64(0, 20);
        sel_in.append_int64(0, 30);
        sel_in.set_sel(Some(vec![2, 0]));
        let mut sel_out = Chunk::new(std::slice::from_ref(&int_type), 16, 1024);
        assert!(!int_exec.try_exec_single_chunk_first_row(&sel_in, &mut sel_out).unwrap());

        // Inputs larger than output chunk capacity must fall back cleanly.
        let mut tiny_out = Chunk::new(std::slice::from_ref(&int_type), 2, 2);
        assert!(!int_exec.try_exec_single_chunk_first_row(&i_in, &mut tiny_out).unwrap());
    }
}

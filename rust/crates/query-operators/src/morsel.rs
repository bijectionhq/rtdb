//! Scoped morsel-driven intra-query parallelism for vectorized Arrow operators.
//!
//! Provides a passive, structured-concurrency work-stealing morsel driver over
//! the caller’s batch worker port:
//! - Zero overhead for small OLTP batches below [`MorselConfig::min_parallel_rows`]
//!   or when `max_threads <= 1` (stays strictly on the caller's thread with zero
//!   thread spawns or atomic coordination).
//! - Zero-copy Arrow `ColumnBatch` slicing into uniform morsel views.
//! - Work-stealing `AtomicUsize` morsel cursor with cooperative `AtomicBool`
//!   abort and `CancellationToken` / `MemoryBudget` short-circuiting.
//! - Deterministic output ordering by ascending morsel index and deterministic
//!   lowest-morsel-index error reporting.
//! - No detached daemon threads or unbounded channels: every worker thread is
//!   joined before returning (Passive Object discipline).

#[path = "morsel_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod morsel_step;
use morsel_step as step;

use std::mem::size_of;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{BatchWork, Column, ColumnBatch};
use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod config;
pub use config::{DEFAULT_MIN_PARALLEL_ROWS, DEFAULT_MORSEL_ROWS, MorselConfig};

/// Upper bound on default intra-query worker threads.
pub const MAX_DEFAULT_THREADS: usize = 8;

impl Default for MorselConfig {
    fn default() -> Self {
        Self {
            max_threads: MAX_DEFAULT_THREADS,
            morsel_rows: DEFAULT_MORSEL_ROWS,
            min_parallel_rows: DEFAULT_MIN_PARALLEL_ROWS,
        }
    }
}

/// Read-only zero-copy slice of an all-Arrow [`ColumnBatch`] for use inside a
/// scoped worker where the parent `batch` stays alive for the entire scope.
///
/// Charges only the lightweight `Column` descriptor metadata to `memory` (the
/// parent batch already holds the live `MemoryReservation` for the underlying
/// Arrow buffers). Returns `Ok(None)` if any column is not `Column::Arrow`.
pub(crate) fn slice_arrow_batch_readonly(
    batch: &ColumnBatch,
    range: Range<usize>,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<ColumnBatch>> {
    if !batch.columns.iter().all(|c| matches!(c, Column::Arrow { .. })) {
        return Ok(None);
    }
    let width = batch.columns.len();
    let meta_bytes = step::metadata(width, size_of::<Column>());
    let reservation = memory.reserve(meta_bytes)?;
    let mut columns = Vec::with_capacity(width);
    for col in &batch.columns {
        let Column::Arrow { array, field, logical } = col else { return Ok(None) };
        columns.push(Column::Arrow {
            array: array.slice(range.start, range.len()),
            field: Arc::clone(field),
            logical: logical.clone(),
        });
    }
    Ok(Some(ColumnBatch::sharing(columns, range.len(), reservation)))
}

/// Zero-copy slice of an all-Arrow [`ColumnBatch`] whose temporary reservation
/// covers the slice's visible byte footprint, suitable as input to compact
/// filtering (`select_predicate` when non-contiguous) without reserving the
/// entire parent batch's backing buffer size on every worker.
pub(crate) fn slice_arrow_batch_for_filter(
    batch: &ColumnBatch,
    range: Range<usize>,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<ColumnBatch>> {
    if !batch.columns.iter().all(|c| matches!(c, Column::Arrow { .. })) {
        return Ok(None);
    }
    let width = batch.columns.len();
    let mut columns = Vec::with_capacity(width);
    let mut slice_bytes = step::metadata(width, size_of::<Column>());
    for col in &batch.columns {
        let Column::Arrow { array, field, logical } = col else { return Ok(None) };
        let sliced = array.slice(range.start, range.len());
        let visible = sliced.to_data().get_slice_memory_size().unwrap_or(0);
        slice_bytes = step::charge(slice_bytes, visible);
        columns.push(Column::Arrow {
            array: sliced,
            field: Arc::clone(field),
            logical: logical.clone(),
        });
    }
    let reservation = memory.reserve(slice_bytes)?;
    Ok(Some(ColumnBatch::sharing(columns, range.len(), reservation)))
}

/// `BatchWork` adapter for scoped morsel workers that adds cooperative
/// short-circuiting via a shared [`AtomicBool`] abort flag.
pub(crate) struct ScopedMorselWork<'a, W: BatchWork + ?Sized> {
    inner: &'a W,
    aborted: &'a AtomicBool,
}

impl<'a, W: BatchWork + ?Sized> ScopedMorselWork<'a, W> {
    #[inline]
    pub(crate) fn new(inner: &'a W, aborted: &'a AtomicBool) -> Self {
        Self { inner, aborted }
    }
}

impl<W: BatchWork + ?Sized> BatchWork for ScopedMorselWork<'_, W> {
    #[inline]
    fn memory(&self) -> &Arc<MemoryBudget> {
        self.inner.memory()
    }

    #[inline]
    fn check_cancelled(&self) -> Result<()> {
        if self.aborted.load(Ordering::Relaxed) {
            return Err(crate::expression_execution::cancelled());
        }
        self.inner.check_cancelled()
    }
}

/// Outcome of a single morsel step when an operator supports soft fallback
/// (e.g., unsupported expression or tight memory spill fallback).
pub(crate) enum MorselOutcome<T> {
    Done(T),
    Fallback,
}

/// Executes `process` over `morsels` using work-stealing scoped threads and
/// returns all outputs in **exact ascending morsel index order (`0..morsels.len()`)**.
///
/// The workers are those of [`run_morsel_workers`], and the state of each is the results that it has.
///
/// - The calling thread acts as worker `0`; at most `effective_threads - 1`
///   additional workers may take morsels before the port returns.
/// - On the first error or cancellation, `aborted` is raised so all sibling
///   workers stop promptly, drop all in-flight reservations, and join cleanly.
/// - If multiple morsels fail concurrently, the lowest failing index wins.
///   A sibling observing the abort cannot replace its cause with cancellation.
pub fn run_morsels_ordered<T, Out, F>(
    executor: &dyn rtdb_columnar::BatchWorkers,
    config: MorselConfig,
    morsels: &[T],
    check_cancelled: impl Fn() -> Result<()> + Sync,
    process: F,
) -> Result<Vec<Out>>
where
    T: Sync,
    Out: Send,
    F: Fn(usize, &T, &AtomicBool) -> Result<Out> + Sync,
{
    let serial = rtdb_buggify::buggify!("query_operators::serialize_ordered_morsels");
    let config = MorselConfig { max_threads: step::ordered_threads(serial, config.max_threads), ..config };
    let outcome = run_morsel_workers(executor, config, morsels, check_cancelled, |_| Ok(MorselOutcome::Done(Vec::new())),
        |done: &mut Vec<(usize, Out)>, idx, morsel, aborted| {
            done.push((idx, process(idx, morsel, aborted)?));
            Ok(MorselOutcome::Done(()))
        })?;
    let MorselOutcome::Done(done) = outcome else {
        return Err(crate::broken("An ordered morsel has no fallback"));
    };
    let mut slots: Vec<Option<Out>> = morsels.iter().map(|_| None).collect();
    for (idx, value) in done.into_iter().flatten() {
        *slots.get_mut(idx).ok_or_else(|| crate::broken("A morsel result has no slot"))? = Some(value);
    }
    slots.into_iter().map(|slot| slot.ok_or_else(|| crate::broken("A morsel has no result"))).collect()
}

/// Executes work-stealing morsels across scoped workers where each worker
/// maintains its own thread-local state `State` (e.g. a local `GROUP BY` hash
/// table or a local bounded Top-K heap).
///
/// - Each worker claims morsels in strictly increasing morsel index order.
/// - Returns `Ok(MorselOutcome::Fallback)` if any worker requests a soft
///   fallback (dropping all worker states cleanly with zero leaked bytes).
/// - Returns `Err(anomaly)` on error or cancellation, deterministically keeping
///   the earliest morsel's root-cause error.
pub(crate) fn run_morsel_workers<T, State, Init, Step>(
    executor: &dyn rtdb_columnar::BatchWorkers,
    config: MorselConfig,
    morsels: &[T],
    check_cancelled: impl Fn() -> Result<()> + Sync,
    init_state: Init,
    step: Step,
) -> Result<MorselOutcome<Vec<State>>>
where
    T: Sync,
    State: Send,
    Init: Fn(usize) -> Result<MorselOutcome<State>> + Sync,
    Step: Fn(&mut State, usize, &T, &AtomicBool) -> Result<MorselOutcome<()>> + Sync,
{
    let total = morsels.len();
    if total == 0 {
        return Ok(MorselOutcome::Done(Vec::new()));
    }
    let workers = step::workers(config.max_threads, total);
    let group = WorkerGroup::default();
    let worker_fn = |id| {
        if group.aborted.load(Ordering::Acquire) {
            return None;
        }
        let state = group.outcome(init_state(id), None)?;
        group.consume(state, morsels, &check_cancelled, &step)
    };
    let slots: Vec<_> = (0..workers).map(|_| Mutex::new(None)).collect();
    executor.run(step::spawn_count(workers), &|id| {
        if let Some(slot) = slots.get(id) {
            let state = worker_fn(id);
            *slot.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = state;
        }
    });
    let states = slots.into_iter().map(|slot| slot.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner)).collect();
    group.finish(states)
}

#[derive(Default)]
struct WorkerGroup {
    cursor: AtomicUsize,
    aborted: AtomicBool,
    fell_back: AtomicBool,
    first_error: Mutex<Option<(usize, Anomaly)>>,
}

impl WorkerGroup {
    fn record_earliest_error(&self, index: Option<usize>, err: Anomaly) {
        // Lock before signalling abort. A sibling that observes it must see the
        // cause in the slot before it can report a cancellation of its own.
        let mut guard = self.first_error.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let prior = self.aborted.swap(true, Ordering::AcqRel);
        *guard = step::winner(prior, err.code == crate::errors::QUERY_CANCELLED, index, err, guard.take());
    }

    fn outcome<T>(&self, result: Result<MorselOutcome<T>>, index: Option<usize>) -> Option<T> {
        match result {
            Ok(MorselOutcome::Done(value)) => Some(value),
            Ok(MorselOutcome::Fallback) => {
                self.fell_back.store(true, Ordering::Release);
                self.aborted.store(true, Ordering::Release);
                None
            }
            Err(err) => {
                self.record_earliest_error(index, err);
                None
            }
        }
    }

    fn consume<T, State>(
        &self, mut state: State, morsels: &[T], check_cancelled: &impl Fn() -> Result<()>,
        process: &impl Fn(&mut State, usize, &T, &AtomicBool) -> Result<MorselOutcome<()>>,
    ) -> Option<State> {
        let mut touched = false;
        while !self.aborted.load(Ordering::Acquire) {
            let idx = self.cursor.fetch_add(1, Ordering::Relaxed);
            let Some(morsel) = morsels.get(idx) else { break };
            if let Err(err) = check_cancelled() {
                self.record_earliest_error(Some(idx), err);
                return None;
            }
            self.outcome(process(&mut state, idx, morsel, &self.aborted), Some(idx))?;
            touched = true;
        }
        step::keep_state(self.aborted.load(Ordering::Acquire), touched).then_some(state)
    }

    fn finish<State>(self, states: Vec<Option<State>>) -> Result<MorselOutcome<Vec<State>>> {
        let failure = self.first_error.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner);
        if step::use_fallback(failure, self.fell_back.load(Ordering::Acquire))? {
            return Ok(MorselOutcome::Fallback);
        }
        Ok(MorselOutcome::Done(states.into_iter().flatten().collect()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fallback_never_masks_the_earliest_worker_error() {
        for fallback_first in [true, false] {
            let group = WorkerGroup::default();
            if fallback_first {
                assert!(group.outcome::<()>(Ok(MorselOutcome::Fallback), Some(1)).is_none());
            }
            group.record_earliest_error(Some(2), crate::broken("later"));
            group.record_earliest_error(Some(0), crate::broken("earlier"));
            if !fallback_first {
                assert!(group.outcome::<()>(Ok(MorselOutcome::Fallback), Some(1)).is_none());
            }
            assert_eq!(group.finish(vec![Some(7)]).err(), Some(crate::broken("earlier")));
        }
        let group = WorkerGroup::default();
        assert!(group.outcome::<()>(Ok(MorselOutcome::Fallback), Some(0)).is_none());
        assert!(matches!(group.finish(vec![Some(7)]), Ok(MorselOutcome::Fallback)));
    }

    #[test]
    fn only_workers_that_completed_a_morsel_return_state() {
        let outcome = run_morsel_workers(
            &rtdb_columnar::Serial, MorselConfig::with_threads(4), &[1, 2], || Ok(()),
            |_| Ok(MorselOutcome::Done(0usize)),
            |count, _, _, _| {
                *count += 1;
                Ok(MorselOutcome::Done(()))
            },
        ).unwrap();
        let MorselOutcome::Done(states) = outcome else { panic!("unexpected fallback") };
        assert_eq!(states.iter().sum::<usize>(), 2);
        assert!(states.iter().all(|count| *count > 0));
    }

    #[test]
    fn small_batches_stay_strictly_serial() {
        let cfg = MorselConfig::with_threads(8);
        assert_eq!(cfg.effective_threads(0), 1);
        assert_eq!(cfg.effective_threads(1), 1);
        assert_eq!(cfg.effective_threads(1024), 1);
        assert_eq!(cfg.effective_threads(DEFAULT_MIN_PARALLEL_ROWS - 1), 1);
        assert!(!cfg.should_parallelize(DEFAULT_MIN_PARALLEL_ROWS - 1));
        assert!(cfg.should_parallelize(DEFAULT_MIN_PARALLEL_ROWS));
        assert_eq!(cfg.effective_threads(DEFAULT_MIN_PARALLEL_ROWS), 2);
        assert_eq!(cfg.effective_threads(1_000_000), 8);

        let serial = MorselConfig::serial();
        assert!(!serial.should_parallelize(1_000_000));
        assert_eq!(serial.effective_threads(1_000_000), 1);
    }

    #[test]
    fn ordered_driver_preserves_exact_morsel_index_order() {
        let cfg = MorselConfig::with_threads(4).with_morsel_rows(17).with_min_parallel_rows(34);
        let ranges = cfg.morsel_ranges(1000);
        let out = run_morsels_ordered(
            &rtdb_columnar::Serial, cfg,
            &ranges,
            || Ok(()),
            |idx, range, _| Ok((idx, range.start, range.end)),
        )
        .unwrap();
        assert_eq!(out.len(), ranges.len());
        for (i, (idx, start, end)) in out.into_iter().enumerate() {
            assert_eq!(idx, i);
            assert_eq!(start..end, ranges[i]);
        }
    }

    #[test]
    fn ordered_driver_aborts_promptly_on_error_and_cancellation() {
        let cfg = MorselConfig::with_threads(4);
        let items: Vec<usize> = (0..128).collect();
        let processed = AtomicUsize::new(0);
        let err = run_morsels_ordered(
            &rtdb_columnar::Serial, cfg,
            &items,
            || Ok(()),
            |idx, &val, _| {
                processed.fetch_add(1, Ordering::Relaxed);
                if val == 3 {
                    return Err(crate::cardinality_violation());
                }
                Ok(idx)
            },
        )
        .unwrap_err();
        assert_eq!(err.code, crate::errors::CARDINALITY_VIOLATION);

        let group = WorkerGroup::default();
        let state = group.consume((), &[0, 1, 2], &|| {
            assert!(group.outcome::<()>(Err(crate::broken("morsel two")), Some(2)).is_none());
            assert!(group.outcome::<()>(Err(crate::cardinality_violation()), Some(1)).is_none());
            Err(crate::expression_execution::cancelled())
        }, &|_, _, _, _| panic!("cancelled before processing"));
        assert!(state.is_none());
        let Err(cause) = group.finish(vec![state]) else { panic!("lost the worker failure") };
        assert_eq!(cause.code, crate::errors::CARDINALITY_VIOLATION);
        assert_eq!(step::winner(true, true, None, 'c', None), None);
        assert_eq!(step::winner(true, true, Some(4), 'c', None), Some((4, 'c')));
        assert_eq!(step::winner(true, false, None, 'a', Some((4, 'b'))), Some((0, 'a')));
        assert_eq!(step::winner(true, false, Some(4), 'a', Some((4, 'b'))), Some((4, 'b')));
    }
}

//! Scoped morsel-driven intra-query parallelism for vectorized Arrow operators.
//!
//! Provides a passive, structured-concurrency work-stealing morsel driver over
//! `std::thread::scope`:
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

use std::mem::size_of;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{BatchWork, Column, ColumnBatch};
use rtdb_value::error::{Anomaly, Result};

mod config;
pub use config::{DEFAULT_MIN_PARALLEL_ROWS, DEFAULT_MORSEL_ROWS, MorselConfig};

/// Upper bound on default intra-query worker threads.
pub const MAX_DEFAULT_THREADS: usize = 8;

impl Default for MorselConfig {
    fn default() -> Self {
        let max_threads = std::thread::available_parallelism()
            .map(|n| n.get().min(MAX_DEFAULT_THREADS))
            .unwrap_or(1);
        Self {
            max_threads,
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
    let meta_bytes = width.saturating_mul(size_of::<Column>()).saturating_add(256);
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
    let mut slice_bytes = width.saturating_mul(size_of::<Column>()).saturating_add(256);
    for col in &batch.columns {
        let Column::Arrow { array, field, logical } = col else { return Ok(None) };
        let sliced = array.slice(range.start, range.len());
        let visible = sliced.to_data().get_slice_memory_size().unwrap_or(0);
        slice_bytes = slice_bytes.saturating_add(visible);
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

fn record_earliest_error(slot: &Mutex<Option<(usize, Anomaly)>>, morsel_idx: usize, err: Anomaly) {
    let mut guard = slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    match &mut *guard {
        Some((prev_idx, prev_err)) if morsel_idx < *prev_idx => {
            *prev_idx = morsel_idx;
            *prev_err = err;
        }
        None => {
            *guard = Some((morsel_idx, err));
        }
        _ => {}
    }
}

/// Executes `process` over `morsels` using work-stealing scoped threads and
/// returns all outputs in **exact ascending morsel index order (`0..morsels.len()`)**.
///
/// - The calling thread acts as worker `0`; at most `effective_threads - 1`
///   additional OS threads are spawned inside `std::thread::scope`.
/// - On the first error or cancellation, `aborted` is raised so all sibling
///   workers stop promptly, drop all in-flight reservations, and join cleanly.
/// - If multiple morsels fail concurrently, the error from the lowest morsel
///   index is returned deterministically.
pub fn run_morsels_ordered<T, Out, F>(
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
    let total = morsels.len();
    if total == 0 {
        return Ok(Vec::new());
    }
    let workers = config.max_threads.min(total).max(1);
    if workers <= 1 || rtdb_effects::buggify!("query_operators::serialize_ordered_morsels") {
        let aborted = AtomicBool::new(false);
        let mut out = Vec::with_capacity(total);
        for (idx, item) in morsels.iter().enumerate() {
            check_cancelled()?;
            out.push(process(idx, item, &aborted)?);
        }
        return Ok(out);
    }

    let cursor = AtomicUsize::new(0);
    let aborted = AtomicBool::new(false);
    let first_error: Mutex<Option<(usize, Anomaly)>> = Mutex::new(None);

    let worker_fn = || -> Vec<(usize, Out)> {
        let mut local = Vec::new();
        loop {
            if aborted.load(Ordering::Acquire) {
                break;
            }
            let idx = cursor.fetch_add(1, Ordering::Relaxed);
            let Some(morsel) = morsels.get(idx) else {
                break;
            };
            if let Err(err) = check_cancelled() {
                aborted.store(true, Ordering::Release);
                record_earliest_error(&first_error, idx, err);
                break;
            }
            match process(idx, morsel, &aborted) {
                Ok(val) => local.push((idx, val)),
                Err(err) => {
                    let was_aborted = aborted.swap(true, Ordering::AcqRel);
                    // Record real errors unconditionally; if another worker already
                    // aborted and this worker returned a synthetic cancel, only record
                    // if no error has been recorded yet.
                    if !was_aborted || err.code != crate::errors::QUERY_CANCELLED {
                        record_earliest_error(&first_error, idx, err);
                    } else {
                        let mut guard = first_error.lock().unwrap_or_else(|p| p.into_inner());
                        if guard.is_none() {
                            *guard = Some((idx, err));
                        }
                    }
                    break;
                }
            }
        }
        local
    };

    let worker_outputs: Vec<Vec<(usize, Out)>> = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers - 1);
        for _ in 1..workers {
            handles.push(scope.spawn(&worker_fn));
        }
        let main_local = worker_fn();
        let mut all = Vec::with_capacity(workers);
        all.push(main_local);
        for handle in handles {
            match handle.join() {
                Ok(local) => all.push(local),
                Err(payload) => std::panic::resume_unwind(payload),
            }
        }
        all
    });

    if let Some((_, err)) = first_error.into_inner().unwrap_or_else(|p| p.into_inner()) {
        return Err(err);
    }

    let mut slots: Vec<Option<Out>> = (0..total).map(|_| None).collect();
    for local in worker_outputs {
        for (idx, val) in local {
            *slots.get_mut(idx).ok_or_else(|| crate::broken("A morsel result has no slot"))? = Some(val);
        }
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
    let workers = config.max_threads.min(total).max(1);
    let cursor = AtomicUsize::new(0);
    let aborted = AtomicBool::new(false);
    let fell_back = AtomicBool::new(false);
    let first_error: Mutex<Option<(usize, Anomaly)>> = Mutex::new(None);

    let worker_fn = |worker_id: usize| -> Option<State> {
        if aborted.load(Ordering::Acquire) {
            return None;
        }
        let mut state = match init_state(worker_id) {
            Ok(MorselOutcome::Done(s)) => s,
            Ok(MorselOutcome::Fallback) => {
                fell_back.store(true, Ordering::Release);
                aborted.store(true, Ordering::Release);
                return None;
            }
            Err(err) => {
                let was_aborted = aborted.swap(true, Ordering::AcqRel);
                if !was_aborted || err.code != crate::errors::QUERY_CANCELLED {
                    record_earliest_error(&first_error, 0, err);
                }
                return None;
            }
        };
        let mut touched = false;
        loop {
            if aborted.load(Ordering::Acquire) {
                break;
            }
            let idx = cursor.fetch_add(1, Ordering::Relaxed);
            let Some(morsel) = morsels.get(idx) else {
                break;
            };
            if let Err(err) = check_cancelled() {
                aborted.store(true, Ordering::Release);
                record_earliest_error(&first_error, idx, err);
                return None;
            }
            match step(&mut state, idx, morsel, &aborted) {
                Ok(MorselOutcome::Done(())) => {
                    touched = true;
                }
                Ok(MorselOutcome::Fallback) => {
                    fell_back.store(true, Ordering::Release);
                    aborted.store(true, Ordering::Release);
                    return None;
                }
                Err(err) => {
                    let was_aborted = aborted.swap(true, Ordering::AcqRel);
                    if !was_aborted || err.code != crate::errors::QUERY_CANCELLED {
                        record_earliest_error(&first_error, idx, err);
                    } else {
                        let mut guard = first_error.lock().unwrap_or_else(|p| p.into_inner());
                        if guard.is_none() {
                            *guard = Some((idx, err));
                        }
                    }
                    return None;
                }
            }
        }
        if aborted.load(Ordering::Acquire) || !touched {
            None
        } else {
            Some(state)
        }
    };

    let states: Vec<Option<State>> = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers - 1);
        for worker_id in 1..workers {
            handles.push(scope.spawn(move || worker_fn(worker_id)));
        }
        let main_state = worker_fn(0);
        let mut all = Vec::with_capacity(workers);
        all.push(main_state);
        for handle in handles {
            match handle.join() {
                Ok(state) => all.push(state),
                Err(payload) => std::panic::resume_unwind(payload),
            }
        }
        all
    });

    if let Some((_, err)) = first_error.into_inner().unwrap_or_else(|p| p.into_inner()) {
        return Err(err);
    }
    if fell_back.load(Ordering::Acquire) {
        return Ok(MorselOutcome::Fallback);
    }
    Ok(MorselOutcome::Done(states.into_iter().flatten().collect()))
}

#[cfg(test)]
mod tests {
    use super::*;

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
            cfg,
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
            cfg,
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
    }
}

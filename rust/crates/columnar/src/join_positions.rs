use std::{ops::Range, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::Result;

use crate::{join_growth::{self, Push}, probe_rows::ProbeRows};

pub struct JoinPositions<T> {
    pub rows: Vec<T>,
    pub reservation: Option<Arc<MemoryReservation>>,
}

impl<T> JoinPositions<T> {
    pub fn new() -> Self {
        Self { rows: Vec::new(), reservation: None }
    }

    #[inline]
    pub fn push(&mut self, row: T, memory: &Arc<MemoryBudget>) -> Result<()> {
        self.push_with_limit(row, usize::MAX, memory)
    }

    #[inline]
    fn push_with_limit(&mut self, row: T, limit: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        match join_growth::admission(self.rows.len(), self.rows.capacity(), limit) {
            Push::Append => {
                self.rows.push(row);
                Ok(())
            }
            Push::Grow => self.grow_and_push(row, limit, memory),
            Push::Full => Err(size_error()),
        }
    }

    #[cold]
    #[inline(never)]
    fn grow_and_push(&mut self, row: T, limit: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        let (capacity, _replacement) = grow(&mut self.reservation, self.rows.capacity(), limit, size_of::<T>(), memory)?;
        self.rows.try_reserve_exact(capacity - self.rows.len()).map_err(|_| size_error())?;
        self.rows.push(row);
        Ok(())
    }
}

impl JoinPositions<Option<(usize, usize)>> {
    pub fn push_outer(&mut self, row: Option<(usize, usize)>, memory: &Arc<MemoryBudget>) -> Result<()> {
        self.push_with_limit(row, i32::MAX as usize, memory)
    }
}

/// Charges `held` for twice as many items as `capacity`, up to `limit`. Returns that number, and the charge for the old
/// items, which the caller holds until it has moved them.
fn grow(held: &mut Option<Arc<MemoryReservation>>, capacity: usize, limit: usize, item: usize, memory: &Arc<MemoryBudget>)
    -> Result<(usize, Option<Arc<MemoryReservation>>)> {
    let grown = join_growth::next_capacity(capacity, limit);
    let (bytes, replacement) = join_growth::charges(capacity, grown, item).ok_or_else(size_error)?;
    let replacement = (replacement != 0).then(|| memory.reserve(replacement)).transpose()?;
    if let Some(reservation) = held {
        crate::memory::sole_charge(reservation)?.cover(bytes)?;
    } else {
        *held = Some(memory.reserve(bytes)?);
    }
    Ok((grown, replacement))
}

/// The probe rows of a join output, charged to the query.
pub struct ProbeRuns {
    rows: ProbeRows,
    reservation: Option<Arc<MemoryReservation>>,
}

/// The probe rows of a range of output rows, each with how many of them in turn it wrote.
#[derive(Clone)]
pub struct ProbeRunSpans<'a> {
    runs: &'a ProbeRows,
    run: usize,
    rows: Range<usize>,
}

impl Iterator for ProbeRunSpans<'_> {
    type Item = (usize, usize);

    fn next(&mut self) -> Option<Self::Item> {
        if self.rows.is_empty() { return None; }
        let (row, count, run) = self.runs.span(self.run, self.rows.start, self.rows.end);
        self.rows.start += count;
        self.run = run;
        Some((row, count))
    }
}

impl ProbeRuns {
    pub fn new() -> Self { Self { rows: ProbeRows::new(), reservation: None } }

    /// Ends the output rows of the probe row `row` at `end`. Probe rows come in their order.
    #[inline]
    pub fn end_row(&mut self, row: usize, end: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        let Some(count) = self.rows.end_row(row, end) else { return Ok(()) };
        if let Some(current) = self.rows.full_capacity() {
            self.grow_runs(current, memory)?;
        }
        if self.rows.push(row, count) { Ok(()) } else { Err(size_error()) }
    }

    #[cold]
    #[inline(never)]
    fn grow_runs(&mut self, current: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        let (capacity, _replacement) =
            grow(&mut self.reservation, current, usize::MAX, ProbeRows::RUN_BYTES, memory)?;
        self.rows.reserve_to(capacity);
        Ok(())
    }

    pub fn input_row(&self, output_row: usize) -> usize { self.rows.input_row(output_row) }

    /// Whether the output rows `rows`, which are not empty, are adjacent probe rows.
    pub fn contiguous(&self, rows: &Range<usize>) -> bool { self.rows.contiguous(rows.start, rows.end) }

    pub fn owner(&self) -> Option<&Arc<MemoryReservation>> {
        self.reservation.as_ref()
    }

    pub fn spans(&self, rows: Range<usize>) -> ProbeRunSpans<'_> {
        ProbeRunSpans { runs: &self.rows, run: self.rows.first_run(rows.start, rows.end), rows }
    }
}

fn size_error() -> rtdb_value::error::Anomaly {
    crate::invalid(crate::errors::JOIN_SIZE, "Join output exceeds addressable memory")
}

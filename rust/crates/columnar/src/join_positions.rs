use std::{ops::Range, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::Result;

pub struct JoinPositions<T> {
    pub rows: Vec<T>,
    pub reservation: Option<Arc<MemoryReservation>>,
}

impl<T> JoinPositions<T> {
    pub fn new() -> Self {
        Self { rows: Vec::new(), reservation: None }
    }

    pub fn push(&mut self, row: T, memory: &Arc<MemoryBudget>) -> Result<()> {
        self.push_with_limit(row, usize::MAX, memory)
    }

    fn push_with_limit(&mut self, row: T, limit: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self.rows.len() == limit { return Err(size_error()); }
        if self.rows.len() == self.rows.capacity() {
            let capacity = self.rows.capacity().saturating_mul(2).max(16).min(limit);
            let bytes = capacity.checked_mul(std::mem::size_of::<T>())
                .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
            let replacement = self.rows.capacity().checked_mul(std::mem::size_of::<T>()).ok_or_else(size_error)?;
            let _replacement = (replacement != 0).then(|| memory.reserve(replacement)).transpose()?;
            if let Some(reservation) = &mut self.reservation {
                crate::memory::sole_charge(reservation)?.grow_to(bytes)?;
            } else {
                self.reservation = Some(memory.reserve(bytes)?);
            }
            self.rows.try_reserve_exact(capacity - self.rows.len()).map_err(|_| size_error())?;
        }
        self.rows.push(row);
        Ok(())
    }
}

impl JoinPositions<Option<(usize, usize)>> {
    pub fn push_outer(&mut self, row: Option<(usize, usize)>, memory: &Arc<MemoryBudget>) -> Result<()> {
        self.push_with_limit(row, i32::MAX as usize, memory)
    }
}

struct ProbeRun {
    row: usize,
    end: usize,
}

pub struct ProbeRuns {
    identity_len: usize,
    runs: JoinPositions<ProbeRun>,
}

#[derive(Clone)]
pub struct ProbeRunSpans<'a> {
    identity_len: usize,
    runs: std::slice::Iter<'a, ProbeRun>,
    rows: Range<usize>,
}

impl Iterator for ProbeRunSpans<'_> {
    type Item = (usize, usize);

    #[allow(clippy::expect_used, reason = "`spans` cut the runs to cover these rows, and ending early would shorten the column.")]
    fn next(&mut self) -> Option<Self::Item> {
        if self.rows.is_empty() { return None; }
        let start = self.rows.start;
        if start < self.identity_len {
            self.rows.start += 1;
            return Some((start, 1));
        }
        let run = self.runs.next().expect("The probe runs cover the selection");
        self.rows.start = run.end.min(self.rows.end);
        Some((run.row, self.rows.start - start))
    }
}

impl ProbeRuns {
    pub fn new() -> Self { Self { identity_len: 0, runs: JoinPositions::new() } }

    pub fn end_row(&mut self, row: usize, end: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        let previous_end = self.runs.rows.last().map_or(self.identity_len, |run| run.end);
        if previous_end == end { return Ok(()); }
        if self.runs.rows.is_empty() && row == self.identity_len && end - previous_end == 1 {
            self.identity_len = end;
            return Ok(());
        }
        self.runs.push(ProbeRun { row, end }, memory)
    }

    fn run_at(&self, output_row: usize) -> usize {
        if output_row < self.identity_len
            || self.runs.rows.last().is_some_and(|run| run.end - self.identity_len == self.runs.rows.len())
        {
            return output_row;
        }
        self.identity_len + self.runs.rows.partition_point(|run| run.end <= output_row)
    }

    #[allow(clippy::indexing_slicing, reason = "`run_at` found this run for a row of the output, and a row past the output has no input row.")]
    fn row_at_run(&self, run: usize) -> usize {
        if run < self.identity_len { run } else { self.runs.rows[run - self.identity_len].row }
    }

    pub fn input_row(&self, output_row: usize) -> usize {
        self.row_at_run(self.run_at(output_row))
    }

    pub fn contiguous(&self, rows: &std::ops::Range<usize>) -> bool {
        let first = self.run_at(rows.start);
        let last = self.run_at(rows.end - 1);
        last - first + 1 == rows.len() && self.row_at_run(last) - self.row_at_run(first) + 1 == rows.len()
    }

    pub fn owner(&self) -> Option<&Arc<MemoryReservation>> {
        self.runs.reservation.as_ref()
    }

    #[allow(clippy::indexing_slicing, reason = "`run_at` returns at most the number of runs.")]
    pub fn spans(&self, rows: Range<usize>) -> ProbeRunSpans<'_> {
        let first = if rows.is_empty() || rows.end <= self.identity_len {
            0
        } else {
            self.run_at(rows.start.max(self.identity_len)) - self.identity_len
        };
        ProbeRunSpans { identity_len: self.identity_len, runs: self.runs.rows[first..].iter(), rows }
    }

    pub fn picks(&self) -> impl Iterator<Item = Option<(usize, usize)>> + Clone + '_ {
        let identity = (0..self.identity_len).map(|row| Some((0, row)));
        let tail = self.runs.rows.iter().scan(self.identity_len, |start, run| {
            let count = run.end - *start;
            *start = run.end;
            Some(std::iter::repeat_n(Some((0, run.row)), count))
        }).flatten();
        identity.chain(tail)
    }
}

fn size_error() -> rtdb_value::error::Anomaly {
    crate::invalid(crate::errors::JOIN_SIZE, "Join output exceeds addressable memory")
}

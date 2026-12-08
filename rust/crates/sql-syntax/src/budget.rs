//! Single budgeted admission for SQL lexing and parsing (`ParseBudget`, Pass I §3.1, M2).
//!
//! Absorbs recursion depth limits, AST/token memory admission over `rtdb-budget`, and expression /
//! `POSITION` work limits into one explicit budget per parse.

use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, LimitKind, Result};

/// Default maximum parser recursion depth.
pub const DEFAULT_MAX_DEPTH: usize = 256;
/// Default maximum parser work units (absorbs the legacy `POSITION` work cap).
pub const DEFAULT_MAX_WORK: usize = 250_000;

/// Per-parse budget charging memory, recursion depth, and parse work units.
pub struct ParseBudget {
    memory: Arc<MemoryBudget>,
    retained: Vec<Arc<MemoryReservation>>,
    depth: usize,
    max_depth: usize,
    work: usize,
    max_work: usize,
}

impl ParseBudget {
    pub fn new(memory: Arc<MemoryBudget>) -> Self {
        Self {
            memory,
            retained: Vec::new(),
            depth: 0,
            max_depth: DEFAULT_MAX_DEPTH,
            work: 0,
            max_work: DEFAULT_MAX_WORK,
        }
    }

    pub fn with_limits(memory: Arc<MemoryBudget>, max_depth: usize, max_work: usize) -> Self {
        Self {
            memory,
            retained: Vec::new(),
            depth: 0,
            max_depth,
            work: 0,
            max_work,
        }
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.memory
    }

    /// Charges `bytes` to the underlying [`MemoryBudget`].
    pub fn charge_bytes(&mut self, bytes: usize) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        let reservation = self.memory.reserve(bytes)?;
        self.retained.push(reservation);
        Ok(())
    }

    /// Charges `units` of parser work (including nested expression / `POSITION` complexity).
    pub fn charge_work(&mut self, units: usize) -> Result<()> {
        let next = self.work.saturating_add(units);
        if next > self.max_work {
            return Err(Anomaly::incorrect(
                "rtdb.sql/parse-work-limit",
                "SQL statement exceeds parse work budget",
            )
            .with_kind(Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program))));
        }
        self.work = next;
        Ok(())
    }

    /// Enters one level of parser recursion.
    pub fn enter(&mut self) -> Result<()> {
        if self.depth >= self.max_depth {
            return Err(Anomaly::incorrect(
                "rtdb.sql/parse-depth-limit",
                "SQL statement exceeds maximum nesting depth",
            )
            .with_kind(Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program))));
        }
        self.depth += 1;
        self.charge_work(1)
    }

    /// Leaves one level of parser recursion.
    pub fn leave(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    pub fn depth(&self) -> usize {
        self.depth
    }

    pub fn work(&self) -> usize {
        self.work
    }
}

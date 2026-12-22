//! Single budgeted admission for SQL lexing and parsing (`ParseBudget`, Pass I §3.1, M2).
//!
//! Absorbs recursion depth limits, AST/token memory admission over `rtdb-budget`, and expression /
//! `POSITION` work limits into one explicit budget per parse.

use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::{Anomaly, Result};

/// Default maximum parser recursion depth.
pub const DEFAULT_MAX_DEPTH: usize = 256;
/// The greatest height of a parsed tree. An operator chain is parsed in a loop and does not nest, but it leaves a tree as
/// tall as the chain is long, and dropping, cloning or comparing a tree recurses once a level on whatever stack the
/// caller has. A chain past the stack's end aborts the process.
pub const MAX_HEIGHT: usize = 2048;
/// Default maximum parser work units (absorbs the legacy `POSITION` work cap).
pub const DEFAULT_MAX_WORK: usize = 250_000;

/// Per-parse budget charging memory, recursion depth, and parse work units.
pub struct ParseBudget {
    memory: Arc<MemoryBudget>,
    retained: Vec<Arc<MemoryReservation>>,
    depth: usize,
    max_depth: usize,
    /// The height of the tallest tree completed so far inside the one being parsed.
    height: usize,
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
            height: 0,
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
            height: 0,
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
            return Err(Anomaly::from_code(crate::errors::PARSE_WORK_LIMIT, "SQL statement exceeds parse work budget"));
        }
        self.work = next;
        Ok(())
    }

    /// Enters one level of parser recursion.
    pub fn enter(&mut self) -> Result<()> {
        if self.depth >= self.max_depth {
            return Err(Anomaly::from_code(crate::errors::PARSE_DEPTH_LIMIT, "SQL statement exceeds maximum nesting depth"));
        }
        self.charge_work(1)?;
        self.depth += 1;
        Ok(())
    }

    /// Leaves one level of parser recursion.
    pub fn leave(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    /// Starts a tree of its own inside the one being parsed, and returns what [`Self::close_tree`] needs to end it.
    #[must_use]
    pub(crate) fn open_tree(&mut self) -> usize {
        std::mem::take(&mut self.height)
    }

    /// Ends the tree `open_tree` started: the enclosing one is at least as tall.
    pub(crate) fn close_tree(&mut self, enclosing: usize) {
        self.height = self.height.max(enclosing);
    }

    /// Puts one more level over everything the current tree holds.
    pub(crate) fn grow_tree(&mut self) -> Result<()> {
        if self.height >= MAX_HEIGHT {
            return Err(Anomaly::from_code(crate::errors::PARSE_DEPTH_LIMIT, "SQL statement chains too many operators in one expression"));
        }
        self.height += 1;
        Ok(())
    }

    pub fn depth(&self) -> usize {
        self.depth
    }

    pub fn work(&self) -> usize {
        self.work
    }
}

use std::{sync::{Arc, Mutex}, time::{Duration, Instant}};

use super::AdapterRow;
use crate::query::Answer;

/// The access path selected by the typed reader at the admitted cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessPath {
    NoAccess,
    PlaceSeek,
    PrimaryKeySeek,
    OrderedIndexSeek,
    UnitsSeek,
    WholeTable,
    Text,
    VectorExact,
    VectorApproximate,
    Spatial,
    Fuse,
    Total,
}

/// Logical work for one query. Counters describe only inputs admitted by the same cut and masks as its answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryWork {
    pub access: AccessPath,
    pub index: Option<String>,
    pub secondary_index: Option<String>,
    pub index_entries: u64,
    pub rows_examined: u64,
    pub rows_returned: u64,
    pub ranked_candidates: u64,
    pub sections_read: u64,
    pub serve_ns: u64,
    pub exact: bool,
    /// Distinct admitted PlaceSet roots, including roots without matching data.
    pub member_roots: u64,
}

/// A caller-supplied monotonic clock, consulted only when reporting work.
pub type WorkClock<'a> = &'a (dyn Fn() -> Instant + Sync);

/// One call's opt-in work report, also available when the evaluator refuses.
#[derive(Clone, Default)]
pub struct ReadWork(Option<Arc<Mutex<Vec<QueryWork>>>>);

impl From<bool> for ReadWork {
    fn from(enabled: bool) -> Self {
        Self(enabled.then(|| Arc::new(Mutex::new(Vec::new()))))
    }
}

impl ReadWork {
    pub fn enabled(&self) -> bool { self.0.is_some() }

    pub(super) fn record(&self, work: &[QueryWork]) {
        if let Some(recorded) = &self.0 {
            *recorded.lock().expect("query work report") = work.to_vec();
        }
    }

    pub fn discard(&self) {
        if let Some(recorded) = &self.0 {
            recorded.lock().expect("query work report").clear();
        }
    }

    pub fn refused(&self) -> Vec<QueryWork> {
        let Some(recorded) = &self.0 else { return Vec::new(); };
        let mut work = std::mem::take(&mut *recorded.lock().expect("query work report"));
        for report in &mut work {
            report.rows_returned = 0;
        }
        work
    }
}

impl QueryWork {
    pub(super) fn empty() -> Self {
        Self {
            access: AccessPath::NoAccess, index: None, secondary_index: None, index_entries: 0,
            rows_examined: 0, rows_returned: 0, ranked_candidates: 0, sections_read: 0, serve_ns: 0, exact: true,
            member_roots: 0,
        }
    }

    pub(super) fn path(&mut self, access: AccessPath, index: Option<&str>) {
        self.access = access;
        self.index = index.map(str::to_owned);
    }

    pub(super) fn examined(&mut self, rows: u64, indexed: bool) {
        self.rows_examined = self.rows_examined.saturating_add(rows);
        if indexed {
            self.index_entries = self.index_entries.saturating_add(rows);
        }
    }

    pub(super) fn section(&mut self, contributed: bool) {
        self.sections_read = self.sections_read.saturating_add(u64::from(contributed));
    }

    pub(super) fn elapsed(&mut self, clock: WorkClock<'_>, started: Instant) {
        self.add_duration(clock().saturating_duration_since(started));
    }

    pub(super) fn add_duration(&mut self, duration: Duration) {
        self.serve_ns = self.serve_ns.saturating_add(u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX));
    }

    pub(super) fn returned(&mut self, answer: &Answer<AdapterRow>) {
        self.rows_returned = match answer {
            Answer::Rows { rows, .. } | Answer::SectionRows { rows, .. } => rows.len(),
            Answer::Ranked(page) | Answer::Nearest { page, .. } => page.rows.len(),
            Answer::Fused { page, .. } => page.rows.len(),
            Answer::Count(_) | Answer::Groups(_) | Answer::SectionAggregate { .. } | Answer::Total { .. } | Answer::Described(_)
                | Answer::EmptyRange { .. } => 0,
        } as u64;
        if let Answer::Nearest { served, .. } | Answer::Fused { served, .. } = answer {
            self.exact = served.exact;
        }
    }
}

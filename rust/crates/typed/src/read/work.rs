use std::{collections::BTreeMap, sync::{Arc, Mutex}, time::{Duration, Instant}};

use rtdb_history::edep::EdepCoverStamp;
use rtdb_value::error::{Anomaly, Result};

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

/// One call's examined erasure dependency and opt-in work, including on refusal.
#[derive(Clone, Default)]
pub struct ReadReport(Arc<ReadObservation>);

#[derive(Default)]
struct ReadObservation {
    evidence: Mutex<ReadEvidence>,
    work: Option<Mutex<Vec<QueryWork>>>,
}

/// A read's dependency and the individual dependencies observed in its registry discovery.
#[derive(Clone, Debug, Default)]
pub struct ReadEvidence {
    pub edep_max: u64,
    pub registry_owners: BTreeMap<u32, u64>,
    pub cover: Option<EdepCoverStamp>,
    pub registry_covers: BTreeMap<u32, Option<EdepCoverStamp>>,
}

/// A typed read refusal with the maximum observed before it refused.
#[derive(Debug)]
pub struct ReadRefusal {
    pub reason: Anomaly,
    pub edep_max: u64,
    pub registry_owners: BTreeMap<u32, u64>,
    pub cover: Option<EdepCoverStamp>,
    pub registry_covers: BTreeMap<u32, Option<EdepCoverStamp>>,
}

impl std::fmt::Display for ReadRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.reason, formatter)
    }
}

impl std::error::Error for ReadRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> { Some(&self.reason) }
}

impl From<bool> for ReadReport {
    fn from(enabled: bool) -> Self {
        Self(Arc::new(ReadObservation {
            evidence: Mutex::default(),
            work: enabled.then(|| Mutex::new(Vec::new())),
        }))
    }
}

impl ReadReport {
    pub fn enabled(&self) -> bool { self.0.work.is_some() }

    pub fn observe_edep(&self, edep: u64) {
        let mut evidence = self.0.evidence.lock().expect("read evidence");
        evidence.edep_max = evidence.edep_max.max(edep);
    }

    pub fn observe_registry_owner(&self, owner: u32, edep: u64) {
        let mut evidence = self.0.evidence.lock().expect("read evidence");
        let observed = evidence.registry_owners.entry(owner).or_default();
        *observed = (*observed).max(edep);
        evidence.edep_max = evidence.edep_max.max(edep);
    }

    pub fn observe_cover(&self, stamp: Option<&EdepCoverStamp>) -> Result<()> {
        let mut evidence = self.0.evidence.lock().expect("read evidence");
        evidence.cover = EdepCoverStamp::join_all(evidence.cover.iter().chain(stamp))?;
        Ok(())
    }

    pub fn observe_registry_cover(&self, owner: u32, stamp: Option<&EdepCoverStamp>) -> Result<()> {
        let mut evidence = self.0.evidence.lock().expect("read evidence");
        let joined = EdepCoverStamp::join_all(evidence.cover.iter().chain(stamp))?;
        let previous = evidence.registry_covers.get(&owner).and_then(Option::as_ref);
        let owner_join = EdepCoverStamp::join_all(previous.into_iter().chain(stamp))?;
        evidence.cover = joined;
        evidence.registry_covers.insert(owner, owner_join);
        Ok(())
    }

    pub fn edep_max(&self) -> u64 { self.0.evidence.lock().expect("read evidence").edep_max }

    pub fn evidence(&self) -> ReadEvidence { self.0.evidence.lock().expect("read evidence").clone() }

    pub fn refusal(&self, reason: Anomaly) -> ReadRefusal {
        let ReadEvidence { edep_max, registry_owners, cover, registry_covers } = self.evidence();
        ReadRefusal { reason, edep_max, registry_owners, cover, registry_covers }
    }

    pub(super) fn record(&self, work: &[QueryWork]) {
        if let Some(recorded) = &self.0.work {
            *recorded.lock().expect("query work report") = work.to_vec();
        }
    }

    pub fn discard(&self) {
        if let Some(recorded) = &self.0.work {
            recorded.lock().expect("query work report").clear();
        }
    }

    pub fn refused(&self) -> Vec<QueryWork> {
        let Some(recorded) = &self.0.work else { return Vec::new(); };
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

    pub(super) fn fused(mut components: impl Iterator<Item = Self>) -> Self {
        let mut work = components.next().expect("fusion has a first ranking");
        work.access = AccessPath::Fuse;
        for component in components {
            if work.secondary_index.is_none() { work.secondary_index = component.index; }
            work.index_entries = work.index_entries.saturating_add(component.index_entries);
            work.rows_examined = work.rows_examined.saturating_add(component.rows_examined);
            work.ranked_candidates = work.ranked_candidates.saturating_add(component.ranked_candidates);
            work.sections_read = work.sections_read.saturating_add(component.sections_read);
            work.serve_ns = work.serve_ns.saturating_add(component.serve_ns);
            work.member_roots = work.member_roots.saturating_add(component.member_roots);
            work.exact &= component.exact;
        }
        work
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
        match answer {
            Answer::Nearest { served, .. } => self.exact = served.exact,
            Answer::Fused { served, .. } => self.exact = served.iter().flatten().all(|report| report.exact),
            _ => {}
        }
    }
}

//! The erases a database reads under (IDEAL §4): those in its own erase ledger and in its lineage's, each ancestor's and
//! each lost database id's it succeeds, issued before or after the fork alike.
//!
//! An entity erased at `(t_e, version, ordinal)` reads as absent at every cut for every version whose `(system time, version, ordinal)`
//! is at or below it, including a descendant's own later versions up to it; a version written after it, even at `t_e`
//! itself, is new data.
//!
//! An erase by unit names exact versions instead: each version it erased, by its own `(system time, version, ordinal)`, reads as a
//! tombstone over its own valid-time slice, and every other version of its entity reads as before.
//!
//! An erase by unit also closes its units for the whole fork family: the units every erase the chain's ledgers hold
//! closed, by digest, refuse every later write of a row carrying one, in every database that reads those ledgers.
//!
//! The issuer's entry names only the versions its own history holds. Every other database of the family owes the erase
//! a resolution of its own ([`FamilyErase`]): an erase of its own ledger that names the versions of its own history
//! carrying one of the units and records which family erase it resolves. Until its ledger holds that resolution, the
//! family erase is [`LineageErasures::unresolved`] for it.

use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_value::{coord::Version, id::{Iid, TableRef}, time::Interval, timestamp::Timestamp};

use crate::ancestry::Ancestor;

/// The subjects of one erase: per table, the `iid`s it erased, each with the event ordinal its erase took at the
/// admission time `t_e`, and the exact versions it erased. Every version of a subject ordered at or below
/// `(t_e, version, ordinal)` is erased; each exact version, named by its own system time and event ordinal, is erased alone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ErasedSubjects {
    pub t_e: Timestamp,
    pub version: u64,
    pub tables: BTreeMap<TableRef, BTreeMap<Iid, u64>>,
    pub versions: BTreeMap<TableRef, BTreeMap<Iid, BTreeSet<EraseMark>>>,
}

/// What a physical pass leaves in place of an erased version, so the page keeps its row count and every address into it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Slot {
    /// A payload-free erase over all valid time: the version's whole entity is erased through it.
    Erased,
    /// A payload-free delete over the version's own valid-time slice: the version alone is erased, and what it overlaid
    /// stays overlaid.
    Tombstone,
}

impl ErasedSubjects {
    /// Restricts exact source names to the version prefix shared with the issuer.
    pub fn within_source_prefix(&self, through: u64) -> Cow<'_, Self> {
        if self.versions.values().flat_map(BTreeMap::values).flatten().all(|mark| mark.version <= through) {
            return Cow::Borrowed(self);
        }
        let mut subjects = self.clone();
        subjects.versions.retain(|_, rows| {
            rows.retain(|_, marks| {
                marks.retain(|mark| mark.version <= through);
                !marks.is_empty()
            });
            !rows.is_empty()
        });
        Cow::Owned(subjects)
    }

    /// The whole subjects of `table` with their erases' ordinals, where the erase names any.
    pub fn of(&self, table: &TableRef) -> Option<&BTreeMap<Iid, u64>> {
        self.tables.get(table).filter(|subjects| !subjects.is_empty())
    }

    /// The exact versions the erase names in `table`, by iid.
    pub fn versions_of(&self, table: &TableRef) -> Option<&BTreeMap<Iid, BTreeSet<EraseMark>>> {
        self.versions.get(table).filter(|versions| !versions.is_empty())
    }

    /// Every table the erase names, by whole subject or by exact version.
    pub fn table_refs(&self) -> BTreeSet<TableRef> {
        self.tables.keys().chain(self.versions.keys()).cloned().collect()
    }

    /// Every iid of `table` that holds a version the erase reaches, each with the ordinal at `t_e` through which a
    /// version of it may be erased: a whole subject's own, and the last ordinal for an iid named only by exact versions,
    /// whose erased versions all lie at or below `t_e`. It locates pages; [`Self::slot`] says which versions are erased.
    pub fn reach(&self, table: &TableRef) -> Option<BTreeMap<Iid, u64>> {
        let mut reach = self.of(table).cloned().unwrap_or_default();
        for iid in self.versions_of(table).into_iter().flat_map(BTreeMap::keys) {
            reach.entry(*iid).or_insert(u64::MAX);
        }
        (!reach.is_empty()).then_some(reach)
    }

    /// What replaces the version of `iid` in `table` at `system_from` and event ordinal `ordinal`, where the erase
    /// reaches it.
    pub fn slot(&self, table: &TableRef, iid: Iid, system_from: Timestamp, version: u64, ordinal: u64) -> Option<Slot> {
        if self.of(table).and_then(|subjects| subjects.get(&iid)).is_some_and(|erased| (system_from, version, ordinal) <= (self.t_e, self.version, *erased)) {
            return Some(Slot::Erased);
        }
        let version = EraseMark { time: system_from, version, ordinal };
        self.versions_of(table).and_then(|versions| versions.get(&iid)).is_some_and(|versions| versions.contains(&version))
            .then_some(Slot::Tombstone)
    }
}

/// One erase by unit of a fork family, as another database of the family issued it: its issuer, its position in the
/// issuer's log, and the digests of the units it closed. Each database of the family whose own history may hold a
/// version carrying one of them owes it a resolution.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct FamilyErase {
    pub issuer: [u8; 16],
    pub position: u64,
    pub units: BTreeSet<[u8; 32]>,
    pub anchors: BTreeSet<rtdb_value::unit_digest::UnitAnchorKey>,
}

impl FamilyErase {
    /// A placed resolution must route every closure identity using the issuer's recorded binding.
    pub fn anchor_keys(&self) -> rtdb_value::error::Result<impl Iterator<Item = rtdb_value::unit_digest::UnitAnchorKey> + '_> {
        if self.anchors.len() != self.units.len()
            || self.anchors.iter().map(|anchor| anchor.digest().0).collect::<BTreeSet<_>>() != self.units
        {
            return Err(rtdb_value::error::Anomaly::from_code(
                crate::errors::ERASE_ANCHOR_EVIDENCE, "A placed resolution needs the issuer's R97 anchor cell for each unit",
            ));
        }
        Ok(self.anchors.iter().copied())
    }
}

/// A ledger erase keeps its issuer and source coordinate until it is projected onto a receiving history.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct LedgerBoundary {
    pub issuer: [u8; 16],
    pub version: Version,
    pub time: Timestamp,
    pub target: LedgerTarget,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum LedgerTarget {
    Whole { ordinal: u64 },
    Exact(Arc<BTreeSet<EraseMark>>),
}

/// Every erased `(table, iid)` of a lineage chain, with the latest admission time of an erase that named it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LineageErasures {
    tables: BTreeMap<TableRef, ErasedIids>,
    /// In-memory erases already authored on the receiving history.
    local: BTreeMap<TableRef, ErasedIids>,
    /// The ledger masks after binding their source coordinates to the receiving history.
    projected: Option<Arc<BTreeMap<TableRef, ErasedIids>>>,
    boundaries: BTreeMap<TableRef, BTreeMap<Iid, BTreeSet<LedgerBoundary>>>,
    edep_stamps: BTreeMap<([u8; 16], u64), u64>,
    edep_covers: BTreeMap<([u8; 16], u64, [u8; 32]), rtdb_history::edep::EdepCoverStamp>,
    issuers: BTreeSet<[u8; 16]>,
    /// The erases by unit another database of the chain issued, by issuer and position, each with its units: what the
    /// reading database owes a resolution of its own history.
    family: BTreeMap<([u8; 16], u64), FamilyErase>,
    /// The family erases, by issuer and position, that the reading database's own ledger resolved.
    resolved: BTreeSet<([u8; 16], u64)>,
    /// The units the chain's erases by unit closed, each by its domain-separated digest
    /// (`rtdb_value::unit_digest::UnitDigest`), with each unit's earliest recorded in-flight deadline.
    closed: BTreeMap<[u8; 32], Timestamp>,
    bulk: BTreeMap<([u8; 16], u64), BulkUnitMask>,
    purged_generations: rtdb_value::unit_digest::PurgedGenerations,
    /// The legal deadline (`erase_by`) of each closed unit, the earliest where several erases closed it: the time by which the
    /// physical-removal job must have removed every version of the unit from the database's data and derived files (X20).
    due: BTreeMap<[u8; 32], Timestamp>,
    /// The tables an erase issued by another database of the chain names, each with the latest such erase's `t_e`: no
    /// `Erase` of this database's own log drops their column sketches, which may hold its subjects' values.
    inherited: BTreeMap<TableRef, Timestamp>,
    /// The newest entry read of the reading database's own ledger, and of each other ledger by database id.
    own_read_through: Option<u64>,
    read_through: BTreeMap<[u8; 16], u64>,
    /// The in-flight deadline each erase recorded, by its admission time: the earliest where two share one.
    inflight_until: BTreeMap<Timestamp, Timestamp>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct BulkUnitMask {
    root: [u8; 32],
    units: Arc<[[u8; 32]]>,
    deadline: Timestamp,
}

/// One table's masks: its erased iids, each with the latest erase mark at or below which its versions read as absent,
/// and its exactly erased versions, each with the admission time of the erase that named it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ErasedIids {
    erased: BTreeMap<Iid, EraseMark>,
    versions: BTreeMap<Iid, BTreeMap<EraseMark, (Timestamp, u64)>>,
}

/// Where an erase sits in its database's event order, `(system time, version, ordinal)` compared lexicographically: it covers
/// every version at or below it, so a put later in the same system time re-inserts its entity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub struct EraseMark {
    pub time: Timestamp,
    pub version: u64,
    pub ordinal: u64,
}

impl EraseMark {
    /// Whether this erase covers a version at `system_from` with event ordinal `ordinal`.
    pub fn covers(self, system_from: Timestamp, version: u64, ordinal: u64) -> bool { (system_from, version, ordinal) <= (self.time, self.version, self.ordinal) }
}

/// What a page whose key is lost holds, as its unsealed summary bounds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MissingPage {
    /// The least and greatest iid the page holds.
    pub iids: (Iid, Iid),
    /// The least and greatest system time of its versions.
    pub system_from: (Timestamp, Timestamp),
    /// The least valid-from and greatest valid-to of its versions.
    pub valid: (Timestamp, Timestamp),
}

impl ErasedIids {
    fn erase_through(&mut self, iid: Iid, mark: EraseMark) {
        let latest = self.erased.entry(iid).or_insert(mark);
        *latest = (*latest).max(mark);
    }

    fn erase_version(&mut self, iid: Iid, source: EraseMark, admission: (Timestamp, u64)) {
        let earliest = self.versions.entry(iid).or_default().entry(source).or_insert(admission);
        *earliest = (*earliest).min(admission);
    }

    fn merge(&mut self, other: &Self) {
        for (iid, mark) in other.marks() { self.erase_through(iid, mark); }
        for (iid, source, admission) in other.exact() { self.erase_version(iid, source, admission); }
    }

    /// Whether a non-erase version of `iid` at `system_from` and event ordinal `ordinal` reads as absent. An exactly
    /// erased version is hidden too, so that no reader shows its value; a reader that can, reads it as a tombstone over
    /// its own valid-time slice instead ([`Self::slot`]).
    pub fn hides(&self, iid: Iid, system_from: Timestamp, version: u64, ordinal: u64, _valid: Interval) -> bool {
        self.erases(iid, system_from, version, ordinal)
    }

    /// Whether an erase covers a non-erase version of `iid` at `system_from` and event ordinal `ordinal`, through its
    /// entity or exactly.
    pub fn erases(&self, iid: Iid, system_from: Timestamp, version: u64, ordinal: u64) -> bool {
        self.slot(iid, system_from, version, ordinal).is_some()
    }

    /// What a non-erase version of `iid` at `system_from` and event ordinal `ordinal` reads as once erased: nothing,
    /// where an erase of its entity covers it, and a tombstone over its own valid-time slice, where an erase by unit
    /// named it exactly; `None` where no erase reaches it.
    pub fn slot(&self, iid: Iid, system_from: Timestamp, version: u64, ordinal: u64) -> Option<Slot> {
        if self.erased.get(&iid).is_some_and(|mark| mark.covers(system_from, version, ordinal)) {
            return Some(Slot::Erased);
        }
        self.tombstoned_at(iid, system_from, version, ordinal).map(|_| Slot::Tombstone)
    }

    /// The admission time of the erase that named the version of `iid` at `system_from` and event ordinal `ordinal`
    /// exactly, where one did.
    pub fn tombstoned_at(&self, iid: Iid, system_from: Timestamp, version: u64, ordinal: u64) -> Option<(Timestamp, u64)> {
        self.versions.get(&iid).and_then(|versions| versions.get(&EraseMark { time: system_from, version, ordinal })).copied()
    }

    /// The exactly erased versions of each iid, each with its erase's admission time.
    pub fn exact(&self) -> impl Iterator<Item = (Iid, EraseMark, (Timestamp, u64))> + '_ {
        self.versions.iter().flat_map(|(iid, versions)| versions.iter().map(move |(version, t_e)| (*iid, *version, *t_e)))
    }

    pub fn marks(&self) -> impl Iterator<Item = (Iid, EraseMark)> + '_ {
        self.erased.iter().map(|(iid, mark)| (*iid, *mark))
    }

    pub fn t_e(&self, iid: Iid) -> Option<Timestamp> { self.erased.get(&iid).map(|mark| mark.time) }

    /// The latest erase mark of `iid`, at or below which its versions read as absent.
    pub fn mark(&self, iid: Iid) -> Option<EraseMark> { self.erased.get(&iid).copied() }

    /// The erased iids with their `t_e`.
    pub fn iter(&self) -> impl Iterator<Item = (Iid, Timestamp)> + '_ { self.erased.iter().map(|(iid, mark)| (*iid, mark.time)) }

    pub fn is_empty(&self) -> bool { self.erased.is_empty() && self.versions.is_empty() }

    /// Whether these masks hide every version `page` may hold, so that its lost key is explained.
    /// The summary names only the page's extreme iids, so a page of more than one iid is never explained: an iid between
    /// them may be unmasked.
    fn explain(&self, page: &MissingPage) -> bool {
        let (iid, upper) = page.iids;
        if iid != upper { return false; }
        let (_, newest) = page.system_from;
        self.erased.get(&iid).is_some_and(|mark| mark.covers(newest, u64::MAX, u64::MAX))
    }
}

impl LineageErasures {
    /// The erasures of a chain with no erase, shared so that a snapshot carries them for nothing.
    pub fn none() -> Arc<Self> {
        static NONE: std::sync::OnceLock<Arc<LineageErasures>> = std::sync::OnceLock::new();
        Arc::clone(NONE.get_or_init(|| Arc::new(Self::default())))
    }

    /// Adds one erase's subjects, each covered through its erase's ordinal at the admission time, and its exact versions.
    pub fn add(&mut self, subjects: &ErasedSubjects) {
        for (table, iids) in &subjects.tables {
            for (iid, ordinal) in iids { self.erase_through(table, *iid, EraseMark { time: subjects.t_e, version: subjects.version, ordinal: *ordinal }); }
        }
        for (table, iids) in &subjects.versions {
            for (iid, versions) in iids {
                for version in versions { self.erase_version(table, *iid, *version, (subjects.t_e, subjects.version)); }
            }
        }
    }

    /// Records a ledger entry with its original issuer so a receiving history can bind its source masks.
    pub fn record_boundaries(&mut self, issuer: [u8; 16], subjects: &ErasedSubjects) {
        self.projected = None;
        self.issuers.insert(issuer);
        let version = Version(subjects.version);
        let time = subjects.t_e;
        for (table, iids) in &subjects.tables {
            let boundaries = self.boundaries.entry(table.clone()).or_default();
            for (&iid, &ordinal) in iids {
                self.tables.entry(table.clone()).or_default()
                    .erase_through(iid, EraseMark { time, version: version.0, ordinal });
                boundaries.entry(iid).or_default().insert(LedgerBoundary {
                    issuer, version, time, target: LedgerTarget::Whole { ordinal },
                });
            }
        }
        for (table, iids) in &subjects.versions {
            let boundaries = self.boundaries.entry(table.clone()).or_default();
            for (&iid, exact) in iids {
                let masks = self.tables.entry(table.clone()).or_default();
                for &source in exact { masks.erase_version(iid, source, (time, version.0)); }
                boundaries.entry(iid).or_default().insert(LedgerBoundary {
                    issuer, version, time, target: LedgerTarget::Exact(Arc::new(exact.clone())),
                });
            }
        }
    }

    pub fn boundaries(&self, table: &TableRef) -> Option<&BTreeMap<Iid, BTreeSet<LedgerBoundary>>> {
        self.boundaries.get(table)
    }

    /// Retains the stamp of the ledger entry whose mask this admission holds.
    pub fn record_edep_stamp(&mut self, issuer: [u8; 16], version: u64, stamp: u64) {
        let value = self.edep_stamps.entry((issuer, version)).or_insert(stamp);
        *value = (*value).max(stamp);
    }

    pub fn edep_stamp(&self, issuer: [u8; 16], version: u64) -> Option<u64> {
        self.edep_stamps.get(&(issuer, version)).copied()
    }

    /// The coarse owner contribution of the family mask captured at admission.
    pub fn admitted_edep(&self) -> Option<u64> {
        self.edep_stamps.values().copied().max()
    }

    /// Keep each authenticated ledger contribution through projection and rewind of the owner history.
    pub fn record_edep_cover(&mut self, issuer: [u8; 16], version: u64, stamp: rtdb_history::edep::EdepCoverStamp) {
        self.edep_covers.insert((issuer, version, stamp.commitment()), stamp);
    }

    pub fn admitted_edep_covers(&self) -> impl Iterator<Item = &rtdb_history::edep::EdepCoverStamp> {
        self.edep_covers.values()
    }

    pub fn edep_cover(&self, issuer: [u8; 16], version: u64) -> rtdb_value::error::Result<Option<rtdb_history::edep::EdepCoverStamp>> {
        let entries = self.edep_covers.range((issuer, version, [0; 32])..=(issuer, version, [u8::MAX; 32]));
        rtdb_history::edep::EdepCoverStamp::join_all(entries.map(|(_, stamp)| stamp))
    }

    /// Projects the issuer's source marks into one receiving history, including its whole-row tie boundary.
    /// An exact mark can only name a source in the common prefix.
    pub fn on_history(
        &self, receiving: [u8; 16], shared_prefix: impl Fn([u8; 16]) -> Option<u64>,
        reflection: impl Fn([u8; 16], u64) -> Option<Version>,
    ) -> Cow<'_, Self> {
        let has_foreign = self.issuers.iter().any(|issuer| *issuer != receiving);
        if !has_foreign && self.projected.is_none() { return Cow::Borrowed(self); }
        let mut next = self.clone();
        if !has_foreign {
            next.projected = None;
            return Cow::Owned(next);
        }
        let mut tables = self.local.clone();
        for (table, rows) in &self.boundaries {
            let masks = tables.entry(table.clone()).or_default();
            for (&iid, boundaries) in rows {
                for boundary in boundaries {
                    let common = if boundary.issuer == receiving { Some(u64::MAX) } else { shared_prefix(boundary.issuer) };
                    match &boundary.target {
                        LedgerTarget::Whole { ordinal } => {
                            let time = boundary.time;
                            let mark = if common.is_some_and(|through| boundary.version.0 <= through) {
                                EraseMark { time, version: boundary.version.0, ordinal: *ordinal }
                            } else if let Some(at) = reflection(boundary.issuer, boundary.version.0) {
                                if let Some(previous) = at.0.checked_sub(1) {
                                    EraseMark { time, version: previous, ordinal: u64::MAX }
                                } else {
                                    let Some(previous) = time.0.checked_sub(1) else { continue };
                                    EraseMark { time: Timestamp(previous), version: u64::MAX, ordinal: u64::MAX }
                                }
                            } else {
                                EraseMark { time, version: u64::MAX, ordinal: u64::MAX }
                            };
                            masks.erase_through(iid, mark);
                        }
                        LedgerTarget::Exact(exact) => {
                            for &source in exact.iter().filter(|source| common.is_some_and(|through| source.version <= through)) {
                                let admission = reflection(boundary.issuer, boundary.version.0).unwrap_or(boundary.version);
                                masks.erase_version(iid, source, (boundary.time, admission.0));
                            }
                        }
                    }
                }
            }
        }
        next.projected = Some(Arc::new(tables));
        Cow::Owned(next)
    }

    /// Closes `units` under the bound recorded on the erase that closed them.
    pub fn close_units(&mut self, units: impl IntoIterator<Item = [u8; 32]>, deadline: Timestamp) {
        for unit in units {
            let earliest = self.closed.entry(unit).or_insert(deadline);
            *earliest = (*earliest).min(deadline);
        }
    }

    pub fn close_bulk(
        &mut self, issuer: [u8; 16], position: u64, root: [u8; 32], units: Arc<[[u8; 32]]>, deadline: Timestamp,
    ) {
        self.bulk.entry((issuer, position)).or_insert(BulkUnitMask { root, units, deadline });
    }

    /// Records the legal deadline `erase_by` of the erase that closed `units`; the earliest is kept.
    pub fn due_units(&mut self, units: impl IntoIterator<Item = [u8; 32]>, erase_by: Timestamp) {
        for unit in units {
            let earliest = self.due.entry(unit).or_insert(erase_by);
            *earliest = (*earliest).min(erase_by);
        }
    }

    /// Every closed unit with the legal deadline of the erase that closed it, ascending by unit.
    pub fn closed_due(&self) -> impl Iterator<Item = ([u8; 32], Timestamp)> + '_ { self.due.iter().map(|(unit, due)| (*unit, *due)) }

    /// Whether an erase of the chain closed the unit whose digest is `unit`.
    pub fn closes(&self, unit: &[u8; 32]) -> bool {
        self.closed.contains_key(unit) || self.bulk.values().any(|mask| mask.units.binary_search(unit).is_ok())
    }

    /// Whether a lineage closure can stand in for the local anchor's closure.
    /// An inherited mask still awaiting its member resolution cannot close the member's anchor.
    pub fn closes_on_member(&self, unit: &[u8; 32]) -> bool {
        self.closed.contains_key(unit) && !self.family.iter().any(|(key, erase)| {
            !self.resolved.contains(key) && erase.units.contains(unit)
        })
    }

    pub fn has_closed_units(&self) -> bool { !self.closed.is_empty() || !self.bulk.is_empty() }

    pub fn closed_units(&self) -> impl Iterator<Item = [u8; 32]> + '_ {
        let bulk_units = (!self.bulk.is_empty()).then(|| {
            self.closed.keys().copied().chain(self.bulk.values().flat_map(|mask| mask.units.iter().copied()))
                .collect::<BTreeSet<_>>()
        });
        self.closed.keys().copied().take(if bulk_units.is_none() { self.closed.len() } else { 0 })
            .chain(bulk_units.into_iter().flatten())
    }

    /// An inherited mask can reach versions beyond the coordinates in the issuer's ledger.
    pub fn has_inherited_unit_masks(&self) -> bool { !self.family.is_empty() || !self.bulk.is_empty() }

    /// An inherited mask has no position on the receiving member's feed.
    pub fn inherited_unit_masks_advanced_since(&self, captured: &Self) -> bool {
        self.family.keys().any(|erase| !captured.family.contains_key(erase)) || self.bulk_advanced_since(captured)
    }

    /// Records the erase by unit `issuer` issued at `position`, closing `units`: an entry of a ledger read as the
    /// issuer's, not as a resolution of another's. Records nothing for an erase that closed no unit.
    pub fn issue_family(&mut self, issuer: [u8; 16], position: u64, units: impl IntoIterator<Item = [u8; 32]>) {
        let units: BTreeSet<[u8; 32]> = units.into_iter().collect();
        if !units.is_empty() {
            self.family.entry((issuer, position))
                .or_insert_with(|| FamilyErase { issuer, position, units: BTreeSet::new(), anchors: BTreeSet::new() })
                .units.extend(units);
        }
    }

    /// Retains the routing keys alongside an issued erase's exact closure identities.
    pub fn bind_family_anchors(
        &mut self, issuer: [u8; 16], position: u64,
        anchors: impl IntoIterator<Item = rtdb_value::unit_digest::UnitAnchorKey>,
    ) {
        if let Some(erase) = self.family.get_mut(&(issuer, position)) {
            erase.anchors.extend(anchors);
        }
    }

    /// Records that the ledger read resolved the family erase `issuer` issued at `position`.
    pub fn resolve(&mut self, issuer: [u8; 16], position: u64) { self.resolved.insert((issuer, position)); }

    /// The erases by unit another database of the chain issued that the reading database's own ledger has not
    /// resolved yet, oldest issuer position first within each issuer: each still owes the versions of its own history
    /// carrying one of its units their masking and purge.
    pub fn unresolved(&self) -> Vec<FamilyErase> {
        self.family.iter().filter(|(erase, _)| !self.resolved.contains(*erase))
            .map(|(_, erase)| erase.clone())
            .collect()
    }

    /// Whether a captured read missed a unit closure or this member's resolution of a family erase.
    pub fn family_advanced_since(&self, captured: &Self) -> bool {
        self.closed.keys().any(|unit| !captured.closes(unit)) || !self.resolved.is_subset(&captured.resolved)
            || self.bulk_advanced_since(captured)
    }

    fn bulk_advanced_since(&self, captured: &Self) -> bool {
        self.bulk.keys().any(|key| !captured.bulk.contains_key(key))
    }

    /// Commits to the erasure admission a paged read must retain across calls.
    pub fn read_fingerprint(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new_with_prefix(b"rtdb.read/erasure-admission/v1\0");
        digest.update([u8::from(self.own_read_through.is_some())]);
        digest.update(self.own_read_through.unwrap_or_default().to_be_bytes());
        digest.update((self.read_through.len() as u64).to_be_bytes());
        for (database, position) in &self.read_through {
            digest.update(database);
            digest.update(position.to_be_bytes());
        }
        digest.update((self.closed.len() as u64).to_be_bytes());
        for unit in self.closed.keys() { digest.update(unit); }
        digest.update((self.resolved.len() as u64).to_be_bytes());
        for (database, position) in &self.resolved {
            digest.update(database);
            digest.update(position.to_be_bytes());
        }
        if !self.edep_stamps.is_empty() {
            digest.update(b"rtdb.read/edep\0");
            for ((database, version), stamp) in &self.edep_stamps {
                digest.update(database);
                digest.update(version.to_be_bytes());
                digest.update(stamp.to_be_bytes());
            }
        }
        if !self.edep_covers.is_empty() {
            digest.update(b"rtdb.read/edep-cover\0");
            for (database, version, cover) in self.edep_covers.keys() {
                digest.update(database);
                digest.update(version.to_be_bytes());
                digest.update(cover);
            }
        }
        if !self.bulk.is_empty() {
            digest.update(b"rtdb.read/bulk-closure\0");
            for ((issuer, position), mask) in &self.bulk {
                digest.update(issuer);
                digest.update(position.to_be_bytes());
                digest.update(mask.root);
            }
        }
        digest.finalize().into()
    }

    /// Masks exactly the version of `iid` in `table` at `version`, erased by an erase admitted at `t_e`; the earliest
    /// such erase is kept.
    pub fn erase_version(&mut self, table: &TableRef, iid: Iid, version: EraseMark, t_e: (Timestamp, u64)) {
        self.local.entry(table.clone()).or_default().erase_version(iid, version, t_e);
        self.tables.entry(table.clone()).or_default().erase_version(iid, version, t_e);
        if let Some(projected) = &mut self.projected {
            Arc::make_mut(projected).entry(table.clone()).or_default().erase_version(iid, version, t_e);
        }
    }

    /// Masks every version of `iid` in `table` at or below `mark`.
    pub fn erase_through(&mut self, table: &TableRef, iid: Iid, mark: EraseMark) {
        self.local.entry(table.clone()).or_default().erase_through(iid, mark);
        self.tables.entry(table.clone()).or_default().erase_through(iid, mark);
        if let Some(projected) = &mut self.projected {
            Arc::make_mut(projected).entry(table.clone()).or_default().erase_through(iid, mark);
        }
    }

    /// Adds every erase `other`, the reading database's own ledger, holds, and every family erase it resolved.
    pub fn extend(&mut self, other: &Self) {
        self.merge(other);
        self.resolved.extend(other.resolved.iter().copied());
    }

    /// The highest generation of this protection closed by the captured family ledger.
    pub fn purged_generation(&self, protection: &[u8; 32]) -> Option<u64> {
        self.purged_generations.get(protection)
    }

    pub fn close_generations(&mut self, purged: &rtdb_value::unit_digest::PurgedGenerations) {
        self.purged_generations.join(purged);
    }

    /// Adds every mask, closure and in-flight deadline `other` holds.
    fn merge(&mut self, other: &Self) {
        self.close_generations(&other.purged_generations);
        for (&key, mask) in &other.bulk {
            self.bulk.entry(key).or_insert_with(|| mask.clone());
        }
        for (&unit, &deadline) in &other.closed {
            self.close_units([unit], deadline);
        }
        for (&unit, &erase_by) in &other.due {
            self.due_units([unit], erase_by);
        }
        for (t_e, until) in &other.inflight_until {
            self.record_inflight_until(*t_e, *until);
        }
        self.issuers.extend(other.issuers.iter().copied());
        for (&(issuer, version), &stamp) in &other.edep_stamps {
            self.record_edep_stamp(issuer, version, stamp);
        }
        self.edep_covers.extend(other.edep_covers.clone());
        for (table, rows) in &other.boundaries {
            let boundaries = self.boundaries.entry(table.clone()).or_default();
            for (&iid, positions) in rows {
                boundaries.entry(iid).or_default().extend(positions.iter().cloned());
            }
        }
        for (table, iids) in &other.tables { self.tables.entry(table.clone()).or_default().merge(iids); }
        for (table, iids) in &other.local { self.local.entry(table.clone()).or_default().merge(iids); }
        self.projected = None;
    }

    /// Adds every erase `other`, another database's ledger, holds, as erases this database's own log never folds.
    /// Its erases by unit are family erases the reading database owes a resolution, and what it resolved itself is no
    /// resolution of the reading database's own history.
    pub fn extend_inherited(&mut self, other: &Self) {
        self.merge(other);
        for erase in other.family.values() {
            self.issue_family(erase.issuer, erase.position, erase.units.iter().copied());
            self.bind_family_anchors(erase.issuer, erase.position, erase.anchors.iter().copied());
        }
        for (table, iids) in &other.tables {
            let whole = iids.erased.values().map(|mark| mark.time);
            let Some(latest) = whole.chain(iids.exact().map(|(_, _, (t_e, _))| t_e)).max() else { continue };
            let t_e = self.inherited.entry(table.clone()).or_insert(latest);
            *t_e = (*t_e).max(latest);
        }
    }

    /// Records that the reading database's own ledger was read through its newest entry, `newest`.
    pub fn read_own_through(&mut self, newest: Option<u64>) { self.own_read_through = newest; }

    /// The newest entry of the reading database's own ledger these masks were read through; `None` where it was read
    /// holding none, or not read. The fold set a decision is made under names it (SHARD-v2 §5.1 K9).
    pub fn own_read_through_entry(&self) -> Option<u64> { self.own_read_through }

    pub fn ancestor_read_through_entry(&self, database: [u8; 16]) -> Option<u64> {
        self.read_through.get(&database).copied()
    }

    /// The issuer marks actually applied by this captured mask.
    pub fn applied_ledger_mark(&self, database: [u8; 16]) -> super::LedgerMark {
        super::LedgerMark(std::iter::once((database, self.own_read_through))
            .chain(self.read_through.iter().map(|(&issuer, &through)| (issuer, Some(through))))
            .collect())
    }

    /// Records that the ledger of `database`, another of the chain, was read through its newest entry, `newest`.
    pub fn read_through(&mut self, database: [u8; 16], newest: Option<u64>) {
        match newest {
            Some(newest) => { self.read_through.insert(database, newest); }
            None => { self.read_through.remove(&database); }
        }
    }

    /// Records that the erase admitted at `t_e` serves no work opened before it past `until`.
    pub fn record_inflight_until(&mut self, t_e: Timestamp, until: Timestamp) {
        let recorded = self.inflight_until.entry(t_e).or_insert(until);
        *recorded = (*recorded).min(until);
    }

    /// The earliest in-flight deadline of an erase these masks hold and `held` does not: an iid `held` masks through
    /// an earlier `t_e`, or not at all, or `held` has yet to close a unit digest. Each erase's own recorded deadline
    /// counts, and `unrecorded` gives one for a coordinate erase that recorded none.
    pub fn earliest_unheld_deadline(&self, held: &Self, unrecorded: impl Fn(Timestamp) -> Timestamp) -> Option<Timestamp> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let missed_units = self.closed.iter().filter_map(|(unit, deadline)| {
            (!held.closes(unit)).then_some(*deadline)
        });
        let missed_bulk = self.bulk.iter().filter_map(|(key, mask)| {
            (!held.bulk.contains_key(key)).then_some(mask.deadline)
        });
        let missed_units = missed_units.chain(missed_bulk);
        if self.own_read_through == held.own_read_through && self.read_through == held.read_through {
            return missed_units.min();
        }
        let missed_ledger = self.boundaries.iter().flat_map(|(table, rows)| {
            let known = held.boundaries(table);
            rows.iter().flat_map(move |(iid, boundaries)| {
                let known = known.and_then(|rows| rows.get(iid));
                boundaries.iter().filter(move |boundary| known.is_none_or(|known| !known.contains(*boundary)))
            })
        }).map(|boundary| self.inflight_until.get(&boundary.time).copied().unwrap_or_else(|| unrecorded(boundary.time)));
        let mut missed: BTreeSet<(Option<Timestamp>, Timestamp)> = self.tables.iter().flat_map(|(table, iids)| {
            let held = held.tables.get(table);
            iids.marks().filter_map(move |(iid, mark)| {
                let through = held.and_then(|held| held.mark(iid));
                through.is_none_or(|through| through < mark).then_some((through.map(|mark| mark.time), mark.time))
            })
        }).collect();
        // An exact version `held` does not mask is missed since no erase of it at all.
        missed.extend(self.tables.iter().flat_map(|(table, iids)| {
            let held = held.tables.get(table);
            iids.exact().filter(move |(iid, version, _)| held.is_none_or(|held| held.tombstoned_at(*iid, version.time, version.version, version.ordinal).is_none()))
                .map(|(_, _, (t_e, _))| (None, t_e))
        }));
        missed.into_iter().filter_map(|(through, t_e)| {
            let from = through.map_or(Unbounded, Excluded);
            let retained = self.inflight_until.get(&t_e).copied().unwrap_or_else(|| unrecorded(t_e));
            self.inflight_until.range((from, Included(t_e))).map(|(_, until)| *until).chain([retained]).min()
        }).chain(missed_units).chain(missed_ledger).min()
    }

    /// Whether these masks hold the erase at `at` of the reading database's history, which before each fork of
    /// `ancestors` is that ancestor's: the ledger it owes an entry to was read through `at`.
    pub fn hold_erase_at(&self, ancestors: &[Ancestor], at: u64) -> bool {
        let mut owner = None;
        for ancestor in ancestors {
            if at > ancestor.forked_at { break; }
            owner = Some(ancestor.database_id);
        }
        let through = match owner {
            None => self.own_read_through,
            Some(database) => self.read_through.get(&database).copied(),
        };
        through.is_some_and(|through| through >= at)
    }

    /// Whether all loaded ancestor ledgers were folded into a durable derivative.
    pub fn inherited_through(&self, mut applied: impl FnMut([u8; 16]) -> Option<u64>) -> bool {
        self.read_through.iter().all(|(ancestor, version)| applied(*ancestor).is_some_and(|at| at >= *version))
    }

    /// Whether an erase another database issued names `table`, so that its column sketches may hold an erased value.
    pub fn inherits_erase_of(&self, table: &TableRef) -> bool { self.inherited.contains_key(table) }

    /// The latest admission time of an erase another database issued that names `table`.
    pub fn inherited_t_e(&self, table: &TableRef) -> Option<Timestamp> { self.inherited.get(table).copied() }

    /// `table`'s erased iids; `None` while no erase of the chain named the table.
    pub fn table(&self, table: &TableRef) -> Option<&ErasedIids> {
        self.projected.as_deref().unwrap_or(&self.tables).get(table).filter(|iids| !iids.is_empty())
    }

    /// Whether a non-erase version of `iid` in `table` at `system_from` and event ordinal `ordinal`
    /// is erased by this mask.
    pub fn erases(&self, table: &TableRef, iid: Iid, system_from: Timestamp, version: u64, ordinal: u64) -> bool {
        self.table(table).is_some_and(|iids| iids.erases(iid, system_from, version, ordinal))
    }

    /// What a non-erase version of `iid` in `table` at `system_from` and event ordinal `ordinal` reads as once erased;
    /// `None` where no erase reaches it.
    pub fn slot(&self, table: &TableRef, iid: Iid, system_from: Timestamp, version: u64, ordinal: u64) -> Option<Slot> {
        self.table(table).and_then(|iids| iids.slot(iid, system_from, version, ordinal))
    }

    /// Whether a non-erase version of `iid` in `table` at `system_from` and event ordinal `ordinal`, valid over `valid`,
    /// reads as absent.
    pub fn hides(&self, table: &TableRef, iid: Iid, system_from: Timestamp, version: u64, ordinal: u64, valid: Interval) -> bool {
        self.table(table).is_some_and(|iids| iids.hides(iid, system_from, version, ordinal, valid))
    }

    /// Whether the masks hide every version a page of `table` whose key is lost may hold.
    pub fn explains(&self, table: &TableRef, page: &MissingPage) -> bool {
        self.table(table).is_some_and(|iids| iids.explain(page))
    }

    pub fn is_empty(&self) -> bool { self.tables.values().all(ErasedIids::is_empty) && !self.has_closed_units() }

    /// How many subjects, exact versions, feed boundaries and closed units the ledger view holds.
    pub fn subjects(&self) -> usize {
        let masked: usize = self.tables.values().map(|iids| iids.erased.len() + iids.versions.values().map(BTreeMap::len).sum::<usize>()).sum();
        let boundaries: usize = self.boundaries.values().flat_map(BTreeMap::values).flatten().map(|boundary| {
            match &boundary.target {
                LedgerTarget::Whole { .. } => 1,
                LedgerTarget::Exact(sources) => 1 + sources.len(),
            }
        }).sum();
        masked + boundaries + self.closed.len() + self.edep_stamps.len() + self.edep_covers.len() + self.bulk.values().map(|mask| mask.units.len()).sum::<usize>()
    }

    /// One table's erases grouped by mark, each the set of iids whose latest erase it is.
    pub fn by_mark(&self, table: &TableRef) -> BTreeMap<EraseMark, BTreeSet<Iid>> {
        let mut grouped: BTreeMap<EraseMark, BTreeSet<Iid>> = BTreeMap::new();
        for (iid, mark) in self.table(table).into_iter().flat_map(|iids| iids.erased.iter()) {
            grouped.entry(*mark).or_default().insert(*iid);
        }
        grouped
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn erase(t_e: i64, table: &TableRef, iids: &[u8]) -> ErasedSubjects {
        ErasedSubjects { t_e: Timestamp(t_e), version: 0, tables: BTreeMap::from([(table.clone(), iids.iter().map(|byte| (Iid([*byte; 16]), u64::MAX)).collect())]), versions: BTreeMap::new() }
    }

    #[test]
    fn an_iid_reads_absent_through_its_latest_erase_and_present_after_it() {
        let (docs, notes) = (TableRef::new("public", "docs"), TableRef::new("public", "notes"));
        let mut erased = LineageErasures::default();
        erased.add(&erase(10, &docs, &[1, 2]));
        erased.add(&erase(30, &docs, &[2]));
        let mut ancestor = LineageErasures::default();
        ancestor.add(&erase(20, &docs, &[1]));
        erased.extend(&ancestor);
        assert!(!erased.inherits_erase_of(&docs), "a ledger merged as the database's own is not inherited");
        let mut descendant = LineageErasures::default();
        descendant.extend_inherited(&ancestor);
        assert!(descendant.inherits_erase_of(&docs));
        assert!(!descendant.inherits_erase_of(&notes));
        assert_eq!(descendant.inherited_t_e(&docs), Some(Timestamp(20)));
        assert_eq!(erased.inherited_t_e(&docs), None, "a database's own erases are folded from its log");

        let all = Interval::ALL;
        assert!(erased.hides(&docs, Iid([1; 16]), Timestamp(20), 0, 0, all));
        assert!(!erased.hides(&docs, Iid([1; 16]), Timestamp(21), 0, 0, all), "a version after the latest erase is new data");
        assert!(erased.hides(&docs, Iid([2; 16]), Timestamp(30), 0, 0, all));
        assert!(!erased.hides(&docs, Iid([3; 16]), Timestamp(0), 0, 0, all));
        assert!(!erased.hides(&notes, Iid([1; 16]), Timestamp(0), 0, 0, all), "an erase names its table");
        assert_eq!(erased.by_mark(&docs), BTreeMap::from([
            (EraseMark { time: Timestamp(20), version: 0, ordinal: u64::MAX }, BTreeSet::from([Iid([1; 16])])),
            (EraseMark { time: Timestamp(30), version: 0, ordinal: u64::MAX }, BTreeSet::from([Iid([2; 16])])),
        ]));
        assert!(LineageErasures::none().is_empty());
    }

    #[test]
    fn exact_and_whole_erases_distinguish_tied_commits_with_the_same_ordinal() {
        let table = TableRef::new("public", "docs");
        let iid = Iid([1; 16]);
        let time = Timestamp(20);
        let source = EraseMark { time, version: 5, ordinal: 1 };
        let mut masks = LineageErasures::default();
        masks.erase_version(&table, iid, source, (time, 6));
        assert_eq!(masks.slot(&table, iid, time, 5, 1), Some(Slot::Tombstone));
        assert_eq!(masks.slot(&table, iid, time, 7, 1), None);

        masks.erase_through(&table, iid, EraseMark { time, version: 6, ordinal: 0 });
        assert_eq!(masks.slot(&table, iid, time, 5, 1), Some(Slot::Erased));
        assert_eq!(masks.slot(&table, iid, time, 7, 1), None);
    }

    #[test]
    fn whole_ledger_feed_boundaries_keep_each_tied_admission() {
        let table = TableRef::new("public", "docs");
        let iid = Iid([1; 16]);
        let time = Timestamp(20);
        let mut own = LineageErasures::default();
        for version in [5, 6] {
            let subjects = ErasedSubjects {
                t_e: time, version, tables: BTreeMap::from([(table.clone(), BTreeMap::from([(iid, 0)]))]),
                versions: BTreeMap::new(),
            };
            own.record_boundaries([1; 16], &subjects);
        }
        let mut masks = LineageErasures::default();
        masks.extend(&own);
        let expected = [5, 6].map(|version| LedgerBoundary {
            issuer: [1; 16], version: Version(version), time, target: LedgerTarget::Whole { ordinal: 0 },
        });
        assert_eq!(masks.boundaries(&table).unwrap()[&iid], BTreeSet::from(expected.clone()));
        assert_eq!(masks.subjects(), 3);
        let mut descendant = LineageErasures::default();
        descendant.extend_inherited(&own);
        assert_eq!(descendant.boundaries(&table).unwrap()[&iid], BTreeSet::from(expected));
    }

    #[test]
    fn exact_erases_invalidate_at_the_reading_databases_resolution_position() {
        let table = TableRef::new("public", "docs");
        let iid = Iid([1; 16]);
        let version = EraseMark { time: Timestamp(10), version: 0, ordinal: 1 };
        let subjects = ErasedSubjects {
            t_e: Timestamp(20), version: 8, tables: BTreeMap::new(),
            versions: BTreeMap::from([(table.clone(), BTreeMap::from([(iid, BTreeSet::from([version]))]))]),
        };
        let mut ancestor = LineageErasures::default();
        ancestor.record_boundaries([1; 16], &subjects);

        let mut child = LineageErasures::default();
        child.extend_inherited(&ancestor);
        let target = LedgerTarget::Exact(Arc::new(BTreeSet::from([version])));
        let inherited = LedgerBoundary { issuer: [1; 16], version: Version(8), time: Timestamp(20), target: target.clone() };
        assert_eq!(child.boundaries(&table).unwrap()[&iid], BTreeSet::from([inherited.clone()]));
        assert_eq!(child.table(&table).unwrap().tombstoned_at(iid, version.time, version.version, version.ordinal), Some((Timestamp(20), 8)));

        let resolution = ErasedSubjects { t_e: Timestamp(30), version: 11, ..subjects };
        let mut local = LineageErasures::default();
        local.record_boundaries([2; 16], &resolution);
        child.extend(&local);
        let own = LedgerBoundary { issuer: [2; 16], version: Version(11), time: Timestamp(30), target };
        assert_eq!(child.boundaries(&table).unwrap()[&iid], BTreeSet::from([inherited, own]));
        assert_eq!(child.table(&table).unwrap().tombstoned_at(iid, version.time, version.version, version.ordinal), Some((Timestamp(20), 8)));
    }

    #[test]
    fn a_unit_an_ancestors_erase_closed_is_closed_for_every_reader_of_its_ledger_and_no_other_unit_is() {
        let (gone, kept) = ([1; 32], [2; 32]);
        let mut root = LineageErasures::default();
        root.close_units([gone], Timestamp(40));
        assert!(root.closes(&gone));
        assert!(!root.closes(&kept));
        assert!(!root.is_empty(), "an erase that reached no version still closes its unit");
        assert_eq!(root.subjects(), 1, "a closed unit counts toward the read's bound");
        let mut fork = LineageErasures::default();
        fork.extend_inherited(&root);
        assert!(fork.closes(&gone), "a descendant reading the issuer's ledger holds the closure");
        assert!(!fork.closes(&kept));
        let mut own = LineageErasures::default();
        own.extend(&root);
        assert!(own.closes(&gone), "the issuer's own ledger closes it too");
    }

    #[test]
    fn a_new_issuer_boundary_carries_its_deadline_at_an_already_masked_coordinate() {
        let table = TableRef::new("public", "docs");
        let issuer = |id| [id; 16];
        let subjects = erase(20, &table, &[1]);
        let mut held = LineageErasures::default();
        held.record_boundaries(issuer(1), &subjects);
        held.read_through(issuer(1), Some(0));
        held.record_inflight_until(Timestamp(20), Timestamp(60));
        let mut current = held.clone();
        current.record_boundaries(issuer(2), &subjects);
        current.read_through(issuer(2), Some(0));
        current.record_inflight_until(Timestamp(20), Timestamp(50));
        let unrecorded = |_| panic!("a committed boundary carries a recorded deadline");
        assert_eq!(current.earliest_unheld_deadline(&held, unrecorded), Some(Timestamp(50)));
        assert_eq!(current.earliest_unheld_deadline(&current, unrecorded), None);
    }

    #[test]
    fn a_missed_unit_only_erase_uses_the_earliest_recorded_deadline() {
        let (held_unit, missed_unit) = ([1; 32], [2; 32]);
        let mut held = LineageErasures::default();
        held.close_units([held_unit], Timestamp(20));
        let mut ancestor = held.clone();
        ancestor.close_units([missed_unit], Timestamp(40));
        let mut resolution = LineageErasures::default();
        resolution.close_units([missed_unit], Timestamp(60));

        let mut current = resolution.clone();
        current.extend_inherited(&ancestor);
        current.extend(&resolution);
        let unrecorded = |_| panic!("a closed unit always has a recorded deadline");
        assert_eq!(current.earliest_unheld_deadline(&held, unrecorded), Some(Timestamp(40)));
        assert_eq!(current.earliest_unheld_deadline(&current, unrecorded), None);
    }

    #[test]
    fn an_inherited_bulk_mask_has_a_deadline_without_resolving_the_member() {
        let masked = [7; 32];
        let absent = [8; 32];
        let mut issuer = LineageErasures::default();
        issuer.close_bulk([1; 16], 5, [3; 32], vec![masked, [9; 32]].into(), Timestamp(40));

        let held = LineageErasures::default();
        let mut member = held.clone();
        member.extend_inherited(&issuer);

        assert!(member.closes(&masked));
        assert!(!member.closes(&absent));
        assert!(!member.closes_on_member(&masked));
        let unrecorded = |_| panic!("a bulk closure always has a recorded deadline");
        assert_eq!(member.earliest_unheld_deadline(&held, unrecorded), Some(Timestamp(40)));
        assert_eq!(member.earliest_unheld_deadline(&member, unrecorded), None);
    }

    #[test]
    fn a_family_erase_is_owed_by_every_other_member_until_its_own_ledger_resolves_it() {
        let root = [1; 16];
        let (gone, other) = ([7; 32], [8; 32]);
        let mut issued = LineageErasures::default();
        issued.close_units([gone], Timestamp(40));
        issued.issue_family(root, 5, [gone]);
        issued.issue_family(root, 6, []);
        let mut own = LineageErasures::default();
        own.extend(&issued);
        assert!(own.unresolved().is_empty(), "the issuer owes no resolution of its own erase");

        let mut fork = LineageErasures::default();
        fork.extend_inherited(&issued);
        assert_eq!(fork.unresolved(), vec![FamilyErase { issuer: root, position: 5, units: BTreeSet::from([gone]), anchors: BTreeSet::new() }],
            "an erase that closed no unit owes nothing");
        assert!(fork.closes(&gone) && !fork.closes_on_member(&gone) && !fork.closes(&other));

        let mut parent = LineageErasures::default();
        parent.close_units([gone], Timestamp(50));
        parent.resolve(root, 5);
        let mut grandchild = LineageErasures::default();
        grandchild.extend_inherited(&issued);
        grandchild.extend_inherited(&parent);
        assert_eq!(grandchild.unresolved().len(), 1, "an ancestor's resolution covers only the ancestor's own history");

        let mut resolution = LineageErasures::default();
        resolution.close_units([gone], Timestamp(50));
        resolution.resolve(root, 5);
        fork.extend(&resolution);
        assert!(fork.unresolved().is_empty(), "the member's own resolution settles what it owed");
        assert!(fork.closes_on_member(&gone));
    }

    #[test]
    fn a_feed_observes_an_inherited_mask_once_independent_of_member_resolution() {
        let root = [1; 16];
        let mut issuer = LineageErasures::default();
        issuer.issue_family(root, 1, [[7; 32]]);
        let baseline = LineageErasures::default();
        let mut member = baseline.clone();
        member.extend(&issuer);
        assert!(!member.inherited_unit_masks_advanced_since(&baseline));
        member.extend_inherited(&issuer);
        assert!(member.inherited_unit_masks_advanced_since(&baseline));
        let admitted = member.clone();
        member.resolve(root, 1);
        assert!(!member.inherited_unit_masks_advanced_since(&admitted));
    }

    #[test]
    fn an_erase_masks_the_versions_ordered_at_or_below_it_and_keeps_a_later_put_at_its_own_time() {
        let docs = TableRef::new("public", "docs");
        let iid = Iid([1; 16]);
        let mut masks = LineageErasures::default();
        masks.erase_through(&docs, iid, EraseMark { time: Timestamp(32), version: 0, ordinal: 1 });
        let all = Interval::ALL;
        assert!(masks.hides(&docs, iid, Timestamp(32), 0, 0, all), "an earlier ordinal at the erase's time");
        assert!(!masks.hides(&docs, iid, Timestamp(32), 0, 2, all), "a later ordinal at the erase's time re-inserts");
        assert!(masks.hides(&docs, iid, Timestamp(31), 0, u64::MAX, all));
        assert!(!masks.explains(&docs, &MissingPage {
            iids: (iid, iid), system_from: (Timestamp(30), Timestamp(32)), valid: (Timestamp(0), Timestamp(100)),
        }), "a lost page may hold a later put at the erase's time");
    }

    #[test]
    fn a_ledger_erase_masks_through_its_own_ordinal_and_keeps_a_later_put_at_its_time() {
        let docs = TableRef::new("public", "docs");
        let iid = Iid([1; 16]);
        let mut ancestor = LineageErasures::default();
        ancestor.add(&ErasedSubjects { t_e: Timestamp(32), version: 0, tables: BTreeMap::from([(docs.clone(), BTreeMap::from([(iid, 1)]))]), versions: BTreeMap::new() });
        let mut descendant = LineageErasures::default();
        descendant.extend_inherited(&ancestor);
        let all = Interval::ALL;
        assert!(descendant.hides(&docs, iid, Timestamp(32), 0, 0, all), "a put ordered before the erase");
        assert!(!descendant.hides(&docs, iid, Timestamp(32), 0, 2, all), "a put ordered after the erase re-inserts");
        assert_eq!(descendant.by_mark(&docs), BTreeMap::from([(EraseMark { time: Timestamp(32), version: 0, ordinal: 1 }, BTreeSet::from([iid]))]));
    }

    #[test]
    fn an_exact_erase_masks_only_the_versions_it_names_and_tombstones_them_in_place() {
        let docs = TableRef::new("public", "docs");
        let iid = Iid([1; 16]);
        let (kept, erased) = (EraseMark { time: Timestamp(10), version: 0, ordinal: 0 }, EraseMark { time: Timestamp(20), version: 0, ordinal: 3 });
        let subjects = ErasedSubjects {
            t_e: Timestamp(30), version: 0, tables: BTreeMap::new(),
            versions: BTreeMap::from([(docs.clone(), BTreeMap::from([(iid, BTreeSet::from([erased]))]))]),
        };
        assert_eq!(subjects.slot(&docs, iid, erased.time, erased.version, erased.ordinal), Some(Slot::Tombstone));
        assert_eq!(subjects.slot(&docs, iid, kept.time, kept.version, kept.ordinal), None, "a version of the same entity it does not name");
        assert_eq!(subjects.reach(&docs), Some(BTreeMap::from([(iid, u64::MAX)])));
        let mut masks = LineageErasures::default();
        masks.add(&subjects);
        let all = Interval::ALL;
        assert!(masks.hides(&docs, iid, erased.time, erased.version, erased.ordinal, all));
        assert!(!masks.hides(&docs, iid, kept.time, kept.version, kept.ordinal, all));
        assert!(!masks.hides(&docs, iid, Timestamp(40), 0, 0, all), "a later version is new data");
        assert_eq!(masks.slot(&docs, iid, erased.time, erased.version, erased.ordinal), Some(Slot::Tombstone));
        assert_eq!(masks.table(&docs).unwrap().tombstoned_at(iid, erased.time, erased.version, erased.ordinal), Some((Timestamp(30), 0)));
        assert_eq!(masks.subjects(), 1);
        assert!(!masks.explains(&docs, &MissingPage {
            iids: (iid, iid), system_from: (Timestamp(20), Timestamp(20)), valid: (Timestamp(0), Timestamp(100)),
        }), "an exact erase explains no lost page");
        masks.erase_through(&docs, iid, EraseMark { time: Timestamp(50), version: 0, ordinal: u64::MAX });
        assert_eq!(masks.slot(&docs, iid, erased.time, erased.version, erased.ordinal), Some(Slot::Erased), "a later erase of the entity covers it");
    }

    #[test]
    fn an_erase_is_held_once_the_ledger_of_the_database_whose_history_holds_it_was_read_through_it() {
        let (parent, grandparent) = ([1; 16], [2; 16]);
        let ancestors = [Ancestor { database_id: parent, forked_at: 20 }, Ancestor { database_id: grandparent, forked_at: 10 }];
        let mut masks = LineageErasures::default();
        assert!(!masks.hold_erase_at(&ancestors, 30), "no ledger read");
        masks.read_own_through(Some(30));
        masks.read_through(parent, Some(25));
        masks.read_through(grandparent, Some(5));
        assert!(masks.hold_erase_at(&ancestors, 30));
        assert!(!masks.hold_erase_at(&ancestors, 31), "an erase whose entry the own ledger was not read through");
        assert!(masks.hold_erase_at(&ancestors, 15), "before the fork, the parent's history");
        assert!(!masks.hold_erase_at(&ancestors, 8), "before the parent's fork, the grandparent's, read only through 5");
        assert!(!masks.hold_erase_at(&[], 31));
    }

    #[test]
    fn a_lost_page_is_explained_only_where_every_version_it_may_hold_is_masked() {
        let docs = TableRef::new("public", "docs");
        let mut masks = LineageErasures::default();
        masks.add(&erase(20, &docs, &[1, 3]));
        let page = |lower: u8, upper: u8, system_from: (i64, i64), valid: (i64, i64)| MissingPage {
            iids: (Iid([lower; 16]), Iid([upper; 16])),
            system_from: (Timestamp(system_from.0), Timestamp(system_from.1)),
            valid: (Timestamp(valid.0), Timestamp(valid.1)),
        };
        assert!(masks.explains(&docs, &page(1, 1, (5, 20), (0, 100))), "every version of the one iid is erased");
        assert!(!masks.explains(&docs, &page(1, 1, (5, 21), (0, 100))), "a version after the erase is new data");
        assert!(!masks.explains(&docs, &page(1, 3, (5, 20), (0, 100))), "an iid between the extremes may be unmasked");
    }
}

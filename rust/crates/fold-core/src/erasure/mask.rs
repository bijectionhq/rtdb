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
//!
//! An erase whose rows one log record cannot name closes its units first and names the rows in later entries. The issuer
//! then owes its own erase a resolution too ([`LineageErasures::owe_rows`]). The last of those entries resolves it, and
//! each one before it is a part ([`LineageErasures::record_part`]).

use std::{borrow::Cow, collections::{BTreeMap, BTreeSet, HashMap, btree_map::Entry}, convert::Infallible, hash::{BuildHasherDefault, Hasher}, sync::Arc};

use rtdb_storage_encoding::{coord::Version, id::Iid};
use {rtdb_storage_encoding::id::TableRef, rtdb_value::{time::Interval, timestamp::Timestamp}};

use crate::{ancestry::Ancestor, each_step::each_entry};
use super::left_walk::latest_erase;
use super::{bind_step::{Binding, ErasedIids, LedgerBoundary, LedgerTarget, RowBoundaries, Standing}, closed_bounds::{ClosedDependencies, row_bound}, closed_runs::{Asked, RunsOfUnits}, closes_step::{self, Closes}, dependency, dependency_step::{self, Dependency}, held_step::Held, join_step::{admitted_before, all_lacking, earlier, further, join, lacks, later, note, sooner, wider}, left_walk::{LeftInLedger, LeftKey, LeftOut, all_left, first_left}, mark_step::EraseMark, mask_step::{Slot, reaches}, missed_step::{Unrecorded, earliest_in, earliest_of, mark_span, missed_spans, span_deadline}, named_walk::{all_named, any, first_named}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mask_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mask_w38_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mask_w50_step;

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

impl ErasedSubjects {
    /// Restricts exact source names to the version prefix shared with the issuer.
    pub fn within_source_prefix(&self, through: u64) -> Cow<'_, Self> {
        if self.versions.values().flat_map(BTreeMap::values).flatten().all(|mark| mask_step::source_prefix_covers(mark.version, through)) {
            return Cow::Borrowed(self);
        }
        let mut subjects = self.clone();
        subjects.retain_prefix(through);
        Cow::Owned(subjects)
    }

    fn retain_prefix(&mut self, through: u64) {
        self.versions.retain(|_, rows| {
            rows.retain(|_, marks| {
                marks.retain(|mark| mask_step::source_prefix_covers(mark.version, through));
                mask_step::retained_sources(marks.len())
            });
            mask_step::retained_sources(rows.len())
        });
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
        let whole = self.of(table).and_then(|subjects| subjects.get(&iid)).is_some_and(|erased| {
            EraseMark { time: self.t_e, version: self.version, ordinal: *erased }.covers(system_from, version, ordinal)
        });
        let version = EraseMark { time: system_from, version, ordinal };
        let exact = !whole && self.versions_of(table).and_then(|versions| versions.get(&iid)).is_some_and(|versions| versions.contains(&version));
        Slot::for_version(whole, exact)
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
}

/// The entries of one ledger that each name some of the rows an erase by unit ended, before the entry that resolves it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolutionParts {
    /// How many there are. The erase's own entry counts where it owes its rows.
    pub entries: u64,
    /// The legal deadline of the first, which every later one takes.
    pub erase_by: Timestamp,
}

impl RowBoundaries {
    fn retain_before(&mut self, later: impl Fn(&LedgerBoundary) -> bool) -> bool {
        let kept = self.without(later);
        let retain = mask_step::row_boundary_retention(kept.as_ref().map_or(0, |b| b.len()));
        if let Some(kept) = kept { *self = kept; }
        retain == mask_step::RowRetention::Keep
    }

    fn insert(&mut self, boundary: LedgerBoundary) {
        if let Some(at) = mask_w50_step::insertion(self.0.binary_search(&boundary), self.0.len()) {
            let mut boundaries = self.0.to_vec();
            boundaries.insert(at, boundary);
            self.0 = boundaries.into();
        }
    }

    /// The boundaries that `leave` does not name, or none where it names all of them.
    fn without(&self, leave: impl Fn(&LedgerBoundary) -> bool) -> Option<Self> {
        let kept: Vec<_> = self.0.iter().filter(|boundary| !leave(boundary)).cloned().collect();
        (!kept.is_empty()).then(|| Self(kept.into()))
    }
}

impl From<LedgerBoundary> for RowBoundaries {
    fn from(boundary: LedgerBoundary) -> Self { Self(Arc::new([boundary])) }
}

impl std::ops::Deref for RowBoundaries {
    type Target = [LedgerBoundary];

    fn deref(&self) -> &[LedgerBoundary] { &self.0 }
}

impl<'a> IntoIterator for &'a RowBoundaries {
    type Item = &'a LedgerBoundary;
    type IntoIter = std::slice::Iter<'a, LedgerBoundary>;

    fn into_iter(self) -> Self::IntoIter { self.0.iter() }
}

fn name_row(rows: &mut BTreeMap<Iid, RowBoundaries>, iid: Iid, boundary: LedgerBoundary) {
    match rows.entry(iid) {
        Entry::Vacant(row) => { row.insert(boundary.into()); }
        Entry::Occupied(mut row) => row.get_mut().insert(boundary),
    }
}

/// The units of one erase, ascending, in one allocation that every copy of the masks shares. Most erases close one unit, and a
/// set of its own would spend a whole node on it in every copy.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct ClosedKeys(Arc<[[u8; 32]]>);

impl ClosedKeys {
    fn from_units(units: impl IntoIterator<Item = [u8; 32]>) -> Option<Self> {
        let mut units = units.into_iter();
        let first = units.next()?;
        let Some(second) = units.next() else { return Some(Self(Arc::new([first]))); };
        let mut keys: Vec<_> = [first, second].into_iter().chain(units).collect();
        keys.sort_unstable();
        keys.dedup();
        Some(Self(keys.into()))
    }

    /// Both lists are strictly ascending. Keep a shared list if it already contains the union.
    fn join(&mut self, other: &Self) {
        if self.0.is_empty() { self.0 = Arc::clone(&other.0); return; }
        if other.0.is_empty() || self.0 == other.0 { return; }
        let mut joined = Vec::with_capacity(self.0.len() + other.0.len());
        let mut held = self.0.iter().copied().peekable();
        for unit in other.0.iter() {
            while let Some(before) = held.next_if(|key| key < unit) { joined.push(before); }
            if held.peek() != Some(unit) { joined.push(*unit); }
        }
        joined.extend(held);
        if joined.len() == self.0.len() { return; }
        self.0 = if joined.len() == other.0.len() { Arc::clone(&other.0) } else { joined.into() };
    }

    fn contains(&self, unit: &[u8; 32]) -> bool { self.0.binary_search(unit).is_ok() }
}

/// Every erased `(table, iid)` of a lineage chain, with the latest admission time of an erase that named it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LineageErasures {
    tables: BTreeMap<TableRef, ErasedIids>,
    /// In-memory erases already authored on the receiving history.
    local: BTreeMap<TableRef, ErasedIids>,
    /// The ledger masks after binding their source coordinates to the receiving history.
    projected: Option<Arc<BTreeMap<TableRef, ErasedIids>>>,
    boundaries: BTreeMap<TableRef, BTreeMap<Iid, RowBoundaries>>,
    /// Every ledger entry read, by issuer and version, whatever it reached.
    entries: BTreeSet<([u8; 16], Version)>,
    /// Where each entry stands on the receiving history, once bound to it.
    projected_entries: Option<Arc<BTreeMap<([u8; 16], Version), Standing>>>,
    dependents: Dependents,
    closure_stamp: ClosureStamp,
    issuers: BTreeSet<[u8; 16]>,
    /// The erases by unit another database of the chain issued, by issuer and position, each with its units: what the
    /// reading database owes a resolution of its own history.
    family: BTreeMap<([u8; 16], u64), ClosedKeys>,
    /// The legal deadline of each of them, which every resolution of it takes.
    family_due: BTreeMap<([u8; 16], u64), Timestamp>,
    /// First local resolution version for each (issuer, issuer position) in the member’s own ledger.
    resolved: BTreeMap<([u8; 16], u64), Version>,
    /// The erases by unit whose own entry left rows to later ones, by issuer and position.
    rows_owed: BTreeSet<([u8; 16], u64)>,
    /// The same erases, and those whose rows are all named since: at its own version none of them named every row that it hid.
    closings: BTreeSet<([u8; 16], u64)>,
    /// How far each resolution in parts came, by the erase's issuer and position.
    parts: BTreeMap<([u8; 16], u64), ResolutionParts>,
    /// The units the chain's erases by unit closed, each by its domain-separated digest
    /// (`rtdb_storage_encoding::key_id::KeyId`), with each unit's earliest recorded in-flight deadline.
    closed: BTreeMap<[u8; 32], Timestamp>,
    /// The legal deadline (`erase_by`) of each closed unit, the earliest where several erases closed it: the time by which the
    /// physical-removal job must have removed every version of the unit from the database's data and derived files (X20).
    due: BTreeMap<[u8; 32], Timestamp>,
    /// The tables an erase issued by another database of the chain names, each with the latest such erase's `t_e`: no
    /// `Erase` of this database's own log drops their column sketches, which may hold its subjects' values.
    inherited: BTreeMap<TableRef, Timestamp>,
    /// The posting tables in which the whole erases of another database hide nothing ([`Self::for_family_resolution_reads`]).
    found_postings: BTreeSet<TableRef>,
    /// The newest entry read of the reading database's own ledger, and of each other ledger by database id.
    own_read_through: Option<u64>,
    read_through: BTreeMap<[u8; 16], u64>,
    /// The in-flight deadline each erase recorded, by its admission time: the earliest where two share one.
    inflight_until: BTreeMap<Timestamp, Timestamp>,
    /// How far each ledger retired its entries. The rows they erased are gone, and nothing here names them any more.
    retired: BTreeMap<[u8; 16], u64>,
    /// The open runs of each ledger that retired an entry. A ledger without them answers for no unit.
    runs: BTreeMap<[u8; 16], Asked>,
    /// The entries whose rows these masks do not hold, by issuer and table. Whoever asks for such a row reads them first.
    left_out: BTreeMap<LeftKey, LeftOut>,
}

/// Derived from the admission and retired watermarks. Reuse it across
/// borrowed snapshots and history projections. Warming a stamp cannot
/// change the identity or equality of the masks.
#[derive(Clone, Debug, Default)]
struct ClosureStamp {
    admission: std::sync::OnceLock<[u8; 32]>,
    evidence: std::sync::OnceLock<Arc<ClosureEvidence>>,
}

#[derive(Debug)]
struct ClosureEvidence {
    revision: [u8; 32],
    retired: [u8; 32],
    prefixes: Vec<(u16, [u8; 32])>,
}

impl PartialEq for ClosureStamp {
    fn eq(&self, _: &Self) -> bool { true }
}

impl Eq for ClosureStamp {}

#[derive(Default)]
struct RawSuffixHasher(u64);

impl Hasher for RawSuffixHasher {
    #[inline]
    fn finish(&self) -> u64 { self.0 }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        // Bytes 1..33 of a raw dependency suffix are a SHA-256 digest; reading one word XOR the tag byte is uniform and O(1).
        if bytes.len() >= 9 {
            let word = u64::from_ne_bytes([
                bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7], bytes[8],
            ]);
            self.0 = word ^ u64::from(bytes[0]);
        } else {
            let mut h = self.0;
            for &b in bytes {
                h = h.rotate_left(8) ^ u64::from(b);
            }
            self.0 = h;
        }
    }
}

/// Raw suffix bounds matching [`ClosedDependencies`] without `KeyId` double-hashing.
#[derive(Debug, Default)]
struct RawClosedDependencies {
    any: u64,
    named: HashMap<[u8; dependency::RAW_SUFFIX_LEN], u64, BuildHasherDefault<RawSuffixHasher>>,
}

impl RawClosedDependencies {
    fn close_any(&mut self, bound: u64) {
        if self.any < bound { self.any = bound; }
    }

    fn close_named(&mut self, key: [u8; dependency::RAW_SUFFIX_LEN], bound: u64) {
        self.named
            .entry(key)
            .and_modify(|held| {
                if further(*held, bound) { *held = bound; }
            })
            .or_insert(bound);
    }
}

/// What receipt dependencies these masks close ([`dependency`]), derived on first use and dropped by every change.
#[derive(Debug, Default)]
struct Dependents {
    digests: std::sync::OnceLock<ClosedDependencies>,
    raw: std::sync::OnceLock<RawClosedDependencies>,
}

// A derived index: a copy derives its own, and two masks are equal by what they mask.
impl Clone for Dependents {
    fn clone(&self) -> Self { Self::default() }
}

impl PartialEq for Dependents {
    fn eq(&self, _: &Self) -> bool { true }
}

impl Eq for Dependents {}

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
        note(&mut self.erased, iid, mark, wider);
    }

    fn erase_version(&mut self, iid: Iid, source: EraseMark, admission: (Timestamp, u64)) {
        note(&mut self.versions, (iid, source), admission, admitted_before);
    }

    fn merge(&mut self, other: &Self) {
        let Self { erased, versions, taken } = other;
        join(&mut self.taken, taken, later);
        join(&mut self.erased, erased, wider);
        join(&mut self.versions, versions, admitted_before);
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
        let whole = self.erased.get(&iid).is_some_and(|mark| mark.covers(system_from, version, ordinal));
        let exact = !whole && self.tombstoned_at(iid, system_from, version, ordinal).is_some();
        Slot::for_version(whole, exact)
    }

    /// The admission time of the erase that named the version of `iid` at `system_from` and event ordinal `ordinal`
    /// exactly, where one did.
    pub fn tombstoned_at(&self, iid: Iid, system_from: Timestamp, version: u64, ordinal: u64) -> Option<(Timestamp, u64)> {
        self.versions.get(&(iid, EraseMark { time: system_from, version, ordinal })).copied()
    }

    /// Whether an erase named a version of `iid` exactly.
    pub fn names_version_of(&self, iid: Iid) -> bool {
        first_named(&self.versions, iid, None, any).is_some()
    }

    /// The exactly erased versions of each iid, each with its erase's admission time.
    pub fn exact(&self) -> impl Iterator<Item = (Iid, EraseMark, (Timestamp, u64))> + '_ {
        self.versions.iter().map(|(&(iid, version), &t_e)| (iid, version, t_e))
    }

    pub fn marks(&self) -> impl Iterator<Item = (Iid, EraseMark)> + '_ {
        self.erased.iter().map(|(iid, mark)| (*iid, *mark))
    }

    /// The rows reached by either form of erasure, each once.
    pub fn affected_rows(&self) -> impl Iterator<Item = Iid> + '_ {
        let mut last = None;
        let exact = self.versions.keys().map(|&(iid, _)| iid).filter(move |iid| last.replace(*iid) != Some(*iid));
        self.erased.keys().copied().chain(exact.filter(|iid| !self.erased.contains_key(iid)))
    }

    /// The exactly erased versions of `iid`, each with the version of the erase that named it.
    pub fn versions_of(&self, iid: Iid) -> impl Iterator<Item = (EraseMark, u64)> {
        all_named(&self.versions, iid).into_iter()
    }

    pub fn t_e(&self, iid: Iid) -> Option<Timestamp> { self.erased.get(&iid).map(|mark| mark.time) }

    /// The latest erase mark of `iid`, at or below which its versions read as absent.
    pub fn mark(&self, iid: Iid) -> Option<EraseMark> { self.erased.get(&iid).copied() }

    /// The erased iids with their `t_e`.
    pub fn iter(&self) -> impl Iterator<Item = (Iid, Timestamp)> + '_ { self.erased.iter().map(|(iid, mark)| (*iid, mark.time)) }

    pub fn is_empty(&self) -> bool { self.erased.is_empty() && self.versions.is_empty() && self.taken.is_empty() }

    /// Whether these masks hide every version `page` may hold, so that its lost key is explained.
    /// The summary names only the page's extreme iids, so a page of more than one iid is never explained: an iid between
    /// them may be unmasked.
    fn explain(&self, page: &MissingPage) -> bool {
        let (iid, upper) = page.iids;
        let (_, newest) = page.system_from;
        // The erase that took the posting destroyed its key. That happens only after each living member resolved it (Verus area
        // `resolved_posting`), so such a page is met by a member that reads below its own resolution.
        mask_step::missing_page_explained(
            iid == upper,
            self.erased.get(&iid).is_some_and(|mark| mark.covers(newest, u64::MAX, u64::MAX)),
            self.taken.get(&iid).is_some_and(|t_e| newest <= *t_e),
        )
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
            if iids.is_empty() { continue; }
            self.update_local(table, |masks| {
                for (&iid, &ordinal) in iids {
                    masks.erase_through(iid, EraseMark { time: subjects.t_e, version: subjects.version, ordinal });
                }
            });
        }
        self.add_exact(subjects);
    }

    fn add_exact(&mut self, subjects: &ErasedSubjects) {
        for (table, iids) in &subjects.versions {
            if iids.values().all(BTreeSet::is_empty) { continue; }
            self.update_local(table, |masks| {
                for (&iid, versions) in iids {
                    for &version in versions { masks.erase_version(iid, version, (subjects.t_e, subjects.version)); }
                }
            });
        }
    }

    /// Records a ledger entry with its original issuer so a receiving history can bind its source masks.
    pub fn record_boundaries(&mut self, issuer: [u8; 16], subjects: &ErasedSubjects) {
        self.projected = None;
        self.projected_entries = None;
        self.dependents = Dependents::default();
        self.issuers.insert(issuer);
        let version = Version(subjects.version);
        let time = subjects.t_e;
        self.entries.insert((issuer, version));
        for (table, iids) in &subjects.tables {
            let boundaries = self.boundaries.entry(table.clone()).or_default();
            for (&iid, &ordinal) in iids {
                self.tables.entry(table.clone()).or_default()
                    .erase_through(iid, EraseMark { time, version: version.0, ordinal });
                name_row(boundaries, iid, LedgerBoundary { issuer, version, time, target: LedgerTarget::Whole { ordinal } });
            }
        }
        self.record_exact(issuer, subjects);
    }

    fn record_exact(&mut self, issuer: [u8; 16], subjects: &ErasedSubjects) {
        let (version, time) = (Version(subjects.version), subjects.t_e);
        for (table, iids) in &subjects.versions {
            let boundaries = self.boundaries.entry(table.clone()).or_default();
            if iids.is_empty() { continue; }
            let masks = self.tables.entry(table.clone()).or_default();
            for (&iid, exact) in iids {
                for &source in exact { masks.erase_version(iid, source, (time, version.0)); }
                name_row(boundaries, iid, LedgerBoundary {
                    issuer, version, time, target: LedgerTarget::Exact(exact.iter().copied().collect()),
                });
            }
        }
    }

    /// Notes the entry of `issuer` at `position`, an erase at `t_e` that names rows of `tables`, without those rows. All else
    /// that the entry says is recorded as for any other. The masks then hide none of its rows by themselves
    /// ([`Self::left_out`]).
    pub fn leave_out<'t>(&mut self, issuer: [u8; 16], position: u64, t_e: Timestamp, tables: impl IntoIterator<Item = &'t TableRef>) {
        self.projected = None;
        self.projected_entries = None;
        self.dependents = Dependents::default();
        self.issuers.insert(issuer);
        self.entries.insert((issuer, Version(position)));
        for table in tables {
            let left = self.left_out.entry((issuer, table.clone())).or_insert_with(|| LeftOut { t_e, positions: BTreeSet::new() });
            left.record_entry(position, t_e);
        }
    }

    /// The entries that name rows of `tables`, or of any table, which these masks do not hold, by issuer and position.
    pub fn left_out(&self, tables: Option<&BTreeSet<TableRef>>) -> BTreeSet<([u8; 16], u64)> {
        all_left(&self.left_out).into_iter()
            .filter(|(table, _)| mask_step::left_out_table_selected(tables.is_some(), tables.is_some_and(|tables| tables.contains(*table))))
            .map(|(_, left)| (left.issuer, left.position)).collect()
    }

    /// These masks with `rows`, all the rows of `tables` that they left out, or of every table. The caller binds the masks
    /// to its history again ([`Self::on_history`]).
    pub fn with_left_rows(&self, tables: Option<&BTreeSet<TableRef>>, rows: &Self) -> Self {
        let mut whole = self.clone();
        whole.left_out.retain(|(_, table), _| mask_step::left_out_retained_after_fill(tables.is_some(), tables.is_some_and(|tables| tables.contains(table))));
        whole.merge(rows);
        whole
    }

    /// Each entry that names rows of a table which these masks do not hold, with the table.
    pub fn left_rows(&self) -> impl Iterator<Item = (&TableRef, LeftInLedger)> {
        all_left(&self.left_out).into_iter()
    }

    /// The tables with an erased row, whether these masks hold it or left it in the ledger. A table can come twice.
    pub fn erased_tables(&self) -> impl Iterator<Item = &TableRef> {
        self.boundaries.keys().chain(self.left_out.keys().map(|(_, table)| table))
    }

    /// Every row of `table` that an erase named, with what each erase took of it. `asks` says which erases the question is
    /// about. Where these masks left the rows of one of them in the ledger, the answer is that entry: without its rows nobody
    /// can say that no erase named a row.
    pub fn named_rows(
        &self, table: &TableRef, asks: impl Fn(LeftInLedger) -> bool,
    ) -> Result<Option<&BTreeMap<Iid, RowBoundaries>>, LeftInLedger> {
        let left = first_left(&self.left_out, |of, left| of == table && asks(left));
        super::left_step::answered(left, self.boundaries.get(table))
    }

    /// Whether an erase named a row of `table`, whether these masks hold it or left it in the ledger.
    pub fn names_rows_of(&self, table: &TableRef) -> bool {
        mask_step::has_erased_rows_in_table(self.table(table).is_some(), first_left(&self.left_out, |of, _| of == table).is_some())
    }

    /// Whether an erase may have named a version of `iid` exactly. Rows of `table` that were left in the ledger may be `iid`.
    pub fn may_name_version_of(&self, table: &TableRef, iid: Iid) -> bool {
        mask_step::has_erased_rows_in_table(
            self.table(table).is_some_and(|rows| rows.names_version_of(iid)),
            first_left(&self.left_out, |of, _| of == table).is_some(),
        )
    }

    /// These masks without what the erases of `issuer` above `through` name row by row, and those rows; none where they name
    /// none. What another erase names stays masked, and a closed unit stays closed. The caller binds the masks to its
    /// history again ([`Self::on_history`]).
    pub fn without_rows_erased_above(&self, issuer: [u8; 16], through: u64) -> Option<(Self, BTreeMap<TableRef, BTreeSet<Iid>>)> {
        let later = |boundary: &LedgerBoundary| mask_step::boundary_erased_above(boundary.issuer == issuer, boundary.version.0, through);
        let named = Self::collect_rows_erased_above(&self.boundaries, later);
        if named.is_empty() { return None; }
        let mut others = self.clone();
        others.projected = None;
        others.projected_entries = None;
        others.prune_boundaries_above(&named, later);
        Some((others, named))
    }

    fn collect_rows_erased_above(
        boundaries: &BTreeMap<TableRef, BTreeMap<Iid, RowBoundaries>>,
        later: impl Fn(&LedgerBoundary) -> bool + Copy,
    ) -> BTreeMap<TableRef, BTreeSet<Iid>> {
        let mut named = BTreeMap::<TableRef, BTreeSet<Iid>>::new();
        for (table, rows) in boundaries {
            let iids: BTreeSet<Iid> = rows.iter().filter(|(_, boundaries)| boundaries.iter().any(later)).map(|(iid, _)| *iid).collect();
            if !iids.is_empty() { named.insert(table.clone(), iids); }
        }
        named
    }

    fn prune_boundaries_above(
        &mut self,
        named: &BTreeMap<TableRef, BTreeSet<Iid>>,
        later: impl Fn(&LedgerBoundary) -> bool + Copy,
    ) {
        for (table, affected) in named {
            if let Some(rows) = self.boundaries.get_mut(table) {
                for iid in affected {
                    if rows.get_mut(iid).is_some_and(|boundaries| !boundaries.retain_before(later)) {
                        rows.remove(iid);
                    }
                }
            }
        }
    }

    /// Projects the issuer's source marks into one receiving history, including its whole-row tie boundary.
    /// An exact mark can only name a source in the common prefix.
    pub fn on_history(
        &self, receiving: [u8; 16], shared_prefix: impl Fn([u8; 16]) -> Option<u64>,
        reflection: impl Fn([u8; 16], u64) -> Option<Version>,
    ) -> Cow<'_, Self> {
        let has_foreign = self.issuers.iter().any(|issuer| *issuer != receiving);
        match mask_step::history_projection_mode(has_foreign, self.projected.is_some()) {
            mask_step::ProjectionMode::BorrowAsIs => return Cow::Borrowed(self),
            mask_step::ProjectionMode::ClearProjected => {
                let mut next = self.clone();
                next.projected = None;
                next.projected_entries = None;
                return Cow::Owned(next);
            }
            mask_step::ProjectionMode::BindForeign => {}
        }
        self.bind_foreign(receiving, shared_prefix, reflection)
    }

    fn bind_foreign(&self, receiving: [u8; 16], shared_prefix: impl Fn([u8; 16]) -> Option<u64>, reflection: impl Fn([u8; 16], u64) -> Option<Version>) -> Cow<'_, Self> {
        let mut next = self.clone();
        let binding = Binding { receiving, shared: shared_prefix, seen: reflection };
        let Ok(tables) = each_entry(&self.boundaries, self.local.clone(), |mut tables: BTreeMap<TableRef, ErasedIids>, (table, rows)| {
            binding.bind_table(tables.entry(table.clone()).or_default(), rows, self.found_postings.contains(table));
            Ok::<_, Infallible>(tables)
        });
        next.projected = Some(Arc::new(tables));
        next.projected_entries = Some(Arc::new(self.entries.iter()
            .map(|&(issuer, version)| ((issuer, version), binding.standing(issuer, version.0))).collect()));
        Cow::Owned(next)
    }

    /// Closes `units` under the bound recorded on the erase that closed them.
    pub fn close_units(&mut self, units: impl IntoIterator<Item = [u8; 32]>, deadline: Timestamp) {
        self.closure_stamp = ClosureStamp::default();
        for unit in units { note(&mut self.closed, unit, deadline, sooner); }
    }

    /// Records the legal deadline `erase_by` of the erase that closed `units`; the earliest is kept.
    pub fn due_units(&mut self, units: impl IntoIterator<Item = [u8; 32]>, erase_by: Timestamp) {
        for unit in units { note(&mut self.due, unit, erase_by, sooner); }
    }

    /// Every closed unit with the legal deadline of the erase that closed it, ascending by unit.
    pub fn closed_due(&self) -> impl Iterator<Item = ([u8; 32], Timestamp)> + '_ { self.due.iter().map(|(unit, due)| (*unit, *due)) }

    /// Whether an erase of the chain closed the unit whose digest is `unit`.
    pub fn closes(&self, unit: &[u8; 32]) -> Closes {
        closes_step::closes(self.closes_in_memory(unit), self.retired().any(|(issuer, through)| self.asks(issuer, through, unit)))
    }

    /// Whether an erase that is still in memory closed `unit`. This is enough for what stands in the database: an erase leaves
    /// memory only after every version that carried one of its units is gone. Whoever takes a new version asks [`Self::closes`].
    pub fn closes_in_memory(&self, unit: &[u8; 32]) -> bool { self.closed.contains_key(unit) }

    fn asks(&self, issuer: [u8; 16], through: u64, unit: &[u8; 32]) -> bool {
        closes_step::asks(through, self.runs.get(&issuer).map(|runs| (runs.0.through(), runs.0.admits(unit))))
    }

    /// The runs that have to say whether they hold `unit`. `None` where a ledger retired an entry that no open run holds.
    pub fn runs_to_ask(&self, unit: &[u8; 32]) -> Option<Vec<Arc<dyn RunsOfUnits>>> {
        let mut questions = Vec::new();
        for (issuer, retired) in self.retired() {
            let runs = self.runs.get(&issuer)?;
            match closes_step::run_lookup(retired, runs.0.through(), runs.0.admits(unit)) {
                closes_step::RunLookup::Stale => return None,
                closes_step::RunLookup::Skip => {}
                closes_step::RunLookup::Read => questions.push(Arc::clone(&runs.0)),
            }
        }
        Some(questions)
    }

    /// Whether an erase of the chain closed the dependency a receipt recorded at `version` names by `digest` ([`dependency`]).
    /// A unit is closed whatever the order. A row, a table's aggregate and the lineage-wide entry are closed only for a receipt
    /// ordered before the erase, so every later one keeps its answer. An inherited erase this member has not resolved has no
    /// place in its order yet and closes every aggregate. A withheld answer is closed from its own decision on.
    pub fn closes_dependency(&self, digest: &[u8; 32], version: u64) -> bool {
        let held = self.closes_in_memory(digest);
        let entry = dependency::entry_of(digest);
        let (below, owes) = match dependency_step::lookup_dependency(entry, held) {
            Dependency::Withheld => (None, false),
            Dependency::Unresolved => (None, self.has_unresolved()),
            Dependency::Any => (Some(self.dependents().any), self.has_unresolved()),
            Dependency::Named => (self.dependents().named.get(digest).copied(), false),
        };
        dependency_step::closes(entry, held, version, below, owes)
    }

    /// Fast path of [`Self::closes_dependency`] from raw attachment bytes, avoiding SHA-256
    /// hashing for reserved markers, non-closed raw units, and receipts recorded at or above
    /// the latest erase version.
    pub fn closes_raw_dependency(&self, raw: &[u8], version: u64) -> bool {
        use rtdb_storage_encoding::key_id::{KeyId, RECEIPT_DEPENDENCY};

        if let Some(suffix) = raw.strip_prefix(RECEIPT_DEPENDENCY) {
            if let [tag] = *suffix {
                if tag == super::attachment_step::marker_tag(super::attachment_step::Marker::Withheld) {
                    return true;
                }
                if tag == super::attachment_step::marker_tag(super::attachment_step::Marker::Unresolved) {
                    return self.has_unresolved()
                        || (self.has_closed_units() && self.closes_in_memory(&dependency::unresolved_digest()));
                }
                if tag == super::attachment_step::marker_tag(super::attachment_step::Marker::Lineage) {
                    return self.has_unresolved()
                        || version < self.raw_dependents().any
                        || (self.has_closed_units() && self.closes_in_memory(&dependency::any_digest()));
                }
            }
            let raw_deps = self.raw_dependents();
            if version >= raw_deps.any || raw_deps.named.is_empty() {
                return false;
            }
            if let Ok(key) = <[u8; dependency::RAW_SUFFIX_LEN]>::try_from(suffix) {
                return raw_deps.named.get(&key).is_some_and(|&below| version < below);
            }
            let deps = self.dependents();
            return deps.named.get(&KeyId::of(raw).0).is_some_and(|&below| version < below);
        }
        if !self.has_closed_units() {
            return false;
        }
        self.closes_in_memory(&cached_key_id(raw))
    }

    /// Whether `raw` (a non-receipt attachment's raw bytes) is closed in memory,
    /// reusing the thread-local `KeyId` cache to skip repeated SHA-256 hashing.
    pub fn closes_raw_unit(&self, raw: &[u8]) -> bool {
        self.has_closed_units() && self.closes_in_memory(&cached_key_id(raw))
    }

    fn dependents(&self) -> &ClosedDependencies { self.dependents.digests.get_or_init(|| self.closed_dependencies()) }

    fn raw_dependents(&self) -> &RawClosedDependencies { self.dependents.raw.get_or_init(|| self.raw_closed_dependencies()) }
}

const KEY_ID_CACHE_SLOTS: usize = 256;
const KEY_ID_CACHE_MAX_BYTES: usize = 96;

#[derive(Clone, Copy)]
struct KeyIdCacheSlot {
    hash: u64,
    len: u8,
    valid: bool,
    buf: [u8; KEY_ID_CACHE_MAX_BYTES],
    digest: [u8; 32],
}

impl KeyIdCacheSlot {
    const EMPTY: Self = Self {
        hash: 0,
        len: 0,
        valid: false,
        buf: [0; KEY_ID_CACHE_MAX_BYTES],
        digest: [0; 32],
    };
}

fn cached_key_id(raw: &[u8]) -> [u8; 32] {
    use rtdb_storage_encoding::key_id::KeyId;

    if raw.len() > KEY_ID_CACHE_MAX_BYTES {
        return KeyId::of(raw).0;
    }
    const FX_K: u64 = 0x517c_c1b7_2722_0a95;
    let mut h = (raw.len() as u64).wrapping_mul(FX_K);
    let mut rem = raw;
    while rem.len() >= 8 {
        let (chunk, rest) = rem.split_at(8);
        let word = u64::from_ne_bytes([
            chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
        ]);
        h = (h.rotate_left(5) ^ word).wrapping_mul(FX_K);
        rem = rest;
    }
    let mut tail = 0u64;
    for &b in rem {
        tail = (tail << 8) | u64::from(b);
    }
    h = (h.rotate_left(5) ^ tail).wrapping_mul(FX_K);
    let idx = (h as usize) & (KEY_ID_CACHE_SLOTS - 1);
    std::thread_local! {
        static KEY_ID_CACHE: std::cell::RefCell<[KeyIdCacheSlot; KEY_ID_CACHE_SLOTS]> =
            const { std::cell::RefCell::new([KeyIdCacheSlot::EMPTY; KEY_ID_CACHE_SLOTS]) };
    }
    KEY_ID_CACHE.with(|cache| {
        let mut slots = cache.borrow_mut();
        let slot = &mut slots[idx];
        if slot.hash == h && slot.valid && usize::from(slot.len) == raw.len() && &slot.buf[..raw.len()] == raw {
            return slot.digest;
        }
        let digest = KeyId::of(raw).0;
        slot.hash = h;
        slot.len = raw.len() as u8;
        slot.valid = true;
        slot.buf[..raw.len()].copy_from_slice(raw);
        slot.digest = digest;
        digest
    })
}

impl LineageErasures {

    fn entry_standing(&self, issuer: [u8; 16], version: Version) -> Standing {
        let projected = self.projected_entries.as_ref().map(|entries| {
            entries.get(&(issuer, version)).map(|bound| (bound.below, bound.shared))
        });
        let (below, shared) = mask_step::projected_bound(version.0, projected);
        Standing { below, shared }
    }

    fn closed_dependencies(&self) -> ClosedDependencies {
        let standing = |issuer, version: Version| self.entry_standing(issuer, version);
        let mut closed = ClosedDependencies::default();
        for &(issuer, version) in &self.entries { closed.close_any(standing(issuer, version).below); }
        let Ok(closed) = each_entry(&self.boundaries, closed, |mut closed: ClosedDependencies, (table, rows)| {
            let hasher = dependency::TableHasher::new(table);
            closed.close(hasher.digest(None), rows, |iid| hasher.digest(Some(*iid)), |_, row| row_bound(row, &standing));
            Ok::<_, Infallible>(closed)
        });
        // An erase the receiving history authored itself is at its own coordinate.
        let Ok(closed) = each_entry(&self.local, closed, |mut closed: ClosedDependencies, (table, rows)| {
            let hasher = dependency::TableHasher::new(table);
            let aggregate = hasher.digest(None);
            closed.close(aggregate, &rows.erased, |iid| hasher.digest(Some(*iid)), |_, mark| Some(mark.version));
            closed.close(aggregate, &rows.versions, |(iid, _)| hasher.digest(Some(*iid)), |_, &(_, version)| Some(version));
            Ok::<_, Infallible>(closed)
        });
        closed
    }

    fn raw_closed_dependencies(&self) -> RawClosedDependencies {
        let standing = |issuer, version: Version| self.entry_standing(issuer, version);
        let mut closed = RawClosedDependencies::default();
        for &(issuer, version) in &self.entries { closed.close_any(standing(issuer, version).below); }
        for (table, rows) in &self.boundaries {
            let hasher = dependency::TableHasher::new(table);
            let aggregate = hasher.raw_suffix(None);
            for (iid, row) in rows {
                if let Some(bound) = row_bound(row, &standing) {
                    closed.close_any(bound);
                    closed.close_named(aggregate, bound);
                    closed.close_named(hasher.raw_suffix(Some(*iid)), bound);
                }
            }
        }
        for (table, rows) in &self.local {
            let hasher = dependency::TableHasher::new(table);
            let aggregate = hasher.raw_suffix(None);
            for (iid, mark) in &rows.erased {
                let bound = mark.version;
                closed.close_any(bound);
                closed.close_named(aggregate, bound);
                closed.close_named(hasher.raw_suffix(Some(*iid)), bound);
            }
            for ((iid, _), &(_, version)) in &rows.versions {
                closed.close_any(version);
                closed.close_named(aggregate, version);
                closed.close_named(hasher.raw_suffix(Some(*iid)), version);
            }
        }
        closed
    }

    /// Whether a lineage closure can stand in for the local anchor's closure.
    /// An inherited mask still awaiting its member resolution cannot close the member's anchor.
    pub fn closes_on_member(&self, unit: &[u8; 32]) -> bool {
        self.closed.contains_key(unit) && !all_lacking(&self.resolved, &self.family).into_iter().any(|(_, units)| units.contains(unit))
    }

    /// The writer's private read of versions for an exact family resolution.
    /// The inherited unit mask guards delivery immediately. Until the member
    /// records its own erase, the writer still needs to enumerate the versions
    /// that carry those units. Exact row masks still apply.
    ///
    /// The database that ended its versions of a row also erased the row's posting for the unit, whole. The member can hold
    /// other versions of that row under the same key: it wrote the row again after it forked, or it was forked before a restore
    /// in place took back versions that its own history keeps, and the entry of the erase names none of those. So in the tables
    /// that `posts_units` such an erase hides nothing. The exact row masks leave out what the entries name.
    pub fn for_family_resolution_reads(&self, posts_units: impl Fn(&TableRef) -> bool) -> Self {
        let mut masks = self.clone();
        if self.has_unresolved() {
            masks.found_postings = self.erased_tables().filter(|table| posts_units(table)).cloned().collect();
            masks.projected = None;
            masks.projected_entries = None;
        }
        self.open_unresolved(&mut masks);
        masks
    }

    fn open_unresolved(&self, masks: &mut Self) {
        for (key, units) in &self.family {
            if mask_step::family_owed_retained(self.resolved.contains_key(key)) {
                for unit in units.0.iter() {
                    masks.closure_stamp = ClosureStamp::default();
                    masks.closed.remove(unit);
                }
            }
        }
    }

    /// The masks a rewrite makes permanent. An unresolved family erase closes every fold a receipt depends on, but only
    /// until this member resolves it and names the tables it reached. A read withholds those receipts meanwhile. A file
    /// written under the closure would lose the ones the resolution opens again.
    pub fn lasting(&self) -> Cow<'_, Self> {
        if !self.has_unresolved() { return Cow::Borrowed(self); }
        let mut masks = self.clone();
        masks.family.clear();
        Cow::Owned(masks)
    }

    /// The masks of a root written before this member resolved every family erase, which only a recovery without a
    /// writer does. The versions that carry a pending unit stay in its files, so the resolution can still name them.
    /// Every reader of the root hides them by the family mask. Exact row masks still apply.
    pub fn before_resolution(&self, posts_units: impl Fn(&TableRef) -> bool) -> Self {
        self.for_family_resolution_reads(posts_units).lasting().into_owned()
    }

    pub fn has_closed_units(&self) -> bool { !self.closed.is_empty() }

    pub fn closed_units(&self) -> impl Iterator<Item = [u8; 32]> + '_ { self.closed.keys().copied() }

    /// An inherited mask can reach versions beyond the coordinates in the issuer's ledger.
    pub fn has_inherited_unit_masks(&self) -> bool { !self.family.is_empty() }

    /// An inherited mask has no position on the receiving member's feed.
    pub fn inherited_unit_masks_advanced_since(&self, captured: &Self) -> bool {
        lacks(&captured.family, &self.family)
    }

    /// Records the erase by unit `issuer` issued at `position`, closing `units` and due by `erase_by`: an entry of a ledger read as the
    /// issuer's, not as a resolution of another's. Records nothing for an erase that closed no unit.
    pub fn issue_family(&mut self, issuer: [u8; 16], position: u64, erase_by: Timestamp, units: impl IntoIterator<Item = [u8; 32]>) {
        if let Some(keys) = ClosedKeys::from_units(units) {
            self.family.entry((issuer, position)).and_modify(|held| held.join(&keys)).or_insert(keys);
            self.due_family((issuer, position), erase_by);
        }
    }

    fn due_family(&mut self, erase: ([u8; 16], u64), erase_by: Timestamp) {
        note(&mut self.family_due, erase, erase_by, sooner);
    }

    /// The legal deadline of the erase by unit at `position` of `issuer`. It belongs to the erase and not to its units: an
    /// erase that closes an old unit again has a deadline of its own.
    pub fn family_due(&self, issuer: [u8; 16], position: u64) -> Option<Timestamp> {
        self.family_due.get(&(issuer, position)).copied()
    }

    /// Records that the entry of the erase by unit `issuer` issued at `position` closed its units and left rows to later entries. Every
    /// row under them is hidden, and `issuer` itself owes the erase a resolution.
    pub fn owe_rows(&mut self, issuer: [u8; 16], position: u64) {
        self.rows_owed.insert((issuer, position));
        self.closings.insert((issuer, position));
    }

    /// Each erase that closed its units before a record named its rows, by issuer and position, with the version at which the
    /// reading database's own ledger named the last of them.
    pub fn closings(&self) -> impl Iterator<Item = ([u8; 16], u64, Option<Version>)> + '_ {
        self.closings.iter().map(|&(issuer, position)| (issuer, position, self.first_resolution(issuer, position)))
    }

    /// Records an entry due by `erase_by` that names some of the rows the erase at `position` of `issuer` ended.
    pub fn record_part(&mut self, issuer: [u8; 16], position: u64, erase_by: Timestamp) {
        self.join_parts((issuer, position), ResolutionParts { entries: 1, erase_by });
    }

    fn join_parts(&mut self, erase: ([u8; 16], u64), more: ResolutionParts) {
        self.parts.entry(erase).and_modify(|parts| {
            let (entries, due) = mask_step::resolution_parts_join(parts.entries, parts.erase_by.0, more.entries, more.erase_by.0);
            parts.entries = entries;
            parts.erase_by = Timestamp(due);
        }).or_insert(more);
    }

    /// The parts of its resolution of the erase at `position` of `issuer` that the reading database's own ledger holds.
    pub fn resolution_parts(&self, issuer: [u8; 16], position: u64) -> Option<ResolutionParts> {
        self.parts.get(&(issuer, position)).copied()
    }

    /// Records that the ledger read resolved the family erase `issuer` issued at `position`.
    pub fn resolve(&mut self, issuer: [u8; 16], position: u64, local: Version) {
        self.closure_stamp = ClosureStamp::default();
        note(&mut self.resolved, (issuer, position), local, earlier);
    }

    /// The version of the first resolution of the family erase `issuer` issued at `position`. A root recovered at an earlier
    /// cut still owes the erase.
    pub fn first_resolution(&self, issuer: [u8; 16], position: u64) -> Option<Version> {
        self.resolved.get(&(issuer, position)).copied()
    }

    /// Admission needs only the first unpaid key. Keep the unit sets borrowed until a writer takes the work.
    pub fn has_unresolved(&self) -> bool {
        lacks(&self.resolved, &self.family)
    }

    /// The erases by unit another database of the chain issued that the reading database's own ledger has not
    /// resolved yet, oldest issuer position first within each issuer: each still owes the versions of its own history
    /// carrying one of its units their masking and purge. One of its own is among them while its rows are owed.
    pub fn unresolved(&self) -> Vec<FamilyErase> {
        all_lacking(&self.resolved, &self.family).into_iter()
            .map(|(&(issuer, position), units)| FamilyErase { issuer, position, units: units.0.iter().copied().collect() })
            .collect()
    }

    /// Whether a captured read missed a unit closure or this member's resolution of a family erase.
    pub fn family_advanced_since(&self, captured: &Self) -> bool {
        lacks(&captured.closed, &self.closed) || lacks(&captured.resolved, &self.resolved)
    }

    /// Compute once when installing a changed mask. A page at the same
    /// admission reads this commitment without hashing all closed units.
    pub fn closure_revision(&self) -> [u8; 32] {
        self.closure_evidence().revision
    }

    /// Only known disjoint in-memory membership changes can be ignored.
    /// Older runs are opaque, so every retirement invalidates the pass.
    pub fn closure_coverage(&self, scope: &rtdb_domain::closure_scope::ClosureScope) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let evidence = self.closure_evidence();
        let mut stamp = Sha256::new_with_prefix(b"rtdb/lineage/selection/v1\0");
        stamp.update(evidence.retired);
        for (prefix, digest) in &evidence.prefixes {
            if scope.contains_prefix(*prefix) {
                stamp.update(prefix.to_be_bytes());
                stamp.update(digest);
            }
        }
        stamp.finalize().into()
    }

    fn closure_prefixes(&self) -> Vec<(u16, [u8; 32])> {
        use sha2::{Digest, Sha256};
        use rtdb_domain::closure_scope::ClosureScope;
        let mut prefixes = Vec::new();
        let mut keys = self.closed.keys().peekable();
        while let Some(first) = keys.next() {
            let prefix = ClosureScope::prefix(first);
            let mut digest = Sha256::new_with_prefix(first);
            while let Some(unit) = keys.next_if(|unit| mask_w38_step::same_prefix(ClosureScope::prefix(unit), prefix)) {
                digest.update(unit);
            }
            prefixes.push((prefix, digest.finalize().into()));
        }
        prefixes
    }

    fn closure_evidence(&self) -> &ClosureEvidence {
        self.closure_stamp.evidence.get_or_init(|| {
            use sha2::{Digest, Sha256};
            let mut stamp = Sha256::new_with_prefix(b"rtdb/lineage/closure/v1\0");
            stamp.update(self.read_fingerprint());
            let mut retired = Sha256::new_with_prefix(b"rtdb/lineage/retired/v1\0");
            for (issuer, through) in self.retired() {
                stamp.update(issuer);
                stamp.update(through.to_be_bytes());
                retired.update(issuer);
                retired.update(through.to_be_bytes());
                // An opened run can cover more than the retirement floor.
                // Its answers may advance without another floor change.
                let run = self.runs.get(&issuer);
                retired.update([mask_w38_step::run_marker(run.is_some())]);
                if let Some(run) = run { retired.update(run.0.through().to_be_bytes()); }
            }
            // Sorted keys let us finalize one prefix at a time. At most
            // 65536 commitments are shared across clones of this snapshot.
            let prefixes = self.closure_prefixes();
            std::sync::Arc::new(ClosureEvidence {
                revision: stamp.finalize().into(), retired: retired.finalize().into(), prefixes,
            })
        })
    }

    /// Commits to the erasure admission a paged read must retain across calls.
    pub fn read_fingerprint(&self) -> [u8; 32] {
        *self.closure_stamp.admission.get_or_init(|| self.compute_read_fingerprint())
    }

    fn compute_read_fingerprint(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new_with_prefix(b"rtdb.read/erasure-admission/v1\0");
        let (present, own_pos) = mask_step::own_read_header(self.own_read_through);
        digest.update([present]);
        digest.update(own_pos.to_be_bytes());
        digest.update(mask_step::admission_count(self.read_through.len()).to_be_bytes());
        for (database, position) in &self.read_through {
            digest.update(database);
            digest.update(position.to_be_bytes());
        }
        digest.update(mask_step::admission_count(self.closed.len()).to_be_bytes());
        for unit in self.closed.keys() { digest.update(unit); }
        digest.update(mask_step::admission_count(self.resolved.len()).to_be_bytes());
        for (database, position) in self.resolved.keys() {
            digest.update(database);
            digest.update(position.to_be_bytes());
        }
        digest.finalize().into()
    }

    /// Local erases reach both the original ledger view and any bound view of the same history.
    fn update_local(&mut self, table: &TableRef, update: impl Fn(&mut ErasedIids)) {
        self.dependents = Dependents::default();
        let apply = |tables: &mut BTreeMap<TableRef, ErasedIids>| match tables.get_mut(table) {
            Some(masks) => update(masks),
            None => update(tables.entry(table.clone()).or_default()),
        };
        apply(&mut self.local);
        apply(&mut self.tables);
        if let Some(projected) = &mut self.projected { apply(Arc::make_mut(projected)); }
    }

    /// Masks exactly the version of `iid` in `table` at `version`, erased by an erase admitted at `t_e`; the earliest
    /// such erase is kept.
    pub fn erase_version(&mut self, table: &TableRef, iid: Iid, version: EraseMark, t_e: (Timestamp, u64)) {
        self.update_local(table, |masks| masks.erase_version(iid, version, t_e));
    }

    /// Masks every version of `iid` in `table` at or below `mark`.
    pub fn erase_through(&mut self, table: &TableRef, iid: Iid, mark: EraseMark) {
        self.update_local(table, |masks| masks.erase_through(iid, mark));
    }

    /// Adds every erase `other`, the reading database's own ledger, holds, and every family erase it resolved. An erase of its
    /// own is owed a resolution only while its rows are, so it leaves the family erases once an entry resolves it.
    pub fn extend(&mut self, other: &Self) {
        self.merge(other);
        join(&mut self.resolved, &other.resolved, earlier);
        for (&erase, &parts) in &other.parts { self.join_parts(erase, parts); }
        for erase in &other.rows_owed {
            self.rows_owed.insert(*erase);
            if let Some(units) = other.family.get(erase) {
                self.family.entry(*erase).or_default().join(units);
            }
        }
        self.retain_owed();
    }

    fn retain_owed(&mut self) {
        let (family, resolved) = (&mut self.family, &self.resolved);
        self.rows_owed.retain(|erase| {
            let owed = mask_step::family_owed_retained(resolved.contains_key(erase));
            if !owed { family.remove(erase); }
            owed
        });
    }

    /// Records that the ledger of `issuer` retired every entry through `through`.
    pub fn retire_through(&mut self, issuer: [u8; 16], through: u64) {
        self.closure_stamp = ClosureStamp::default();
        note(&mut self.retired, issuer, through, further);
    }

    /// Gives the masks the open runs of `issuer`. The ones that reach further stay.
    pub fn open_runs(&mut self, issuer: [u8; 16], runs: Arc<dyn RunsOfUnits>) {
        if self.runs.get(&issuer).is_some_and(|held|
            !mask_step::open_runs_replaces(held.0.through(), runs.through())) {
            return;
        }
        self.runs.insert(issuer, Asked(runs));
        self.closure_stamp = ClosureStamp::default();
    }

    /// The newest retired entry of each ledger that retired one.
    pub fn retired(&self) -> impl Iterator<Item = ([u8; 16], u64)> + '_ {
        self.retired.iter().map(|(&issuer, &through)| (issuer, through))
    }

    /// Adds every mask, closure and in-flight deadline `other` holds.
    fn merge(&mut self, other: &Self) {
        self.closure_stamp = ClosureStamp::default();
        // Each field is named, so that a new one has to say how it is joined.
        let Self {
            tables, local, boundaries, entries, issuers, family_due, closings, closed, due,
            inflight_until, retired, runs, left_out,
            // Whose family erases and resolutions they are decides here: `extend` and `extend_inherited` join them.
            family: _, resolved: _, rows_owed: _, parts: _, inherited: _,
            // Whoever read a ledger records how far.
            own_read_through: _, read_through: _,
            // Derived for one history, or only for the reads of a resolution.
            projected: _, projected_entries: _, dependents: _, closure_stamp: _, found_postings: _,
        } = other;
        join(&mut self.retired, retired, further);
        for (&issuer, runs) in runs { self.open_runs(issuer, Arc::clone(&runs.0)); }
        join(&mut self.closed, closed, sooner);
        join(&mut self.due, due, sooner);
        join(&mut self.family_due, family_due, sooner);
        join(&mut self.inflight_until, inflight_until, sooner);
        self.issuers.extend(issuers);
        self.merge_boundaries(boundaries);
        Self::merge_tables(&mut self.tables, tables);
        Self::merge_tables(&mut self.local, local);
        self.entries.extend(entries);
        self.projected = None;
        self.projected_entries = None;
        self.dependents = Dependents::default();
        self.closings.extend(closings);
        self.merge_left_out(left_out);
    }

    fn merge_tables(into: &mut BTreeMap<TableRef, ErasedIids>, from: &BTreeMap<TableRef, ErasedIids>) {
        for (table, iids) in from { into.entry(table.clone()).or_default().merge(iids); }
    }

    fn merge_left_out(&mut self, left_out: &BTreeMap<LeftKey, LeftOut>) {
        for ((issuer, table), left) in left_out {
            match self.left_out.entry((*issuer, table.clone())) {
                Entry::Vacant(entry) => { entry.insert(left.clone()); }
                Entry::Occupied(mut entry) => entry.get_mut().join_entries(left),
            }
        }
    }

    fn merge_boundaries(&mut self, boundaries: &BTreeMap<TableRef, BTreeMap<Iid, RowBoundaries>>) {
        for (table, rows) in boundaries {
            let boundaries = self.boundaries.entry(table.clone()).or_default();
            for (&iid, named) in rows {
                match boundaries.entry(iid) {
                    Entry::Vacant(row) => { row.insert(named.clone()); }
                    Entry::Occupied(mut row) => for boundary in named { row.get_mut().insert(boundary.clone()); },
                }
            }
        }
    }

    /// Adds every erase `other`, another database's ledger, holds, as erases this database's own log never folds.
    /// Its erases by unit are family erases the reading database owes a resolution, and what it resolved itself is no
    /// resolution of the reading database's own history.
    pub fn extend_inherited(&mut self, other: &Self) {
        self.merge(other);
        for (&key, units) in &other.family {
            self.family.entry(key).or_default().join(units);
        }
        self.inherit_deadlines(other);
    }

    fn inherit_deadlines(&mut self, other: &Self) {
        for (table, iids) in &other.tables {
            let whole = iids.erased.values().map(|mark| mark.time);
            let Some(latest) = whole.chain(iids.exact().map(|(_, _, (t_e, _))| t_e)).max() else { continue };
            let t_e = self.inherited.entry(table.clone()).or_insert(latest);
            *t_e = latest_erase(*t_e, latest);
        }
        // The time is known without the rows, so no question about a sketch reads the ledger.
        for ((_, table), left) in &other.left_out {
            let t_e = self.inherited.entry(table.clone()).or_insert(left.t_e);
            *t_e = latest_erase(*t_e, left.t_e);
        }
    }

    /// Records that the reading database's own ledger was read through its newest entry, `newest`.
    pub fn read_own_through(&mut self, newest: Option<u64>) {
        self.closure_stamp = ClosureStamp::default();
        self.own_read_through = newest;
    }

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
        self.closure_stamp = ClosureStamp::default();
        match mask_step::read_through_action(newest) {
            mask_step::ReadThroughAction::Set(newest) => { self.read_through.insert(database, newest); }
            mask_step::ReadThroughAction::Remove => { self.read_through.remove(&database); }
        }
    }

    /// Records that the erase admitted at `t_e` serves no work opened before it past `until`.
    pub fn record_inflight_until(&mut self, t_e: Timestamp, until: Timestamp) {
        note(&mut self.inflight_until, t_e, until, sooner);
    }

    /// The latest admission time of an erase of the chain, this database's own included.
    pub fn newest_erase(&self) -> Option<Timestamp> { self.inflight_until.last_key_value().map(|(t_e, _)| *t_e) }

    /// The earliest in-flight deadline of an erase these masks hold and `held` does not: an iid `held` masks through
    /// an earlier `t_e`, or not at all, or `held` has yet to close a unit digest. Each erase's own recorded deadline
    /// counts. Equal high water marks do not identify the contributing boundaries. An erase that `held` lacks and whose rows
    /// these masks left in the ledger refuses, since nobody can say here what it took.
    pub fn earliest_unheld_deadline(&self, held: &Self) -> rtdb_value::error::Result<Option<Timestamp>> {
        if first_left(&self.left_out, |_, left| !held.holds_erase_of(left.issuer, Version(left.position))).is_some() {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::ERASED_SINCE_BASIS,
                "The rows of a missed erase lie in its ledger alone. Re-open the read"));
        }
        self.earliest_missed(held).map_err(|Unrecorded| rtdb_value::error::Anomaly::from_code(crate::errors::ERASED_SINCE_BASIS,
            "The missed erase has no recorded in-flight deadline. Re-open the read"))
    }

    fn earliest_missed(&self, held: &Self) -> Result<Option<Timestamp>, Unrecorded> {
        let recorded = &self.inflight_until;
        let earliest = earliest_of(&self.closed, None, |unit, deadline| Ok((!held.closes_in_memory(unit)).then_some(*deadline)))?;
        let earliest = self.missed_boundaries(held, earliest)?;
        let missed = each_entry(&self.tables, BTreeMap::new(), |mut missed, (table, iids)| {
            let held = held.tables.get(table);
            missed_spans(&mut missed, &iids.erased, |iid, mark| mark_span(*mark, held.and_then(|held| held.mark(*iid))));
            // An exact version `held` does not mask is missed since no erase of it at all.
            missed_spans(&mut missed, &iids.versions, |version, (t_e, _)| {
                (!held.is_some_and(|held| held.versions.contains_key(version))).then_some((None, *t_e))
            });
            Ok::<_, Unrecorded>(missed)
        })?;
        earliest_of(&missed, earliest, |span, ()| span_deadline(recorded, *span).map(Some))
    }

    fn missed_boundaries(&self, held: &Self, earliest: Option<Timestamp>) -> Result<Option<Timestamp>, Unrecorded> {
        let recorded = &self.inflight_until;
        let earliest = each_entry(&self.boundaries, earliest, |earliest, (table, rows)| {
            let known = held.boundaries.get(table);
            earliest_of(rows, earliest, |iid, boundaries| {
                let known = known.and_then(|rows| rows.get(iid));
                earliest_in(boundaries, |boundary| if known.is_some_and(|known| known.contains(boundary)) { Ok(None) } else {
                    recorded.get(&boundary.time).copied().map(Some).ok_or(Unrecorded)
                })
            })
        })?;
        Ok(earliest)
    }

    /// Whether these masks hold the erase that the ledger of `issuer` names at `position`: its entry was read, or the ledger
    /// retired it, and then no file holds a row it erased.
    pub fn holds_erase_of(&self, issuer: [u8; 16], position: Version) -> bool {
        mask_step::holds_erase_verdict(self.entries.contains(&(issuer, position)), self.retired.get(&issuer).copied(), position.0)
    }

    /// Whether these masks hold the erase at `at` of the reading database's history, which before each fork of
    /// `ancestors` is that ancestor's: the ledger it owes an entry to was read through `at`.
    pub fn hold_erase_at(&self, ancestors: &[Ancestor], at: u64) -> bool {
        let through = match Ancestor::holder(ancestors, at).and_then(|owner| ancestors.get(owner)) {
            None => self.own_read_through,
            Some(owner) => self.read_through.get(&owner.database_id).copied(),
        };
        reaches(through, Some(at))
    }

    /// Whether all loaded ancestor ledgers were folded into a durable derivative.
    pub fn inherited_through(&self, mut applied: impl FnMut([u8; 16]) -> Option<u64>) -> bool {
        self.read_through.iter().all(|(ancestor, version)| mask_step::inherited_applied_covers(applied(*ancestor), *version))
    }

    /// Whether an erase another database issued names `table`, so that its column sketches may hold an erased value.
    pub fn inherits_erase_of(&self, table: &TableRef) -> bool { self.inherited.contains_key(table) }

    /// The latest admission time of an erase another database issued that names `table`.
    pub fn inherited_t_e(&self, table: &TableRef) -> Option<Timestamp> { self.inherited.get(table).copied() }

    /// The latest admission time of any erase another database issued. A write decided under these masks takes a later time.
    pub fn latest_inherited(&self) -> Option<Timestamp> { self.inherited.values().max().copied() }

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

    pub fn is_empty(&self) -> bool {
        mask_step::mask_is_empty(self.tables.values().all(ErasedIids::is_empty), self.has_closed_units(), self.left_out.is_empty())
    }

    /// What the ledger view holds, by kind. The tables, the ledgers of the chain and how far each was read or retired are not
    /// counted: no erase adds one without end.
    pub fn held(&self) -> Held {
        let masked: usize = self.tables.values().map(|iids| iids.erased.len() + iids.versions.len()).sum();
        let boundaries: usize = self.boundaries.values().flat_map(BTreeMap::values).flatten().map(|boundary| {
            match &boundary.target {
                LedgerTarget::Whole { .. } => 1,
                LedgerTarget::Exact(sources) => 1 + sources.len(),
            }
        }).sum();
        let left_out: usize = self.left_out.values().map(|left| 1 + left.positions.len()).sum();
        Held {
            rows: masked + boundaries + left_out,
            entries: self.entries.len(),
            closed: self.closed.len(),
            erases: self.family.len(),
            erase_units: self.family.values().map(|units| units.0.len()).sum(),
            resolutions: self.resolved.len(),
            parts: self.parts.len() + self.closings.len(),
        }
    }

    /// [`Self::held`] in subjects, which the limit of a ledger is stated in.
    pub fn subjects(&self) -> usize { self.held().subjects() }

    /// One table's erases grouped by mark, each the set of iids whose latest erase it is.
    #[cfg(test)]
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

    #[test]
    fn fresh_erasure_masks_hide_no_rows_close_no_receipts_and_charge_no_subjects() {
        let masks = ErasedIids::default();
        assert!(masks.erased.is_empty() && masks.versions.is_empty() && masks.taken.is_empty());
        let closed = ClosedDependencies::default();
        assert_eq!(closed.any, 0);
        assert!(closed.named.is_empty());
        let left = LeftOut::default();
        assert_eq!(left.t_e, Timestamp(0));
        assert!(left.positions.is_empty());
        assert_eq!(Held::default(), LineageErasures::default().held());
        assert_eq!(Held::default().subjects(), 0);
    }

    fn erase(t_e: i64, table: &TableRef, iids: &[u8]) -> ErasedSubjects {
        ErasedSubjects { t_e: Timestamp(t_e), version: 0, tables: BTreeMap::from([(table.clone(), iids.iter().map(|byte| (Iid([*byte; 16]), u64::MAX)).collect())]), versions: BTreeMap::new() }
    }

    /// An erase closes the row it names, its table's aggregate and the lineage-wide entry for the receipts before it, and no
    /// others. Negative controls: the receipt at 8 read masked rows, and `other` is a table the erase never named.
    #[test]
    fn an_erase_closes_the_dependencies_of_the_receipts_before_it() {
        let (table, other_table) = (TableRef::new("public", "docs"), TableRef::new("public", "notes"));
        let (row, other) = (Iid([1; 16]), Iid([2; 16]));
        let at = |time, version| EraseMark { time: Timestamp(time), version, ordinal: 0 };
        let subject = |iid| dependency::subject_digest(&table, iid);
        let aggregate = dependency::aggregate_digest(&table);
        let erased = |t_e, version, whole: bool| ErasedSubjects {
            t_e: Timestamp(t_e), version,
            tables: if whole { BTreeMap::from([(table.clone(), BTreeMap::from([(row, 3)]))]) } else { BTreeMap::new() },
            versions: if whole { BTreeMap::new() } else {
                BTreeMap::from([(table.clone(), BTreeMap::from([(row, BTreeSet::from([at(10, 1)]))]))])
            },
        };
        for whole in [true, false] {
            let mut masks = LineageErasures::default();
            assert!(!masks.closes_dependency(&dependency::any_digest(), 1));
            masks.record_boundaries([1; 16], &erased(70, 7, whole));
            for closed in [subject(row), aggregate, dependency::any_digest()] {
                assert!(masks.closes_dependency(&closed, 6));
                for kept in [7, 8] {
                    assert!(!masks.closes_dependency(&closed, kept), "the erase's own receipt and later ones stay");
                }
            }
            assert!(!masks.closes_dependency(&subject(other), 6), "an erase names its rows");
            assert!(!masks.closes_dependency(&dependency::aggregate_digest(&other_table), 6), "and only their tables");
            assert!(!masks.closes_dependency(&dependency::unresolved_digest(), 6), "the issuer owes no resolution");
            masks.record_boundaries([1; 16], &ErasedSubjects { versions: BTreeMap::new(), tables: BTreeMap::new(), ..erased(90, 9, whole) });
            assert!(masks.closes_dependency(&dependency::any_digest(), 8), "the lineage-wide entry follows every erase");
            assert!(!masks.closes_dependency(&aggregate, 8), "an erase that named no row of the table changed no fold over it");
        }
    }

    #[test]
    fn a_withheld_answer_is_closed_whatever_the_ledger_holds() {
        assert!(LineageErasures::default().closes_dependency(&dependency::withheld_digest(), 7));
    }

    /// An erase inherited from another line is ordered at this member's reflection of it, whatever the clocks read. Negative
    /// control: ordered by admission time or by the issuer's version, the receipt at 9 would survive.
    #[test]
    fn an_inherited_erase_closes_dependencies_below_its_reflection() {
        let table = TableRef::new("public", "docs");
        let source = |version| EraseMark { time: Timestamp(10), version, ordinal: 0 };
        let names = |version| BTreeMap::from([(table.clone(), BTreeMap::from([(Iid([1; 16]), BTreeSet::from([source(version)]))]))]);
        let inherit = |versions| {
            let mut issuer = LineageErasures::default();
            issuer.record_boundaries([1; 16], &ErasedSubjects { t_e: Timestamp(70), version: 8, tables: BTreeMap::new(), versions });
            issuer.close_units([[7; 32]], Timestamp(75));
            issuer.issue_family([1; 16], 8, Timestamp(900), [[7; 32]]);
            let mut member = LineageErasures::default();
            member.extend_inherited(&issuer);
            member
        };
        let mut member = inherit(names(3));
        let marker = dependency::unresolved_digest();
        assert!(member.closes_dependency(&marker, 12), "an unresolved family erase closes every aggregate");
        assert!(!member.lasting().closes_dependency(&marker, 12), "a rewrite keeps what the resolution may open again");
        assert!(member.lasting().closes_in_memory(&[7; 32]) && member.lasting().closes_dependency(&dependency::any_digest(), 7),
            "a rewrite applies what stays closed");
        let kept = member.before_resolution(|_| false);
        assert!(!kept.closes_in_memory(&[7; 32]) && !kept.closes_dependency(&marker, 12), "the resolution still has to name what carries the unit");
        // A fork owes some erases from birth, with no entry of a ledger behind them.
        let mut born = LineageErasures::default();
        born.close_units([[7; 32]], Timestamp(75));
        born.issue_family([1; 16], 8, Timestamp(900), [[7; 32]]);
        for masks in [born.for_family_resolution_reads(|_| false), born] {
            assert!(masks.closes_dependency(&marker, 12) && masks.closes_dependency(&dependency::any_digest(), 12));
        }
        assert!(!LineageErasures::default().closes_dependency(&dependency::any_digest(), 0));
        assert!(kept.closes_dependency(&dependency::any_digest(), 7), "what the issuer's entry names stays masked");
        assert_eq!(member.unresolved().len(), 1, "the member still owes the resolution");
        member.resolve([1; 16], 8, Version(10));
        assert!(member.before_resolution(|_| false).closes_in_memory(&[7; 32]), "a resolved unit is masked for good");
        assert!(!member.closes_dependency(&marker, 12));
        let bound = member.on_history([2; 16], |_| Some(5), |_, _| Some(Version(10)));
        let unreflected = member.on_history([2; 16], |_| Some(5), |_, _| None);
        for closed in [dependency::any_digest(), dependency::aggregate_digest(&table)] {
            assert!(bound.closes_dependency(&closed, 9));
            assert!(!bound.closes_dependency(&closed, 10));
            assert!(unreflected.closes_dependency(&closed, 12), "an erase not yet reflected follows every receipt");
        }
        let mut beyond = inherit(names(6));
        beyond.resolve([1; 16], 8, Version(10));
        let beyond = beyond.on_history([2; 16], |_| Some(5), |_, _| Some(Version(10)));
        assert!(!beyond.closes_dependency(&dependency::aggregate_digest(&table), 9),
            "a source past the fork is no row of this history, and the member's own resolution names its own");
    }

    #[test]
    fn batched_local_erases_reach_each_view_and_leave_the_captured_projection_alone() {
        let table = TableRef::new("app", "rows");
        let empty = TableRef::new("app", "empty");
        let source = |version| EraseMark { time: Timestamp(10), version, ordinal: 1 };
        let row = |id| Iid([id; 16]);
        let mut subjects = ErasedSubjects { version: 7, ..erase(40, &table, &[1, 2]) };
        subjects.tables.insert(empty.clone(), BTreeMap::new());
        subjects.versions.insert(empty.clone(), BTreeMap::from([(row(9), BTreeSet::new())]));
        subjects.versions.insert(table.clone(), BTreeMap::from([
            (row(3), BTreeSet::from([source(2), source(3)])), (row(4), BTreeSet::from([source(4)])),
        ]));
        let mut ledger = LineageErasures::default();
        ledger.record_boundaries([1; 16], &erase(1, &table, &[]));
        let mut masks = ledger.on_history([2; 16], |_| Some(1), |_, _| None).into_owned();
        let captured = masks.clone();
        let dependency = dependency::subject_digest(&table, row(3));
        assert!(!masks.closes_dependency(&dependency, 6));
        masks.add(&subjects);
        assert!(masks.closes_dependency(&dependency, 6));
        assert_eq!(masks.local.len(), 1);
        assert_eq!(masks.local, masks.tables);
        assert_eq!(masks.projected.as_deref(), Some(&masks.tables));
        assert_eq!(masks.slot(&table, row(1), Timestamp(20), 5, 0), Some(Slot::Erased));
        assert_eq!(masks.slot(&table, row(3), Timestamp(10), 3, 1), Some(Slot::Tombstone));
        assert_eq!(masks.slot(&table, row(3), Timestamp(10), 4, 1), None);
        assert!(captured.table(&table).is_none());
        let mut recorded = LineageErasures::default();
        recorded.record_boundaries([2; 16], &subjects);
        assert_eq!(recorded.table(&table), masks.table(&table));
        assert_eq!(recorded.named_rows(&table, |_| true).unwrap().unwrap().len(), 4);
    }

    #[test]
    fn the_rows_a_parent_erased_after_a_cut_are_named_without_the_masks_of_any_other_erase() {
        let table = TableRef::new("app", "rows");
        let iid = |id| Iid([id; 16]);
        let whole = |version, ids: &[u8]| ErasedSubjects {
            t_e: Timestamp(version as i64 * 10), version,
            tables: BTreeMap::from([(table.clone(), ids.iter().map(|&id| (iid(id), 0)).collect())]), versions: BTreeMap::new(),
        };
        let mut masks = LineageErasures::default();
        masks.record_boundaries([1; 16], &whole(4, &[1]));
        masks.record_boundaries([1; 16], &whole(8, &[2, 3]));
        masks.record_boundaries([2; 16], &whole(9, &[3, 4]));
        let bound = |masks: &LineageErasures| masks.on_history([3; 16], |_| Some(5), |_, _| None).into_owned();
        let hidden = |masks: &LineageErasures| [1, 2, 3, 4].map(|id| bound(masks).erases(&table, iid(id), Timestamp(10), 1, 0));
        assert_eq!(hidden(&masks), [true; 4]);

        let (others, named) = masks.without_rows_erased_above([1; 16], 5).unwrap();
        assert_eq!(named, BTreeMap::from([(table.clone(), BTreeSet::from([iid(2), iid(3)]))]));
        for id in [1, 4] {
            assert!(Arc::ptr_eq(&masks.boundaries[&table][&iid(id)].0, &others.boundaries[&table][&iid(id)].0));
        }
        assert_eq!(hidden(&others), [true, false, true, true], "a row that another issuer erased too stays hidden");
        assert!(masks.without_rows_erased_above([1; 16], 8).is_none());
    }

    #[test]
    fn merging_left_rows_keeps_the_issuer_and_table_of_each_position() {
        let a = TableRef::new("public", "a");
        let b = TableRef::new("public", "b");
        let mut masks = LineageErasures::default();
        masks.leave_out([1; 16], 9, Timestamp(20), [&a]);
        let mut more = LineageErasures::default();
        more.leave_out([1; 16], 3, Timestamp(10), [&a, &b]);
        more.leave_out([2; 16], 9, Timestamp(30), [&b]);
        masks.extend(&more);
        assert_eq!(masks.left_out(Some(&[a.clone()].into())), [([1; 16], 3), ([1; 16], 9)].into());
        assert_eq!(masks.left_out(Some(&[b.clone()].into())), [([1; 16], 3), ([2; 16], 9)].into());
        let mut receiver = LineageErasures::default();
        receiver.extend_inherited(&masks);
        assert_eq!(receiver.inherited_t_e(&a), Some(Timestamp(20)));
        assert_eq!(receiver.inherited_t_e(&b), Some(Timestamp(30)));
    }

    #[test]
    fn overlapping_ledger_reads_keep_each_left_position_and_the_latest_table_time() {
        let table = TableRef::new("public", "docs");
        let issuer = [3; 16];
        let mut early = LineageErasures::default();
        early.leave_out(issuer, 4, Timestamp(-20), [&table]);
        early.leave_out(issuer, 0, Timestamp(-30), [&table]);
        let mut late = LineageErasures::default();
        late.leave_out(issuer, u64::MAX, Timestamp(-10), [&table]);
        late.leave_out(issuer, 4, Timestamp(-20), [&table]);
        for (first, second) in [(&early, &late), (&late, &early)] {
            let mut merged = LineageErasures::default();
            merged.extend_inherited(first);
            merged.extend_inherited(second);
            merged.extend_inherited(first);
            assert_eq!(merged.left_out(None), [(issuer, 0), (issuer, 4), (issuer, u64::MAX)].into());
            assert_eq!(merged.inherited_t_e(&table), Some(Timestamp(-10)));
            let mut receiver = LineageErasures::default();
            receiver.extend_inherited(&merged);
            assert_eq!(receiver.inherited_t_e(&table), Some(Timestamp(-10)));
        }
    }

    /// Unrun. Masks that left rows in the ledger and read them back are the masks that never did, and before that they still know
    /// each entry and the time of its table.
    #[test]
    fn rows_that_were_left_out_and_read_back_make_the_masks_whole() {
        let (table, other) = (TableRef::new("public", "docs"), TableRef::new("public", "notes"));
        let (old, new) = (ErasedSubjects { version: 4, ..erase(40, &table, &[1]) }, ErasedSubjects { version: 8, ..erase(80, &other, &[2]) });
        let ledger = |record: &dyn Fn(&mut LineageErasures)| {
            let (mut read, mut masks) = (LineageErasures::default(), LineageErasures::default());
            record(&mut read);
            masks.extend_inherited(&read);
            masks
        };
        let whole = ledger(&|read| { read.record_boundaries([1; 16], &old); read.record_boundaries([1; 16], &new); });
        let short = ledger(&|read| { read.leave_out([1; 16], 4, old.t_e, [&table]); read.record_boundaries([1; 16], &new); });

        assert!(short.table(&table).is_none());
        assert_eq!(short.left_out(None), [([1; 16], 4)].into());
        assert!(short.left_out(Some(&[other.clone()].into())).is_empty(), "nothing of this table was left out");
        assert!(short.holds_erase_of([1; 16], Version(4)));
        assert_eq!(short.inherited_t_e(&table), whole.inherited_t_e(&table));

        // Nobody gets a "none" for the table. A question about later erases alone, or of the other table, is answered.
        let left = LeftInLedger { issuer: [1; 16], position: 4 };
        assert_eq!(short.named_rows(&table, |_| true), Err(left));
        assert_eq!(short.named_rows(&table, |left| left.position > 4), Ok(None));
        assert_eq!(short.named_rows(&other, |_| true).unwrap().unwrap().len(), 1);
        assert!(short.names_rows_of(&table) && short.may_name_version_of(&table, Iid([9; 16])));
        assert!(!short.may_name_version_of(&other, Iid([9; 16])));
        assert_eq!(short.erased_tables().collect::<BTreeSet<_>>(), whole.erased_tables().collect::<BTreeSet<_>>());
        // A read that opened without the erase is refused, and one whose masks know of it is not.
        assert_eq!(short.earliest_unheld_deadline(&LineageErasures::default()).unwrap_err().code, crate::errors::ERASED_SINCE_BASIS);
        assert_eq!(short.earliest_unheld_deadline(&short).unwrap(), None);

        let mut rows = LineageErasures::default();
        rows.record_boundaries([1; 16], &old);
        assert_eq!(short.with_left_rows(None, &rows), whole);
        assert_eq!(short.with_left_rows(Some(&[table].into()), &rows), whole);
    }

    /// The issuer erased the posting of the unit and the row whole at version 8. The member forked at 5 and posted the same key
    /// again at 7, before the erase. Its resolution finds both postings. The issuer may have been restored to a cut below 3, and
    /// then its entry does not name the row that the posting at 3 stands for.
    #[test]
    fn a_resolution_finds_every_posting_under_an_ancestors_erase_of_the_same_key() {
        let (postings, other) = (TableRef::new("app", "rows$units"), TableRef::new("app", "rows$places"));
        let iid = Iid([1; 16]);
        let whole = |table: &TableRef| (table.clone(), BTreeMap::from([(iid, 0)]));
        let mut issuer = LineageErasures::default();
        issuer.record_boundaries([1; 16], &ErasedSubjects {
            t_e: Timestamp(70), version: 8, tables: BTreeMap::from([whole(&postings), whole(&other)]), versions: BTreeMap::new(),
        });
        issuer.close_units([[7; 32]], Timestamp(75));
        issuer.issue_family([1; 16], 8, Timestamp(900), [[7; 32]]);
        let mut member = LineageErasures::default();
        member.extend_inherited(&issuer);
        let seen = |masks: &LineageErasures, shared: Option<u64>| {
            let bound = masks.on_history([2; 16], |_| shared, |_, _| None).into_owned();
            let hides = |table, time, version| bound.erases(table, iid, Timestamp(time), version, 0);
            assert!(hides(&other, 60, 7), "another table keeps its mask");
            let page = MissingPage { iids: (iid, iid), system_from: (Timestamp(10), Timestamp(10)), valid: (Timestamp(0), Timestamp(90)) };
            assert!(bound.explains(&postings, &page), "the lost key of a shared page is explained");
            [hides(&postings, 10, 3), hides(&postings, 60, 7)]
        };
        let units = |table: &TableRef| *table == postings;
        assert_eq!(seen(&member, Some(5)), [true, true], "an ordinary read takes the closed posting from neither");
        assert_eq!(seen(&member.for_family_resolution_reads(units), Some(5)), [false, false]);
        assert_eq!(seen(&member.before_resolution(units), Some(5)), [false, false], "a root cut before the resolution keeps them");
        assert_eq!(seen(&member.for_family_resolution_reads(units), None), [false, false], "nothing is shared");
        member.resolve([1; 16], 8, Version(10));
        assert_eq!(seen(&member.for_family_resolution_reads(units), Some(5)), [true, true]);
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
        assert_eq!((descendant.latest_inherited(), erased.latest_inherited()), (Some(Timestamp(20)), None));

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
    fn masks_hold_an_erase_whose_entry_they_read_or_whose_ledger_retired_it() {
        let (issuer, other, table) = ([1; 16], [2; 16], TableRef::new("public", "docs"));
        let mut masks = LineageErasures::default();
        assert!(!masks.holds_erase_of(issuer, Version(4)));
        masks.record_boundaries(issuer, &ErasedSubjects { version: 4, ..erase(10, &table, &[1]) });
        assert!(masks.holds_erase_of(issuer, Version(4)));
        assert!(!masks.holds_erase_of(issuer, Version(0)));
        masks.retire_through(issuer, 0);
        assert!(masks.holds_erase_of(issuer, Version(0)));
        assert!(!masks.holds_erase_of(issuer, Version(5)));
        assert!(!masks.holds_erase_of(other, Version(4)), "a position is one of its own ledger");
        masks.retire_through(other, 4);
        assert!(masks.holds_erase_of(other, Version(3)) && masks.holds_erase_of(other, Version(4)));
        assert!(!masks.holds_erase_of(other, Version(5)));
    }

    #[test]
    fn a_chain_keeps_how_far_each_of_its_ledgers_retired() {
        let (own, parent) = ([1; 16], [2; 16]);
        let mut masks = LineageErasures::default();
        for through in [4, 9, 6] {
            let mut ledger = LineageErasures::default();
            ledger.retire_through(parent, through);
            masks.extend_inherited(&ledger);
        }
        let mut ledger = LineageErasures::default();
        ledger.retire_through(own, 3);
        masks.extend(&ledger);
        assert_eq!(masks.retired().collect::<Vec<_>>(), [(own, 3), (parent, 9)]);
        masks.read_through(parent, Some(0));
        assert!(!masks.inherited_through(|_| None));
        assert!(masks.inherited_through(|_| Some(0)));
        masks.read_through(parent, Some(u64::MAX));
        assert!(!masks.inherited_through(|_| Some(u64::MAX - 1)));
        assert!(masks.inherited_through(|issuer| (issuer == parent).then_some(u64::MAX)));
        masks.read_through(parent, None);
        assert!(masks.inherited_through(|_| None));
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
        assert_eq!(masks.named_rows(&table, |_| true).unwrap().unwrap()[&iid].to_vec(), expected.to_vec());
        assert_eq!(masks.subjects(), 5, "a mask, two boundaries and two entries");
        let mut descendant = LineageErasures::default();
        descendant.extend_inherited(&own);
        assert_eq!(descendant.named_rows(&table, |_| true).unwrap().unwrap()[&iid].to_vec(), expected.to_vec());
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
        let target = LedgerTarget::Exact(Arc::new([version]));
        let inherited = LedgerBoundary { issuer: [1; 16], version: Version(8), time: Timestamp(20), target: target.clone() };
        assert_eq!(child.named_rows(&table, |_| true).unwrap().unwrap()[&iid].to_vec(), [inherited.clone()]);
        assert_eq!(child.table(&table).unwrap().tombstoned_at(iid, version.time, version.version, version.ordinal), Some((Timestamp(20), 8)));

        let resolution = ErasedSubjects { t_e: Timestamp(30), version: 11, ..subjects };
        let mut local = LineageErasures::default();
        local.record_boundaries([2; 16], &resolution);
        child.extend(&local);
        let own = LedgerBoundary { issuer: [2; 16], version: Version(11), time: Timestamp(30), target };
        let mut both = [inherited, own];
        both.sort();
        assert_eq!(child.named_rows(&table, |_| true).unwrap().unwrap()[&iid].to_vec(), both);
        assert_eq!(child.table(&table).unwrap().tombstoned_at(iid, version.time, version.version, version.ordinal), Some((Timestamp(20), 8)));
    }

    #[test]
    fn a_unit_an_ancestors_erase_closed_is_closed_for_every_reader_of_its_ledger_and_no_other_unit_is() {
        let (gone, kept) = ([1; 32], [2; 32]);
        let mut root = LineageErasures::default();
        root.close_units([gone], Timestamp(40));
        assert!(root.closes_in_memory(&gone));
        assert!(!root.closes_in_memory(&kept));
        assert!(!root.is_empty(), "an erase that reached no version still closes its unit");
        assert_eq!(root.subjects(), 1, "a closed unit counts toward the read's bound");
        let mut fork = LineageErasures::default();
        fork.extend_inherited(&root);
        assert!(fork.closes_in_memory(&gone), "a descendant reading the issuer's ledger holds the closure");
        assert!(!fork.closes_in_memory(&kept));
        let mut own = LineageErasures::default();
        own.extend(&root);
        assert!(own.closes_in_memory(&gone), "the issuer's own ledger closes it too");
    }

    /// Runs through one position whose filter admits one unit.
    #[derive(Debug)]
    struct Runs(u64, [u8; 32]);

    impl RunsOfUnits for Runs {
        fn through(&self) -> u64 { self.0 }
        fn admits(&self, unit: &[u8; 32]) -> bool { *unit == self.1 }
        fn ask(&self, unit: &[u8; 32]) -> Option<bool> { Some(self.admits(unit)) }
        fn issuer(&self) -> [u8; 16] { [7; 16] }
        fn kept(&self, unit: &[u8; 32]) -> Option<bool> { self.ask(unit) }
        fn read(&self, unit: [u8; 32]) -> crate::erasure::ReadingPage<'_> { Box::pin(async move { self.ask(&unit) }) }
    }

    /// Unrun.
    #[test]
    fn a_unit_is_open_only_where_each_ledger_that_retired_an_entry_says_so() {
        let (gone, held, other) = ([1; 32], [2; 32], [3; 32]);
        let mut root = LineageErasures::default();
        assert_eq!(root.closes(&other), Closes::Open, "nothing was retired");
        root.close_units([held], Timestamp(40));
        root.retire_through([7; 16], 5);
        assert_eq!((root.closes(&held), root.closes(&other)), (Closes::Closed, Closes::Ask), "no run is open");
        assert!(root.runs_to_ask(&other).is_none());
        root.open_runs([7; 16], Arc::new(Runs(4, gone)));
        assert_eq!(root.closes(&other), Closes::Ask, "the runs end before the retired entry");
        assert!(root.runs_to_ask(&other).is_none());
        assert!(root.runs_to_ask(&gone).is_none());
        root.open_runs([7; 16], Arc::new(Runs(5, gone)));
        root.open_runs([7; 16], Arc::new(Runs(4, other)));
        assert_eq!((root.closes(&gone), root.closes(&other)), (Closes::Ask, Closes::Open), "runs that reach less far replace none");
        assert_eq!((root.runs_to_ask(&gone).unwrap().len(), root.runs_to_ask(&other).unwrap().len()), (1, 0));

        let mut fork = LineageErasures::default();
        fork.retire_through([8; 16], 2);
        fork.extend_inherited(&root);
        assert_eq!(fork.closes(&other), Closes::Ask, "the ledger of the fork itself has no open run");
        assert!(fork.runs_to_ask(&gone).is_none());
        fork.open_runs([8; 16], Arc::new(Runs(1, gone)));
        assert!(fork.runs_to_ask(&gone).is_none());
        fork.open_runs([8; 16], Arc::new(Runs(2, gone)));
        assert_eq!((fork.closes(&other), fork.runs_to_ask(&gone).unwrap().len()), (Closes::Open, 2));
        let scope = rtdb_domain::closure_scope::ClosureScope::new(&[other]);
        let before = fork.closure_coverage(&scope);
        fork.open_runs([8; 16], Arc::new(Runs(3, other)));
        assert_ne!(before, fork.closure_coverage(&scope));
        assert_eq!(fork.runs_to_ask(&gone).unwrap().iter().map(|runs| runs.through()).collect::<Vec<_>>(), [5]);
        assert_eq!(fork.runs_to_ask(&other).unwrap().iter().map(|runs| runs.through()).collect::<Vec<_>>(), [3]);
        assert!(!fork.closes_in_memory(&gone));
    }

    /// Unrun.
    #[test]
    fn every_record_that_an_erase_leaves_in_memory_counts_though_it_named_no_row() {
        let (issuer, unit) = ([1; 16], [7; 32]);
        let mut masks = LineageErasures::default();
        for position in [5, 6] {
            masks.record_boundaries(issuer, &ErasedSubjects { t_e: Timestamp(10), version: position, tables: BTreeMap::new(), versions: BTreeMap::new() });
            masks.close_units([unit], Timestamp(40));
            masks.issue_family(issuer, position, Timestamp(900), [unit]);
        }
        let none = Held::default();
        assert_eq!(masks.held(), Held { entries: 2, closed: 1, erases: 2, erase_units: 2, ..none }, "the second erase closed the unit again");
        masks.owe_rows(issuer, 6);
        masks.record_part(issuer, 6, Timestamp(900));
        masks.resolve(issuer, 6, Version(7));
        assert_eq!(masks.held(), Held { entries: 2, closed: 1, erases: 2, erase_units: 2, resolutions: 1, parts: 2, ..none });
        assert_eq!(masks.subjects(), 10);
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
        assert_eq!(current.earliest_unheld_deadline(&held).unwrap(), Some(Timestamp(50)));
        assert_eq!(current.earliest_unheld_deadline(&current).unwrap(), None);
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
        assert_eq!(current.earliest_unheld_deadline(&held).unwrap(), Some(Timestamp(40)));
        assert_eq!(current.earliest_unheld_deadline(&current).unwrap(), None);
    }

    #[test]
    fn a_family_erase_is_owed_by_every_other_member_until_its_own_ledger_resolves_it() {
        let root = [1; 16];
        let (gone, other) = ([7; 32], [8; 32]);
        let mut issued = LineageErasures::default();
        issued.close_units([gone], Timestamp(40));
        issued.issue_family(root, 5, Timestamp(900), [gone]);
        issued.issue_family(root, 6, Timestamp(900), []);
        let mut own = LineageErasures::default();
        own.extend(&issued);
        assert!(own.unresolved().is_empty(), "the issuer owes no resolution of its own erase");

        let mut fork = LineageErasures::default();
        fork.extend_inherited(&issued);
        assert_eq!(fork.unresolved(), vec![FamilyErase { issuer: root, position: 5, units: BTreeSet::from([gone]) }],
            "an erase that closed no unit owes nothing");
        assert!(fork.closes_in_memory(&gone) && !fork.closes_on_member(&gone) && !fork.closes_in_memory(&other));

        let mut parent = LineageErasures::default();
        parent.close_units([gone], Timestamp(50));
        parent.resolve(root, 5, Version(9));
        let mut grandchild = LineageErasures::default();
        grandchild.extend_inherited(&issued);
        grandchild.extend_inherited(&parent);
        assert_eq!(grandchild.unresolved().len(), 1, "an ancestor's resolution covers only the ancestor's own history");

        let mut resolution = LineageErasures::default();
        resolution.close_units([gone], Timestamp(50));
        resolution.resolve(root, 5, Version(9));
        fork.extend(&resolution);
        assert!(fork.unresolved().is_empty(), "the member's own resolution settles what it owed");
        assert!(fork.closes_on_member(&gone));
    }

    #[test]
    fn an_erase_that_owes_its_rows_is_owed_by_its_issuer_until_the_last_part() {
        let (root, member, gone) = ([1; 16], [2; 16], [7; 32]);
        let mut opened = LineageErasures::default();
        opened.close_units([gone], Timestamp(100));
        opened.issue_family(root, 5, Timestamp(900), [gone]);
        opened.owe_rows(root, 5);
        opened.record_part(root, 5, Timestamp(900));
        let mut issuer = LineageErasures::default();
        issuer.extend(&opened);
        assert!(issuer.closes_in_memory(&gone), "every row under the unit is hidden before one is named");
        assert_eq!(issuer.unresolved(), vec![FamilyErase { issuer: root, position: 5, units: [gone].into() }]);
        assert!(!issuer.for_family_resolution_reads(|_| false).closes_in_memory(&gone), "the parts still find the rows");

        let mut part = LineageErasures::default();
        part.record_part(root, 5, Timestamp(950));
        issuer.extend(&part);
        assert_eq!(issuer.resolution_parts(root, 5), Some(ResolutionParts { entries: 2, erase_by: Timestamp(900) }));
        assert!(issuer.has_unresolved(), "a part resolves nothing");
        assert_eq!(issuer.closings().collect::<Vec<_>>(), [(root, 5, None)]);

        let mut last = LineageErasures::default();
        last.resolve(root, 5, Version(7));
        issuer.extend(&last);
        assert!(!issuer.has_unresolved() && !issuer.has_inherited_unit_masks());
        assert!(issuer.closes_in_memory(&gone));
        assert_eq!(issuer.closings().collect::<Vec<_>>(), [(root, 5, Some(Version(7)))], "a feed still tells of the closing");

        // A member owes its own resolution whatever the issuer's ledger says of the issuer's rows.
        let mut fork = LineageErasures::default();
        fork.extend_inherited(&issuer);
        fork.extend_inherited(&opened);
        assert_eq!(fork.unresolved().len(), 1);
        assert_eq!((fork.family_due(root, 5), fork.family_due(root, 6)), (Some(Timestamp(900)), None));
        assert_eq!(fork.resolution_parts(root, 5), None, "the parts of another ledger are none of its own");
        let mut own = LineageErasures::default();
        own.record_part(root, 5, Timestamp(980));
        fork.extend(&own);
        assert_eq!(fork.resolution_parts(root, 5).map(|parts| parts.entries), Some(1));
        assert!(fork.has_unresolved());
        own.resolve(root, 5, Version(3));
        fork.extend(&own);
        assert!(!fork.has_unresolved());
        assert!(fork.unresolved().iter().all(|erase| erase.issuer != member));
    }

    #[test]
    fn closed_unit_lists_merge_in_order_and_reuse_a_containing_list() {
        let keys = |bits: u8| (0..4u8).filter(move |&i| bits & (1u8 << i) != 0).map(|i| [i; 32]);
        let list = |bits| ClosedKeys::from_units(keys(bits).rev().flat_map(|key| [key, key])).unwrap_or_default();
        assert!(ClosedKeys::from_units([]).is_none());
        assert_eq!(ClosedKeys::from_units([[1; 32]]).unwrap(), list(2));
        for left in 0..16 {
            for right in 0..16 {
                let (mut held, incoming) = (list(left), list(right));
                let original = Arc::clone(&held.0);
                held.join(&incoming);
                assert!(held.0.iter().copied().eq(keys(left | right)));
                if left != 0 && (left | right) == left {
                    assert!(Arc::ptr_eq(&held.0, &original));
                } else if (left | right) == right {
                    assert!(Arc::ptr_eq(&held.0, &incoming.0));
                }
            }
        }
    }

    #[test]
    fn inherited_work_keeps_each_identity_and_unions_units_across_repeated_reads() {
        let (a, b) = ([1; 16], [2; 16]);
        let (x, y) = ([7; 32], [8; 32]);
        let mut parent = LineageErasures::default();
        parent.issue_family(b, 7, Timestamp(900), [x]);
        parent.issue_family(a, 7, Timestamp(900), [y, y]);
        parent.issue_family(a, 8, Timestamp(900), []);
        parent.resolve(a, 7, Version(41));
        let mut child = LineageErasures::default();
        assert!(!child.has_unresolved());
        child.issue_family(a, 7, Timestamp(900), [x]);
        child.extend_inherited(&parent);
        child.extend_inherited(&parent);
        let other = FamilyErase { issuer: b, position: 7, units: BTreeSet::from([x]) };
        assert_eq!(child.unresolved(), vec![
            FamilyErase { issuer: a, position: 7, units: BTreeSet::from([x, y]) },
            other.clone(),
        ]);
        child.resolve(a, 7, Version(49));
        child.resolve(a, 7, Version(45));
        assert_eq!(child.first_resolution(a, 7), Some(Version(45)));
        assert!(child.has_unresolved());
        assert_eq!(child.unresolved(), vec![other]);
        child.resolve(b, 7, Version(50));
        assert!(!child.has_unresolved());
        assert!(child.unresolved().is_empty());
        assert!(child.has_inherited_unit_masks());
    }

    #[test]
    fn only_a_local_resolution_in_the_recovered_prefix_releases_a_birth_debt() {
        let issuer = [1; 16];
        let mut own = LineageErasures::default();
        let mut entry = LineageErasures::default();
        entry.resolve(issuer, 7, Version(45));
        own.extend_inherited(&entry);
        assert_eq!(own.first_resolution(issuer, 7), None);
        own.extend(&entry);
        own.resolve(issuer, 7, Version(49));
        assert_eq!(own.first_resolution(issuer, 7), Some(Version(45)));
        assert_eq!(own.first_resolution([2; 16], 7), None);
        assert_eq!(own.first_resolution(issuer, 8), None);
    }

    #[test]
    fn a_feed_observes_an_inherited_mask_once_independent_of_member_resolution() {
        let root = [1; 16];
        let mut issuer = LineageErasures::default();
        issuer.issue_family(root, 1, Timestamp(900), [[7; 32]]);
        let baseline = LineageErasures::default();
        let mut member = baseline.clone();
        member.extend(&issuer);
        assert!(!member.inherited_unit_masks_advanced_since(&baseline));
        member.extend_inherited(&issuer);
        assert!(member.inherited_unit_masks_advanced_since(&baseline));
        let admitted = member.clone();
        member.resolve(root, 1, Version(3));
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
        assert!(masks.explains(&docs, &page(1, 1, (5, 19), (0, 100))), "every version of the one iid precedes the erase");
        assert!(!masks.explains(&docs, &page(1, 1, (5, 20), (0, 100))), "the page has no version bound at the erase time");
        assert!(!masks.explains(&docs, &page(1, 1, (5, 21), (0, 100))), "a version after the erase is new data");
        assert!(!masks.explains(&docs, &page(1, 3, (5, 19), (0, 100))), "an iid between the extremes may be unmasked");
    }
}

#[cfg(test)]
#[test]
fn empty_mask_fingerprint_is_stable() {
    let mask = LineageErasures::default();
    assert_eq!(mask.read_fingerprint(), [0x39, 0x9f, 0xa2, 0x0a, 0xc9, 0x54, 0x0b, 0xb2, 0x2c, 0x04, 0xee, 0xc6, 0x80, 0x52, 0xbb, 0x61, 0xb1, 0x90, 0x6a, 0x68, 0x81, 0xfd, 0x2d, 0x4b, 0x1a, 0xdf, 0x9e, 0x76, 0x09, 0x6f, 0xea, 0x2a]);
}

#[test]
fn admission_is_cached_without_prefixes_and_refreshed_before_reopening_units() {
    let mut masks = LineageErasures::default();
    let issuer = [7; 16];
    let unit = [9; 32];
    masks.close_units([unit], Timestamp(40));
    masks.issue_family(issuer, 1, Timestamp(90), [unit]);
    let original = masks.read_fingerprint();
    assert_eq!(masks.closure_stamp.admission.get(), Some(&original));
    assert!(masks.closure_stamp.evidence.get().is_none());
    let copy = masks.clone();
    assert_eq!(copy.closure_stamp.admission.get(), Some(&original));
    let open = masks.for_family_resolution_reads(|_| false);
    assert_ne!(open.read_fingerprint(), original);
    assert_eq!(open.read_fingerprint(), open.compute_read_fingerprint());

    masks.read_through(issuer, Some(1));
    assert_ne!(masks.read_fingerprint(), original);
    masks.read_through(issuer, None);
    assert_eq!(masks.read_fingerprint(), original);
    let mut ledger = LineageErasures::default();
    ledger.resolve(issuer, 1, Version(8));
    masks.extend(&ledger);
    assert_ne!(masks.read_fingerprint(), original);
    assert_eq!(masks.read_fingerprint(), masks.compute_read_fingerprint());
    assert_eq!(copy.read_fingerprint(), original);
}

#[cfg(test)]
#[test]
fn selection_coverage_ignores_only_disjoint_closures() {
    let mut mask = LineageErasures::default();
    let scope = rtdb_domain::closure_scope::ClosureScope::new(&[[255; 32]]);
    let before = mask.closure_coverage(&scope);
    mask.close_units([[0; 32]], Timestamp(3));
    assert_eq!(before, mask.closure_coverage(&scope));
    let mut collision = [255; 32];
    collision[31] = 0;
    mask.close_units([collision], Timestamp(4));
    let after = mask.closure_coverage(&scope);
    assert_ne!(before, after);
    mask.close_units([[255; 32]], Timestamp(5));
    let selected = mask.closure_coverage(&scope);
    assert_ne!(after, selected);
    mask.retire_through([2; 16], 1);
    assert_ne!(selected, mask.closure_coverage(&scope));
}

#[test]
fn a_warmed_closure_revision_follows_every_part_of_the_admission() {
    let mut mask = LineageErasures::default();
    let mut revision = mask.closure_revision();
    let mut change = |mask: &LineageErasures| {
        let next = mask.closure_revision();
        assert_eq!(mask.read_fingerprint(), mask.compute_read_fingerprint());
        assert_ne!(next, revision);
        let mut fresh = mask.clone();
        fresh.closure_stamp = ClosureStamp::default();
        assert_eq!(&fresh, mask);
        assert_eq!(next, fresh.closure_revision());
        revision = next;
    };
    mask.close_units([[1; 32]], Timestamp(3));
    change(&mask);
    mask.retire_through([2; 16], 1);
    change(&mask);
    mask.read_own_through(Some(3));
    change(&mask);
    mask.read_through([3; 16], Some(4));
    change(&mask);
    mask.resolve([4; 16], 2, Version(8));
    change(&mask);
    let mut inherited = LineageErasures::default();
    inherited.close_units([[5; 32]], Timestamp(4));
    mask.extend_inherited(&inherited);
    change(&mask);
}

#[test]
fn closes_raw_dependency_matches_closes_dependency_across_all_kinds() {
    use rtdb_storage_encoding::key_id::KeyId;

    let table = TableRef::new("app", "orders");
    let other_table = TableRef::new("app", "other");
    let iid = Iid([7; 16]);
    let other_iid = Iid([8; 16]);

    let mut mask = LineageErasures::default();
    mask.erase_through(&table, iid, EraseMark { time: Timestamp(10), version: 5, ordinal: 0 });
    mask.close_units([KeyId::of(b"unit/closed").0], Timestamp(20));

    let mut deps = dependency::Dependencies::default();
    deps.units([b"unit/closed".to_vec(), b"unit/open".to_vec()]);
    deps.row(&table, iid);
    deps.row(&table, other_iid);
    deps.aggregate(&table);
    deps.aggregate(&other_table);
    let mut raw_entries: Vec<Vec<u8>> = deps.entries().into_iter().collect();
    raw_entries.push(dependency::withheld());
    raw_entries.push([rtdb_storage_encoding::key_id::RECEIPT_DEPENDENCY, &[0u8]].concat());
    raw_entries.push([rtdb_storage_encoding::key_id::RECEIPT_DEPENDENCY, &[3u8]].concat());

    for raw in &raw_entries {
        let digest = KeyId::of(raw).0;
        for version in [0u64, 4, 5, 6, 100] {
            assert_eq!(
                mask.closes_raw_dependency(raw, version),
                mask.closes_dependency(&digest, version),
                "mismatch for raw len={} at version={version}",
                raw.len(),
            );
        }
    }
}

//! The physical index (wave 46 I1, round-27 E1; `dev/architecture/index.md`).
//!
//! A committed write carries the signed entries it derives ([`IndexDelta`], keyed by [`SectionKey`]) on its
//! [`crate::live::StagedWrite`]. Applying it adds them to the head section of the live segment its rows go to, so the
//! head sections hold exactly the entries of the unflushed rows. A flush cut freezes a segment's head sections with its
//! rows and writes each beside the file it publishes for the table; a merge writes its inputs' sections, netted, beside
//! its output. Nothing derived is logged: every replica derives the same entries from the same log.
//!
//! A read at a cut ([`repaired_sections_at`]) takes every live segment's head section and the section of every live file of the
//! table, under the lineage's erase ledgers. Coverage is exact: a live file that holds a row written at or after the
//! index's generation and whose section is missing or damaged has it derived again ([`SectionDerivation`]) from the
//! file's rows and the versions they retract, and the answer is the same; there is no decline.

pub mod derive;
pub mod sql;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_blob::error::Error as StorageError;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_format::derived::IndexDeclaration;
use rtdb_index::{projection::VersionId, section::{EraseMask, IndexRead, Section, SectionKey, Sign, SignedEntry}};
use rtdb_value::index_key::{KeyRange, ordered_place, split_ordered_place};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, Result}, id::{Iid, TableRef}, timestamp::Timestamp};
use rtdb_store::ObjectRead;
use rtdb_unit_store::unit_store::UnitStore;

use crate::catalog::{Admission, CatalogTrie, PublishedObject};
use crate::head::HeadState;
use crate::meta::ForkCap;
use rtdb_format::event::StoredEvent;
use crate::snapshot::{Snapshot, stored_event_slot, unit_mask_columns};
use futures::{StreamExt, TryStreamExt};
use tokio_util::sync::CancellationToken;

/// Router sections masked by the lineage erase ledger, including entries of surviving versions.
pub fn masked_router_sections(erasures: &LineageErasures) -> std::collections::BTreeSet<[u8; 32]> {
    use rtdb_index::generation::{router_models_table, router_section_identity};

    erasures.table(&router_models_table()).into_iter().flat_map(|models| {
        models.exact().map(|(iid, _, _)| iid).chain(models.marks().map(|(iid, _)| iid))
    }).map(router_section_identity).collect()
}

type EntryOrder = (Vec<u8>, VersionId, u64, Sign);

/// One live segment's head section of one index: its entries in key order, shared between the heads that hold it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HeadSection {
    entries: imbl::OrdMap<EntryOrder, SignedEntry>,
}

impl HeadSection {
    /// This section with `delta`, one commit's entries, added.
    pub fn applied(&self, delta: &[SignedEntry]) -> Self {
        let mut entries = self.entries.clone();
        for entry in delta {
            entries.insert((entry.key.clone(), entry.version, entry.at, entry.sign), entry.clone());
        }
        Self { entries }
    }

    /// Every entry, as a section.
    pub fn section(&self) -> Section { Section::new(self.entries.values().cloned().collect()) }

    /// The entries whose keys lie in `range`, as a section.
    pub fn within(&self, range: &KeyRange) -> Section {
        Section::new(self.entries_in(range).cloned().collect())
    }

    fn entries_in<'a>(&'a self, (lo, hi): &'a KeyRange) -> impl Iterator<Item = &'a SignedEntry> {
        let start = (lo.clone(), VersionId { iid: [0; 16], system_from: i64::MIN, version: 0, ordinal: 0 }, 0, Sign::Minus);
        self.entries.range(start..)
            .take_while(|((key, ..), _)| hi.is_empty() || key.as_slice() < hi.as_slice())
            .map(|(_, entry)| entry)
    }

    /// This section without the entries of versions its flush masks.
    pub(crate) fn masking(&self, hides: impl Fn(&VersionId) -> bool) -> Self {
        Self { entries: self.entries.iter().filter(|(_, entry)| !hides(&entry.version))
            .map(|(order, entry)| (order.clone(), entry.clone())).collect() }
    }

    pub fn len(&self) -> usize { self.entries.len() }

    pub fn is_empty(&self) -> bool { self.entries.is_empty() }
}

/// Whether the lineage's erase ledgers hide `version` of `table`: erased with its entity, or erased exactly.
pub fn hidden(erased: &LineageErasures, table: &TableRef, version: &VersionId) -> bool {
    erased.slot(table, Iid(version.iid), Timestamp(version.system_from), version.version, version.ordinal).is_some()
}

/// The sections a read of one index at one cut reads, owned, with the erase mask over them: a statistics phase and a
/// scoring phase read the same ones.
#[derive(Clone, Debug)]
pub struct IndexSections {
    sections: Arc<[Section]>,
    mask: Arc<EraseMask>,
    cut: u64,
    _memory: Vec<Arc<Admission>>,
}

impl IndexSections {
    /// The read of these sections at their cut.
    pub fn read(&self) -> IndexRead<'_> { IndexRead::new(&self.sections, self.cut, &self.mask) }

    pub fn cut(&self) -> u64 { self.cut }

    /// The first signed key in a range at this cut, including retracted keys needed for historical reads.
    fn first_signed(&self, range: &KeyRange) -> Option<&SignedEntry> {
        self.sections.iter().filter_map(|section| {
            section.in_range(range).iter().find(|entry| entry.at <= self.cut && !self.mask.hides(&entry.version))
        }).min_by(|left, right| left.key.cmp(&right.key))
    }

    /// These sections without the entries `keep` refuses: the authority filter of a read across owners, which keeps only
    /// the entries of the places the owner held at the cut (SHARD-v2, R30: filtered before any merge).
    pub fn retaining(&self, mut keep: impl FnMut(&SignedEntry) -> bool) -> Self {
        let sections: Vec<Section> = self.sections.iter().map(|section| section.retaining(&mut keep)).collect();
        Self { sections: sections.into(), mask: Arc::clone(&self.mask), cut: self.cut, _memory: self._memory.clone() }
    }

    /// Applies a cut's place authority to every signed entry before any owner runs are merged.
    pub fn retaining_places(&self, mut owns: impl FnMut(&[u8]) -> Result<bool>) -> Result<Self> {
        let mut failure = None;
        let mut last: Option<(Vec<u8>, bool)> = None;
        let sections = self.retaining(|entry| {
            if failure.is_some() { return false; }
            if let Some((prefix, keep)) = &last && entry.key.starts_with(prefix) { return *keep; }
            let Some((place, _)) = split_ordered_place(&entry.key) else {
                failure = Some(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION,
                    "A signed index entry names no place"));
                return false;
            };
            match owns(&place) {
                Ok(keep) => { last = Some((ordered_place(&place), keep)); keep }
                Err(error) => { failure = Some(error); false }
            }
        });
        failure.map_or(Ok(sections), Err)
    }

    /// The sections of several owners at one cut as one set. Nothing is ordered here: the read over the union merges the
    /// sections' runs in the index's own order, exactly as it merges one database's head section and its segments'.
    pub fn union(parts: impl IntoIterator<Item = IndexSections>) -> Option<Self> {
        let parts: Vec<IndexSections> = parts.into_iter().collect();
        let cut = parts.first()?.cut;
        debug_assert!(parts.iter().all(|part| part.cut == cut), "the owners' sections are read at one cut");
        let mask = EraseMask::union(parts.iter().map(|part| part.mask.as_ref()));
        let sections: Vec<Section> = parts.iter().flat_map(|part| part.sections.iter().cloned()).collect();
        let memory = parts.iter().flat_map(|part| part._memory.iter().cloned()).collect();
        Some(Self { sections: sections.into(), mask: Arc::new(mask), cut, _memory: memory })
    }
}

impl rtdb_typed::read::ReadSections for IndexSections {
    fn read(&self) -> IndexRead<'_> { IndexSections::read(self) }
}

/// The refusal of a section request for a projection its derivation does not maintain.
pub fn section_missing(table: &TableRef) -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::SECTION_MISSING, format!("A file of {table} visible at the cut has no index section"))
}

/// How an index's entries are derived from rows: what derives a file's section again where its stored one is missing
/// or damaged (round-27 E1 repair), and a staged generation's sections for the files written before it (E4 backfill).
/// The owner of the projections (the typed store) implements it, so this crate reads rows and never interprets them.
pub trait SectionDerivation: Send + Sync {
    /// The entries of `key` the events of one file (`file`, as every read takes them) wrote, given each of their rows'
    /// retained history (`histories`, newest first, the file's own events included): each event retracts what it ends of
    /// the versions before it and a put asserts its own, at the event's position and system time, exactly as the
    /// writer derived them at apply. A key that names no index of the table refuses `rtdb.index/section-missing`.
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section>;
}

/// The indexes a database maintains at one head, as the owner of its projections reads them there: the key of every
/// active and staged index of every table, and the derivation of their sections.
pub struct Maintained {
    pub keys: Vec<SectionKey>,
    pub derivation: Box<dyn SectionDerivation>,
    /// The SQL side-index declarations in force at the same cut, resolved with the typed definitions by the one
    /// resolution path ([`declarations_at`]): the SQL capture reads pinned owner sections with these, never the head's.
    pub declarations: Vec<IndexDeclaration>,
}

impl Maintained {
    /// Drops typed projections whose lease expired after the root's decision time.
    /// A declaration or another live stage of the same identity still maintains it.
    pub async fn without_expired_stages(
        mut self, head: &HeadState, storage: &Arc<BufferPool>, now_micros: i64,
    ) -> Result<Self> {
        use rtdb_format::event::StoredOperation;
        use rtdb_typed::{index_projection::{maintained_keys, staged_projection, staged_projections}, model::Defined};
        use rtdb_value::value::Value;
        use crate::persisted::{ReadKey, read_with_limit};

        let cut = head.cut();
        let registry = TableRef::new("sys", "_tables");
        if self.keys.is_empty() || now_micros <= cut.system_time.0 || !head.snapshot().contains_table(&registry) {
            return Ok(self);
        }
        let read = ReadKey::Range { table: registry.clone(), lo: Vec::new(), hi: Vec::new() };
        let rows = read_with_limit(head, storage, &[read].into_iter().collect(), cut, 64 << 20).await?;
        let invalid = || Anomaly::from_code(crate::errors::INVALID_ROW, "The typed registry holds an invalid definition");
        let mut expired = std::collections::BTreeSet::new();
        for (_, events) in rows.range(&registry, &[], &[])? {
            let Some(StoredOperation::Put(cells)) = events.iter()
                .max_by_key(|event| event.header().precedence()).map(|event| &event.operation)
                else { continue };
            let Some(Value::Utf8(json)) = cells.get("def") else { return Err(invalid()) };
            let defined: Defined = serde_json::from_str(json).map_err(|_| invalid())?;
            let table = defined.def.table.table_ref();
            let generation = head.meta.definition_at_version(&table, cut.basis.version()).map_or(0, |definition| definition.generation);
            let retained = maintained_keys(&defined, generation, now_micros)
                .map(|(.., key)| key).collect::<std::collections::BTreeSet<_>>();
            for stage in defined.live_staged(cut.system_time.0).filter(|stage| stage.expires_at_micros <= now_micros) {
                staged_projection(&defined.def, stage).ok_or_else(invalid)?;
                for projection in staged_projections(&defined.def, stage) {
                    let key = SectionKey { table: table.clone(), identity: projection.identity(), generation };
                    if !retained.contains(&key) { expired.insert(key); }
                }
            }
        }
        self.keys.retain(|key| !expired.contains(key));
        Ok(self)
    }
}

/// The SQL side-index declarations of every table of `meta` as they stood at `version` (SHARD-v2 ix-cut): the
/// table definitions in force then, whatever a later definition changed or dropped. Typed and SQL declarations are
/// resolved together at one cut ([`Maintained`]); there is no second resolution.
pub fn declarations_at(meta: &crate::history::DbHead, version: rtdb_value::coord::Version) -> Vec<IndexDeclaration> {
    meta.tables_at_version(version).flat_map(|(_, table)| table.side_indexes.values().cloned()).collect()
}

/// The owner of a database's projections as maintenance reads it (wave 46 I1, I5): which indexes the database maintains
/// at a head, and how their sections derive. Maintenance materializes the section of every maintained index that a
/// live file lacks: a staged generation's backfill, and the repair of a section a merge could not carry.
#[async_trait::async_trait]
pub trait Projections: Send + Sync {
    async fn maintained(&self, head: &HeadState, storage: &Arc<BufferPool>) -> Result<Maintained>;
}

/// The projections of a domain whose databases declare no index: it maintains no key.
pub struct NoIndexes;

#[async_trait::async_trait]
impl Projections for NoIndexes {
    async fn maintained(&self, _head: &HeadState, _storage: &Arc<BufferPool>) -> Result<Maintained> {
        Ok(Maintained { keys: Vec::new(), derivation: Box::new(NoIndexes), declarations: Vec::new() })
    }
}

impl SectionDerivation for NoIndexes {
    fn derive(&self, key: &SectionKey, _file: &[StoredEvent], _histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        Err(section_missing(&key.table))
    }
}

/// Each live file of `key`'s table in `snapshot` that holds rows of the key's generation and carries no section of it.
pub fn unsectioned<'a>(snapshot: &'a Snapshot, key: &SectionKey) -> Vec<&'a CatalogTrie> {
    snapshot.trie_entries(&key.table).into_iter().filter(|trie| matches!(section_object(trie, key), Beside::Missing)).collect()
}

/// Whether a staged index can read every row of this resident snapshot from its signed sections.
pub fn covered(snapshot: &Snapshot, key: &SectionKey) -> bool {
    snapshot.live().covers_sections(key)
        && snapshot.covers_overlay_sections(key)
        && unsectioned(snapshot, key).is_empty()
}

/// What the signed sections of one owner say of one index at a cut: how many of the files and live segments the cut
/// reads that hold rows of the index's generation carry its section (`held`), and how many do not (`missing`). The
/// evidence is the sections alone: a row count, or an empty row result, says nothing of coverage. `owners` is how many
/// owners' answers the value conjoins (one for one owner's read), so that an activation can tell an omitted owner from a
/// covered one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SectionCoverage {
    pub held: u64,
    pub missing: u64,
    pub owners: u32,
    pub stalled: Option<SectionBuildFailure>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SectionBuildFailure {
    pub trie: rtdb_format::table_keys::TrieKey,
    pub code: Arc<str>,
}

impl SectionCoverage {
    /// Whether every owner answered and none misses a section: an answer of no owner covers nothing.
    pub fn complete(&self) -> bool { self.owners > 0 && self.missing == 0 }

    /// The conjunction of two owners' answers at one basis: covered only where both are, never where one is left out.
    pub fn and(&self, other: Self) -> Self {
        Self { held: self.held.saturating_add(other.held), missing: self.missing.saturating_add(other.missing),
            owners: self.owners.saturating_add(other.owners), stalled: self.stalled.clone().or(other.stalled) }
    }
}

/// What `snapshot`'s signed sections say of `key`'s index at log position `cut`: every live file of the table that holds
/// rows of the key's generation, and every live segment (unflushed rows included) from the key's generation on that
/// holds rows of the table and begins at or below `cut`, must carry its section. One owner's answer.
pub fn section_coverage(snapshot: &Snapshot, key: &SectionKey, cut: u64) -> SectionCoverage {
    let (mut held, mut missing) = (0u64, 0u64);
    let mut stalled = None;
    for trie in snapshot.trie_entries(&key.table) {
        match section_object(trie, key) {
            Beside::Predates => {}
            Beside::Held(_) => held += 1,
            Beside::Missing => {
                missing += 1;
                if stalled.is_none() && let Some(code) = trie.index_sections().failure(key) {
                    stalled = Some(SectionBuildFailure { trie: trie.key.clone(), code: Arc::clone(code) });
                }
            }
        }
    }
    let (live_held, live_missing) = snapshot.live().section_coverage(key, cut);
    // A speculative overlay with rows of the generation that did not derive the projection owes the section too.
    let overlay = u64::from(!snapshot.covers_overlay_sections(key));
    SectionCoverage { held: held + live_held, missing: missing + live_missing + overlay, owners: 1, stalled }
}

/// Where a file stands for one index: its rows all predate the index's generation (it holds none of its entries), its
/// section is written beside it, or it has none.
#[derive(Clone, Copy, Debug)]
pub enum Beside<'a> {
    Predates,
    Held(&'a crate::catalog::TrieSections),
    Missing,
}

/// Where `trie` stands for `key`'s index.
pub fn section_object<'a>(trie: &'a CatalogTrie, key: &SectionKey) -> Beside<'a> {
    let sections = trie.index_sections();
    if sections.last_written.is_none_or(|last| last < key.generation) {
        return Beside::Predates;
    }
    if sections.runs(key).next().is_some() { Beside::Held(sections) } else { Beside::Missing }
}

/// Opens a run after the unit store verifies its catalog digest over the sealed object.
/// A masked file's section answers only for the rows at its owned cells (SHARD-v2 R60 P1 §5): every entry of another
/// cell is dropped as it is read, as every read of the file's rows drops them.
pub async fn read_section(
    store: &UnitStore, object: &PublishedObject, cap: Option<ForkCap>, owned: Option<&rtdb_value::cell::CellMask>, memory: &Arc<MemoryBudget>,
) -> Result<Option<Section>> {
    let read = object.expected.as_ref().map_or(ObjectRead::Whole, ObjectRead::Sealed);
    let size = object.expected.as_ref().and_then(|expected| expected.length);
    let size = match size {
        Some(size) => size,
        None => match store.head(&object.key).await {
            Ok(head) => head.size,
            Err(error) if repairable(&error) => return Ok(None),
            Err(error) => return Err(error.into()),
        },
    };
    let mut admission = Admission::read(memory)?;
    admission.charge(size)?;
    match store.read_object(&object.key, read).await {
        Ok(bytes) => Ok(Section::decode(&bytes).ok().map(|section| owned_only(capped(section, cap), owned))),
        Err(error) if repairable(&error) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn owned_only(section: Section, owned: Option<&rtdb_value::cell::CellMask>) -> Section {
    match owned {
        Some(owned) => section.retaining(|entry| owned.holds(rtdb_value::cell::Cell::At(rtdb_value::id::Iid(entry.version.iid).cell()))),
        None => section,
    }
}

fn capped(section: Section, cap: Option<ForkCap>) -> Section {
    match cap {
        Some(cap) => section.retaining(|entry| cap.includes(Timestamp(entry.time), Some(entry.at))),
        None => section,
    }
}

/// What derives a file's section again where its stored one is missing or damaged: the projections' owner and the memory
/// the rows it reads are charged to.
#[derive(Clone, Copy)]
pub struct Repair<'a> {
    pub memory: &'a Arc<MemoryBudget>,
    pub derivation: &'a dyn SectionDerivation,
}

/// Evidence for one unflushed segment within the requested cut.
pub(crate) enum LiveSectionRead<'a> {
    Held(&'a HeadSection),
    Missing(&'a crate::live::LiveTable),
}

/// A retained occupancy read opens only signed sections and applies the captured lineage mask.
/// Old files receive coverage through maintenance; a missing run refuses the whole answer.
pub async fn occupancy_sections_at(
    snapshot: &Snapshot, storage: &BufferPool, table: &TableRef, range: &KeyRange, cut: u64, budget: &Arc<MemoryBudget>,
) -> Result<IndexSections> {
    let mut admission = Admission::read(budget)?;
    let mut sections = Vec::new();
    visit_occupancy_runs(snapshot, storage, table, range, cut, budget, |entries| {
        let kept = entries.map(|entry| entry.map(SignedEntry::clone)).collect::<Result<Vec<_>>>()?;
        let section = Section::new(kept);
        admission.charge(section.read_bytes())?;
        sections.push(section);
        Ok(())
    }).await?;
    Ok(IndexSections { sections: sections.into(), mask: Arc::new(EraseMask::default()), cut, _memory: vec![Arc::new(admission)] })
}

/// Visits admitted postings in sorted runs, opening at most one persisted run at a time.
/// A visitor can stop consuming a run at its frontier. The next run still has to answer coverage.
pub async fn visit_occupancy_runs(
    snapshot: &Snapshot, storage: &BufferPool, table: &TableRef, range: &KeyRange, cut: u64, budget: &Arc<MemoryBudget>,
    mut visit: impl for<'a> FnMut(&mut dyn Iterator<Item = Result<&'a SignedEntry>>) -> Result<()>,
) -> Result<()> {
    use rtdb_index::occupancy;

    let key = occupancy::key(table.clone());
    let erased = snapshot.lineage_erasures();
    let uncovered = || Anomaly::from_code(rtdb_index::errors::STAGED_INDEX_UNCOVERED,
        format!("Retained occupancy of {table} is awaiting complete index coverage"));
    let admitted = |entry: &SignedEntry| -> Result<bool> {
        Ok(entry.at <= cut && snapshot.admits_index_version(entry.at, Timestamp(entry.time))
                && !hidden(erased, table, &entry.version) && !occupancy::closed(entry, |unit| erased.closes(unit))?)
    };
    fn run<'a>(
        entries: impl Iterator<Item = &'a SignedEntry>,
        admitted: impl Fn(&SignedEntry) -> Result<bool>,
        visit: &mut impl FnMut(&mut dyn Iterator<Item = Result<&'a SignedEntry>>) -> Result<()>,
    ) -> Result<()> {
        visit(&mut entries.filter_map(|entry| admitted(entry).map(|keep| keep.then_some(entry)).transpose()))
    }
    for source in snapshot.live().sections_at(&key, cut) {
        match source {
            LiveSectionRead::Held(head) => run(head.entries_in(range), admitted, &mut visit)?,
            LiveSectionRead::Missing(_) => return Err(uncovered()),
        }
    }
    for overlay in snapshot.index_overlays(&key) {
        let section = Section::new(overlay.ok_or_else(uncovered)?.to_vec());
        run(section.in_range(range).iter(), admitted, &mut visit)?;
    }
    for trie in snapshot.trie_entries(table) {
        match section_object(trie, &key) {
            Beside::Predates => {}
            Beside::Missing => return Err(uncovered()),
            Beside::Held(held) => for object in held.runs(&key) {
                let section = read_section(storage.object_store(), object, trie.fork_cap, trie.owned.as_deref(), budget).await?
                    .ok_or_else(uncovered)?;
                let mut memory = Admission::read(budget)?;
                memory.charge(section.read_bytes())?;
                run(section.in_range(range).iter(), admitted, &mut visit)?;
            },
        }
    }
    Ok(())
}

/// Answer from the bounded Total's committed group support only. Missing runs delay the decision until maintenance
/// supplies coverage; no repair here can open the user's data rows.
pub(crate) async fn clearance_count(
    snapshot: &Snapshot, storage: &BufferPool, key: &SectionKey, range: &KeyRange, cut: u64, at: Timestamp,
    budget: &Arc<MemoryBudget>,
) -> Result<u64> {
    use rtdb_index::total;

    let erased = snapshot.lineage_erasures();
    let mut count = 0i128;
    let mut add = |entries: &mut dyn Iterator<Item = &SignedEntry>| -> Result<()> {
        for entry in entries {
            if entry.at > cut || !snapshot.admits_index_version(entry.at, Timestamp(entry.time))
                || hidden(erased, &key.table, &entry.version) || total::clearance_unit_closed(entry, |unit| erased.closes(unit))?
            {
                continue;
            }
            let Some(expiry) = entry.payload.last_chunk::<8>() else { return Err(section_missing(&key.table)) };
            if at.0 < i64::from_be_bytes(*expiry) {
                let rows = i128::from(entry.summary.rows);
                count += match entry.sign { Sign::Plus => rows, Sign::Minus => -rows };
            }
        }
        Ok(())
    };
    for source in snapshot.live().sections_at(key, cut) {
        match source {
            LiveSectionRead::Held(head) => add(&mut head.entries_in(range))?,
            LiveSectionRead::Missing(_) => return Err(section_missing(&key.table)),
        }
    }
    for overlay in snapshot.index_overlays(key) {
        let section = Section::new(overlay.ok_or_else(|| section_missing(&key.table))?.to_vec());
        add(&mut section.in_range(range).iter())?;
    }
    for trie in snapshot.trie_entries(&key.table) {
        match section_object(trie, key) {
            Beside::Predates => {}
            Beside::Missing => return Err(section_missing(&key.table)),
            Beside::Held(held) => for run in held.runs(key) {
                let section = read_section(storage.object_store(), run, trie.fork_cap, trie.owned.as_deref(), budget).await?
                    .ok_or_else(|| section_missing(&key.table))?;
                add(&mut section.in_range(range).iter())?;
            },
        }
    }
    u64::try_from(count).map_err(|_| Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Negative bounded Total clearance support"))
}

/// The sections of `key` a read at log position `cut` reads within `range`: each live segment's head section of
/// `snapshot`, and the section of each live file of the table `snapshot` holds resident ([`file_sections`]).
/// An overlay, a missing or incomplete live section, or a missing or damaged file section is derived through `repair`.
/// A file whose rows all predate the index's generation holds none of its
/// entries and is passed over. Every entry the lineage's erase ledgers hide is masked.
pub async fn repaired_sections_at(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, key: &SectionKey, range: &KeyRange, cut: u64, repair: Repair<'_>,
) -> Result<IndexSections> {
    let erased = snapshot.lineage_erasures();
    if crate::index::masked_router_sections(erased).contains(&key.identity) {
        return Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS, "The requested vector router has an erased model"));
    }
    let mut memory = Admission::read(repair.memory)?;
    let mut sections = Vec::new();
    let overlays = snapshot.overlay_segments(&key.table).map(LiveSectionRead::Missing);
    for source in snapshot.live().sections_at(key, cut).chain(overlays) {
        let section = match source {
            LiveSectionRead::Held(head) => head.within(range),
            LiveSectionRead::Missing(table) => {
                let rows = crate::persisted::live_section_rows(snapshot, storage, repair.memory, table).await?;
                repair.derivation.derive(key, &rows.events, &rows.histories)?.within(range)
            }
        };
        memory.charge(section.read_bytes())?;
        sections.push(section);
    }
    for trie in snapshot.trie_entries(&key.table) {
        let runs = file_sections(snapshot, storage, trie, key, repair, range, &mut memory).await?;
        sections.extend(runs);
    }
    let mask = section_mask(snapshot, storage, &key.table, &sections, cut, repair.memory, &mut memory).await?;
    Ok(IndexSections { sections: sections.into(), mask: Arc::new(mask), cut, _memory: vec![Arc::new(memory)] })
}

/// A retraction can name a put from a different segment. Check the original version's
/// attachments within the same snapshot before either sign contributes to an answer.
async fn section_mask(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, table: &TableRef, sections: &[Section], cut: u64,
    budget: &Arc<MemoryBudget>, memory: &mut Admission,
) -> Result<EraseMask> {
    let erased = snapshot.lineage_erasures();
    let mut mask = EraseMask::for_sections(sections, |version| hidden(erased, table, version));
    let columns = unit_mask_columns(erased, table);
    if columns.is_empty() { return Ok(mask); }
    let mut scratch = Admission::read(budget)?;
    let mut versions = BTreeSet::new();
    for entry in sections.iter().flat_map(Section::entries) {
        if entry.at <= cut && !mask.hides(&entry.version) && versions.insert(entry.version) {
            scratch.charge(96)?;
        }
    }
    if versions.is_empty() { return Ok(mask) }
    let mut iids = Vec::new();
    for version in &versions {
        let iid = Iid(version.iid);
        if iids.last() != Some(&iid) {
            scratch.charge(2 * std::mem::size_of::<Iid>() as u64)?;
            iids.push(iid);
        }
    }
    let selected = crate::persisted::EventSelection::Selected(&iids);
    let columns: Vec<_> = columns.iter().map(|column| (*column).to_owned()).collect();
    let mut observe = |event: StoredEvent| {
        let version = derive::version_of(&event);
        if versions.contains(&version) && !mask.hides(&version) && stored_event_slot(erased, table, &event).is_some() {
            memory.charge(2 * std::mem::size_of::<VersionId>() as u64)?;
            mask.extend([version]);
        }
        Ok(())
    };
    for segment in snapshot.iter_segments(table) {
        for row in segment.ordered_events()? {
            if selected.meets(row.header.iid, row.header.iid) {
                let source = row.source;
                observe(source.batch.view().read_event_with_put_columns(source.row, Some(&columns))?)?;
            }
        }
    }
    if let Some(entry) = snapshot.table_entry(table) {
        let cancellation = CancellationToken::new();
        for trie in snapshot.trie_entries(table) {
            if !trie.may_contain_units(table, erased.closed_units().map(rtdb_value::unit_digest::UnitDigest))? { continue; }
            crate::persisted::trie_events_in(storage, budget, &cancellation, &entry.slug, trie, selected, Some(&columns), |event| {
                if trie.hides(&event.header()) { Ok(()) } else { observe(event) }
            }).await?;
        }
    }
    Ok(mask)
}

/// Reads a complete set of runs, or derives all of them again if one is missing or damaged.
async fn file_sections(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, trie: &CatalogTrie, key: &SectionKey, repair: Repair<'_>,
    range: &KeyRange, memory: &mut Admission,
) -> Result<Vec<Section>> {
    let mut runs = Vec::new();
    match section_object(trie, key) {
        Beside::Predates => return Ok(runs),
        Beside::Held(held) => {
            let mut stored = Admission::read(repair.memory)?;
            let mut intact = true;
            for object in held.runs(key) {
                let section = read_section(storage.object_store(), object, trie.fork_cap, trie.owned.as_deref(), repair.memory).await?;
                let Some(section) = section else {
                    intact = false;
                    break;
                };
                let selected = section.within(range);
                stored.charge(selected.read_bytes())?;
                runs.push(selected);
            }
            if intact {
                drop(stored);
                for run in &runs { memory.charge(run.read_bytes())?; }
                return Ok(runs);
            }
            runs.clear();
        }
        Beside::Missing => {}
    }
    let cancellation = CancellationToken::new();
    let derived = derive_section_runs(snapshot, storage, repair, trie, key, &cancellation);
    futures::pin_mut!(derived);
    while let Some(section) = derived.try_next().await? {
        let selected = section.within(range);
        memory.charge(selected.read_bytes())?;
        runs.push(selected);
    }
    Ok(runs)
}

fn repairable(error: &StorageError) -> bool {
    matches!(error, StorageError::MissingObject(_) | StorageError::CorruptUnit { .. } | StorageError::InvalidRange { .. })
}

/// Derives each run from one disjoint group of rows and their retained histories.
pub fn derive_section_runs<'a>(
    snapshot: &'a Snapshot, storage: &'a Arc<BufferPool>, repair: Repair<'a>, trie: &'a CatalogTrie, key: &'a SectionKey,
    cancellation: &CancellationToken,
) -> impl futures::Stream<Item = Result<Section>> + use<'a> {
    crate::persisted::file_row_groups(snapshot, storage, repair.memory, &key.table, trie, cancellation)
        .map(move |rows| {
            let rows = rows?;
            repair.derivation.derive(key, &rows.events, &rows.histories)
        })
}

#[cfg(test)]
mod tests {
    use rtdb_index::section::Summary;
    use rtdb_value::index_key::prefix_range;

    use super::*;

    #[test]
    fn missing_and_damaged_sections_are_repairable_under_the_read_view() {
        assert!(repairable(&StorageError::MissingObject("section".into())));
        assert!(repairable(&StorageError::CorruptUnit { key: "section".into(), reason: "bad digest".into() }));
        assert!(!repairable(&StorageError::ErasedUnderView));
        assert!(!repairable(&StorageError::PermissionDenied { key: "section".into(), message: "no read access".into() }));
    }

    /// SHARD-v2 ix-guard: coverage is a conjunction over every owner. A missing section on one owner uncovers the
    /// whole, and an answer of no owner covers nothing, whatever sections it counts.
    #[test]
    fn section_coverage_is_a_conjunction_and_an_empty_answer_covers_nothing() {
        let covered = SectionCoverage { held: 2, missing: 0, owners: 1, stalled: None };
        let lacking = SectionCoverage { held: 0, missing: 1, owners: 1, stalled: None };
        assert!(covered.complete());
        assert!(covered.and(covered.clone()).complete());
        assert!(!covered.and(lacking).complete());
        assert!(!SectionCoverage { held: 0, missing: 1, owners: 1, stalled: None }.and(covered.clone()).complete());
        assert_eq!(covered.and(covered.clone()).owners, 2);
        assert!(!SectionCoverage { held: 9, missing: 0, owners: 0, stalled: None }.complete(), "sections counted by no owner prove nothing");
    }

    fn entry(key: &[u8], iid: u8, at: u64, sign: Sign) -> SignedEntry {
        SignedEntry {
            key: key.to_vec(), version: VersionId { iid: [iid; 16], system_from: i64::from(iid), version: 0, ordinal: 0 }, at,
            time: i64::try_from(at).unwrap_or(i64::MAX), sign,
            payload: Vec::new(), summary: Summary { rows: 1, length: 0, sums: Vec::new() },
        }
    }

    #[test]
    fn an_exact_fork_cap_keeps_the_earlier_sign_at_a_shared_commit_time() {
        let earlier = SignedEntry { time: 20, ..entry(b"row", 1, 2, Sign::Plus) };
        let later = SignedEntry { at: 3, sign: Sign::Minus, ..earlier.clone() };
        let section = Section::new(vec![earlier.clone(), later]);
        let cap = ForkCap { at: 3, position: 2, system_time: Timestamp(20) };
        assert_eq!(capped(section, Some(cap)).entries(), &[earlier]);
    }

    #[test]
    fn a_masked_file_s_section_keeps_only_the_entries_of_its_owned_cells() {
        // SHARD-v2 R60 P1 §5: iid [0x10; 16] lies in the lower half of the cell space, [0xf0; 16] in the upper.
        let low = entry(b"low", 0x10, 1, Sign::Plus);
        let high = entry(b"high", 0xf0, 1, Sign::Plus);
        let section = Section::new(vec![low.clone(), high.clone()]);
        let lower = rtdb_value::cell::CellMask::of([rtdb_value::cell::CellRange::new(0, Some(1 << 63)).unwrap()]);
        assert_eq!(owned_only(section.clone(), Some(&lower)).entries(), &[low]);
        assert_eq!(owned_only(section.clone(), None).entries(), section.entries(), "a file read whole keeps every entry");
    }

    #[tokio::test]
    async fn a_unit_mask_excludes_both_signs_of_only_the_matching_version() {
        use crate::live::{IndexBatch, LiveIndex, LiveTable, TableWrite};
        use rtdb_format::{event::StoredOperation, trie::TrieConfig};
        use rtdb_value::{ordered::StructFields, position::{TransactionKey, TxId}, time::Interval, unit_digest::UnitDigest, value::Value};

        let memory = MemoryBudget::new(1 << 24);
        let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let table = TableRef::new("app", "rows");
        let put = |at, unit: &[u8]| StoredEvent {
            position: None, origin: None, entity_key: None, commit_position: 0, iid: Iid([1; 16]), system_from: Timestamp(at),
            valid_time: Interval::ALL, recency: None, operation: StoredOperation::Put(StructFields::from([
                (rtdb_typed::model::UNITS.into(), Value::list(vec![Value::Binary(unit.to_vec())])),
            ])),
        };
        let closed = put(1, b"closed");
        let kept = put(2, b"kept");
        let mut segment = LiveTable::new(table.clone(), TrieConfig::default());
        for event in [&closed, &kept] {
            let rows = IndexBatch::copy_events(std::slice::from_ref(event), &StructFields::new(), &memory).unwrap();
            segment = segment.append(&TableWrite::new(StructFields::new(), Some(rows)), event.system_from).unwrap();
        }
        let snapshot = Snapshot::new(Arc::default(), Arc::default(), Arc::new(LiveIndex::new(None, TrieConfig::default())),
            rtdb_keys::memory::lineage_keys()).with_transaction_segments(
                TransactionKey { tx_id: TxId(3), system_time: Timestamp(3) },
                &BTreeMap::from([(table.clone(), Arc::new(segment))]),
            ).unwrap();
        let mut masks = LineageErasures::default();
        masks.close_units([UnitDigest::of(b"closed").0], Timestamp(40));
        let snapshot = snapshot.with_lineage_erasures(Arc::new(masks));
        let hidden = derive::version_of(&closed);
        let redacted = SignedEntry { version: hidden, ..entry(b"hidden", 1, 1, Sign::Plus) };
        let retraction = SignedEntry { version: hidden, ..entry(b"hidden", 1, 3, Sign::Minus) };
        let mut assertion = entry(b"kept", 1, 2, Sign::Plus);
        assertion.version = derive::version_of(&kept);
        let sections = [Section::new(vec![redacted, assertion.clone()]), Section::new(vec![retraction])];
        for cut in [2, 3] {
            let mask = section_mask(&snapshot, &storage, &table, &sections, cut, &memory, &mut Admission::read(&memory).unwrap()).await.unwrap();
            assert!(mask.hides(&hidden));
            let found = IndexRead::new(&sections, cut, &mask).entries(&(Vec::new(), Vec::new()), rtdb_index::section::ScanDirection::Forward)
                .cloned().collect::<Vec<_>>();
            assert_eq!(found, [assertion.clone()]);
        }
    }

    #[test]
    fn a_head_section_keeps_entries_in_key_order_and_cuts_to_a_range() {
        let head = HeadSection::default()
            .applied(&[entry(b"b1", 1, 3, Sign::Plus), entry(b"a1", 2, 3, Sign::Plus)])
            .applied(&[entry(b"b1", 1, 4, Sign::Minus), entry(b"b2", 3, 4, Sign::Plus)]);
        assert_eq!(head.len(), 4);
        let keys = |section: Section| section.entries().iter().map(|entry| entry.key.clone()).collect::<Vec<_>>();
        assert_eq!(keys(head.section()), [b"a1".to_vec(), b"b1".to_vec(), b"b1".to_vec(), b"b2".to_vec()]);
        assert_eq!(keys(head.within(&prefix_range(b"b".to_vec()))), [b"b1".to_vec(), b"b1".to_vec(), b"b2".to_vec()]);
        assert!(head.within(&prefix_range(b"c".to_vec())).is_empty());
        let mask = EraseMask::default();
        let sections = [head.section()];
        let read = IndexRead::new(&sections, 4, &mask);
        assert_eq!(read.scan(&prefix_range(b"b".to_vec())).len(), 1, "the retracted version nets out at its retraction");
        assert_eq!(IndexRead::new(&sections, 3, &mask).scan(&prefix_range(b"b".to_vec())).len(), 1);
    }

    fn place_key(place: &[u8], suffix: &[u8]) -> Vec<u8> { [rtdb_value::index_key::ordered_place(place), suffix.to_vec()].concat() }

    fn held(entries: Vec<SignedEntry>) -> IndexSections {
        let node = MemoryBudget::new(1 << 20);
        IndexSections {
            sections: vec![Section::new(entries)].into(), mask: Arc::new(EraseMask::default()), cut: 9,
            _memory: vec![Arc::new(Admission::read(&node).unwrap())],
        }
    }

    fn keys_of(sections: &IndexSections) -> Vec<Vec<u8>> {
        sections.read().scan(&(Vec::new(), Vec::new())).iter().map(|entry| entry.key.clone()).collect()
    }

    #[test]
    fn owner_sections_keep_only_the_places_their_owner_held_and_merge_in_key_order() {
        let giver = held(vec![entry(&place_key(b"a", b"1"), 1, 3, Sign::Plus), entry(&place_key(b"b", b"1"), 2, 3, Sign::Plus)]);
        let receiver = held(vec![entry(&place_key(b"b", b"0"), 3, 4, Sign::Plus), entry(&place_key(b"c", b"1"), 4, 4, Sign::Plus)]);
        let stale = IndexSections::union([giver.clone(), receiver.clone()]).unwrap();
        assert_eq!(keys_of(&stale).len(), 4, "unfiltered, the giver's entry of the moved place b is read twice");
        let authoritative = IndexSections::union([
            giver.retaining_places(|place| Ok(place == b"a")).unwrap(),
            receiver.retaining_places(|place| Ok(place != b"a")).unwrap(),
        ]).unwrap();
        assert_eq!(keys_of(&authoritative), [place_key(b"a", b"1"), place_key(b"b", b"0"), place_key(b"c", b"1")]);
        assert_eq!(authoritative.cut(), 9);
    }

    #[test]
    fn filtering_owned_sections_refuses_a_key_without_a_place() {
        let sections = held(vec![entry(b"unterminated", 1, 3, Sign::Plus)]);
        assert_eq!(sections.retaining_places(|_| Ok(true)).err().unwrap().code.name, "rtdb.index/corrupt-section");
    }

    /// Two owners each hold an `i128::MAX` sum: each partial fits, their exact combination does not, and the policy acts once.
    /// The union read's summary equals the combination (R35). (Unrun.)
    #[test]
    fn owner_totals_combine_exactly_and_overflow_only_in_the_total() {
            use rtdb_index::total::{self, Overflow};
        let summed = |key: Vec<u8>, iid: u8| SignedEntry {
            summary: Summary { rows: 1, length: 0, sums: vec![i128::MAX] }, ..entry(&key, iid, 3, Sign::Plus)
        };
        let giver = held(vec![summed(place_key(b"a", b"1"), 1)]);
        let receiver = held(vec![summed(place_key(b"b", b"1"), 2)]);
        let whole = (Vec::new(), Vec::new());
        let partials = [giver.read().summary(&whole, 1), receiver.read().summary(&whole, 1)];
        for partial in &partials {
            assert_eq!(total::finish(partial.clone(), Overflow::Refuse).unwrap(), total::Total { count: 1, sums: vec![i128::MAX] });
        }
        let combined = total::combine(&partials, 1);
        assert!(total::finish(combined.clone(), Overflow::Refuse).is_err(), "refused once, in the total");
        assert_eq!(total::finish(combined.clone(), Overflow::Clamp).unwrap(), total::Total { count: 2, sums: vec![i128::MAX] });
        let union = IndexSections::union([giver, receiver]).unwrap().read().summary(&whole, 1);
        assert_eq!((union.rows, union.sums), (combined.rows, combined.sums));
    }
}

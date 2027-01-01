//! Index section runs and the events that assign carried entries to outputs.

use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_budget::{memory::MemoryBudget, paid::PaidVec};
use rtdb_catalog::{Admission, proto::publication};
use rtdb_fold_core::erasure::{ErasedIids, LineageErasures};
use rtdb_format::event::{EncodedEvent as _, PageEvent};
use rtdb_index::section::{Section, SectionKey, Sign, SignedEntry};
use rtdb_storage_encoding::{id::Iid, page_layout::FIXED};
use rtdb_unit_store::{allocation::ObjectAllocator, unit_store::UnitStore};
use rtdb_unit_contract::unit_name::UnitName;
use rtdb_value::{error::Result, timestamp::Timestamp};

use crate::carry_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod section_step;

/// `section` without the entries and retractions that name a version which `mask` erases, as an erase rewrites it, and
/// without the occupancy postings of a unit that it closes.
pub(crate) fn unerased(section: &Section, key: &SectionKey, mask: &LineageErasures) -> Result<Section> {
    let occupancy = rtdb_index::occupancy::is_occupancy(key);
    let rows = mask.table(&key.table);
    if rows.is_none() && !occupancy { return Ok(section.clone()); }
    let mut kept: Option<Vec<SignedEntry>> = None;
    for (at, entry) in section.entries().iter().enumerate() {
        match (&mut kept, keep_carried(entry, rows, occupancy, mask)?) {
            (Some(entries), true) => entries.push(entry.clone()),
            (None, false) => kept = Some(section.entries().split_at(at).0.to_vec()),
            (Some(_), false) | (None, true) => {}
        }
    }
    Ok(kept.map_or_else(|| section.clone(), Section::new))
}

fn keep_carried(entry: &SignedEntry, rows: Option<&ErasedIids>, occupancy: bool, mask: &LineageErasures) -> Result<bool> {
    let version = &entry.version;
    let erased = rows.is_some_and(|rows| rows.erases(Iid(version.iid), Timestamp(version.system_from), version.version, version.ordinal));
    let closed = section_step::check_occupancy(erased, occupancy) && rtdb_index::occupancy::closed(entry, |unit| mask.closes_in_memory(unit))?;
    Ok(carry_step::keeps_entry(erased, closed))
}

/// The most bytes of index sections that one merge or backfill holds before it stores a run of them.
pub(crate) const HELD_SECTION_BYTES: u64 = 64 << 20;

/// The sections of one key that are not stored yet, and the charge for what they take in memory.
struct HeldRun {
    sections: Vec<Section>,
    memory: Admission,
    /// The last run of this key in the file's append-only publication list.
    stored: Option<usize>,
}

impl HeldRun {
    fn empty(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { sections: Vec::new(), memory: Admission::read(memory)?, stored: None })
    }

    fn already_stored(&self, key: &SectionKey, stored: &[publication::IndexSection]) -> bool {
        self.stored.and_then(|index| stored.get(index)).is_some_and(|run| {
            section_step::is_run_of(run.identity.as_deref() == Some(key.identity.as_slice()), run.generation, key.generation)
        })
    }

    /// The joined entries and the encoded copy take about as much again.
    /// Hold both charges through the write, including the duplicate check for a single carried run.
    async fn write(
        mut self, carried: bool, key: &SectionKey, store: &UnitStore, names: &ObjectAllocator,
    ) -> Result<publication::IndexSection> {
        self.memory.charge(self.memory.charged())?;
        let section = if carried { Section::merge(self.sections, i64::MIN)? } else { joined(self.sections) };
        put_section(store, names, key, section).await
    }
}

/// The index sections of one file as they are built: the runs that are stored, and what is held for the next run of each
/// key. A reader takes all runs of a key, so where they are cut changes no answer.
pub(crate) struct SectionRuns {
    held: BTreeMap<SectionKey, HeldRun>,
    stored: Vec<publication::IndexSection>,
    /// Whether the entries come from stored sections. Then a version that one run asserts or retracts twice is a fault.
    carried: bool,
    memory: Arc<MemoryBudget>,
}

/// The destination of a file's runs, borrowed separately from the map of pending entries.
struct RunWriter<'a> {
    stored: &'a mut Vec<publication::IndexSection>,
    carried: bool,
    memory: &'a Arc<MemoryBudget>,
}

impl RunWriter<'_> {
    async fn write(&mut self, key: &SectionKey, held: &mut HeldRun, store: &UnitStore, names: &ObjectAllocator) -> Result<()> {
        let pending = std::mem::replace(held, HeldRun::empty(self.memory)?);
        let run = pending.write(self.carried, key, store, names).await?;
        held.stored = Some(self.stored.len());
        self.stored.push(run);
        Ok(())
    }
}

impl SectionRuns {
    pub(crate) fn derived(memory: &Arc<MemoryBudget>) -> Self {
        Self { held: BTreeMap::new(), stored: Vec::new(), carried: false, memory: Arc::clone(memory) }
    }

    pub(crate) fn carried(memory: &Arc<MemoryBudget>) -> Self { Self { carried: true, ..Self::derived(memory) } }

    /// A dated output holds its runs under the same budget as the primary output.
    pub(crate) fn sibling(&self) -> Self { Self { carried: self.carried, ..Self::derived(&self.memory) } }

    /// A merge shares one scope between all outputs of a derivation or carry.
    /// Below the limit the aggregate answers the question without gathering individual charges.
    pub(crate) fn group_fits(&self) -> bool {
        let limit = section_step::held_limit(HELD_SECTION_BYTES, self.memory.limit_bytes() as u64);
        carry_step::run_to_store(&[self.memory.used_bytes() as u64], limit).is_none()
    }

    /// Holds `section` for `key`. An empty one still gives the file a section of the key.
    pub(crate) fn extend(&mut self, key: SectionKey, section: Section) -> Result<()> {
        let run = match self.held.entry(key) {
            std::collections::btree_map::Entry::Occupied(run) => run.into_mut(),
            std::collections::btree_map::Entry::Vacant(place) => place.insert(HeldRun::empty(&self.memory)?),
        };
        if section.is_empty() { return Ok(()); }
        run.memory.charge(section.read_bytes())?;
        run.sections.push(section);
        Ok(())
    }

    fn pending(&mut self) -> (&mut BTreeMap<SectionKey, HeldRun>, RunWriter<'_>) {
        (&mut self.held, RunWriter { stored: &mut self.stored, carried: self.carried, memory: &self.memory })
    }

    /// Stores what is held of `key` as one run and opens its next one.
    async fn store(&mut self, key: &SectionKey, store: &UnitStore, names: &ObjectAllocator) -> Result<()> {
        let (pending, mut writer) = self.pending();
        let Some(held) = pending.get_mut(key) else { return Ok(()) };
        writer.write(key, held, store, names).await
    }

    /// Stores the rest and gives every run of the file.
    /// A key without an entry has one empty run.
    pub(crate) async fn finish(mut self, store: &UnitStore, names: &ObjectAllocator) -> Result<Vec<publication::IndexSection>> {
        for (key, held) in self.held {
            if section_step::owes_run(!held.sections.is_empty(), held.already_stored(&key, &self.stored)) {
                self.stored.push(held.write(self.carried, &key, store, names).await?);
            }
        }
        Ok(self.stored)
    }
}

fn joined(sections: Vec<Section>) -> Section {
    let mut sections = sections.into_iter();
    let Some(first) = sections.next() else { return Section::default() };
    if sections.as_slice().is_empty() { return first; }
    let mut entries = first.into_entries();
    entries.reserve_exact(sections.as_slice().iter().map(|section| section.entries().len()).sum());
    for section in sections { entries.extend(section.into_entries()); }
    Section::new(entries)
}

/// Stores runs of `files` until what they hold together fits in the limit, or in an eighth of a budget too small for it.
pub(crate) async fn store_past_limit(files: &mut [&mut SectionRuns], memory: &MemoryBudget, store: &UnitStore) -> Result<()> {
    store_past(files, section_step::held_limit(HELD_SECTION_BYTES, memory.limit_bytes() as u64), store).await
}

async fn store_past(files: &mut [&mut SectionRuns], limit: u64, store: &UnitStore) -> Result<()> {
    let held: Vec<u64> = files.iter().flat_map(|file| file.held.values()).map(|run| run.memory.charged()).collect();
    let Some(place) = carry_step::run_to_store(&held, limit) else { return Ok(()) };
    let (index, key) = files.iter().enumerate().flat_map(|(index, file)| file.held.keys().map(move |key| (index, key)))
        .nth(place).map(|(index, key)| (index, key.clone()))
        .ok_or_else(|| crate::invalid("A held index run has no place"))?;
    let names = store.object_allocator()?;
    let file = files.get_mut(index).ok_or_else(|| crate::invalid("A held index run has no file"))?;
    file.store(&key, store, &names).await?;
    let mut remaining = held;
    *remaining.get_mut(place).ok_or_else(|| crate::invalid("A stored run has no charge"))? = 0;
    if carry_step::run_to_store(&remaining, limit).is_none() { return Ok(()); }
    let charged = remaining.iter().filter(|&&bytes| bytes != 0).count();
    drop(remaining);
    store_remainder(files, limit, charged, store).await
}

struct RankedRun<'a> {
    file: usize,
    key: &'a SectionKey,
    held: &'a mut HeldRun,
}

/// Repeated largest-first selection leaves the longest suffix that fits.
/// A tie goes to the first file and then its first key, so count the survivors from the other end.
/// Subtracting each accepted charge from the remaining room never needs the sum of all charges.
fn spill_prefix(ranked: &mut [RankedRun<'_>], limit: u64) -> usize {
    ranked.sort_unstable_by_key(|run| (std::cmp::Reverse(run.held.memory.charged()), run.file, run.key));
    let mut room = limit;
    let mut end = ranked.len();
    for run in ranked.iter().rev() {
        let bytes = run.held.memory.charged();
        if carry_step::run_to_store(&[bytes], room).is_some() { break; }
        room -= bytes;
        end -= 1;
    }
    end
}

/// Only a batch that needs multiple writes builds a rank for its remaining nonempty runs.
/// No file receives another section until this call returns.
async fn store_remainder(files: &mut [&mut SectionRuns], limit: u64, charged: usize, store: &UnitStore) -> Result<()> {
    let mut writers = Vec::with_capacity(files.len().min(charged));
    let mut ranked = Vec::with_capacity(charged);
    for file in files {
        let (pending, writer) = file.pending();
        let before = ranked.len();
        let file = writers.len();
        for (key, held) in pending {
            if held.memory.charged() != 0 { ranked.push(RankedRun { file, key, held }); }
        }
        if ranked.len() > before { writers.push(writer); }
    }
    let end = spill_prefix(&mut ranked, limit);
    for run in ranked.into_iter().take(end) {
        let writer = writers.get_mut(run.file).ok_or_else(|| crate::invalid("A held index run has no writer"))?;
        let names = store.object_allocator()?;
        writer.write(run.key, run.held, store, &names).await?;
    }
    Ok(())
}

/// Writes `section`, an index section of `key`, under a fresh name through `store`, sealed if the store seals, and
/// describes it as the publication's index section.
pub(crate) async fn put_section(
    store: &UnitStore, names: &ObjectAllocator, key: &SectionKey, section: Section,
) -> Result<publication::IndexSection> {
    Ok(publication::IndexSection {
        identity: Some(key.identity.to_vec()),
        generation: Some(key.generation),
        object: Some(put_section_object(store, names, section).await?),
    })
}

/// Writes `section` and lets go of its entries before the store seals the encoded copy.
pub(crate) async fn put_section_object(
    store: &UnitStore, names: &ObjectAllocator, section: Section,
) -> Result<publication::PhysicalObject> {
    let name = names.allocate()?;
    let unit = ObjectKey::new(name.to_string()).and_then(UnitName::new).map_err(crate::invalid)?;
    let encoded = Bytes::from(section.encode());
    drop(section);
    let stored = store.put_unit(&unit, &FIXED, encoded).await?;
    Ok(publication::PhysicalObject {
        sealed: rtdb_catalog::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
        name: Some(name.history_name().into()),
        sha256: Some(stored.sha256.to_vec()),
        length: Some(stored.length),
        version: None,
    })
}

/// The system time, transaction version and ordinal of a kept event, and its merge output slot.
type AtOutput = ((i64, u64, u64), usize);

/// A merge visits disjoint IID paths in order, and the heap visits every event of an IID together.
/// Only the last IID is open.
/// Its events occupy the unindexed tail of `written`.
pub(crate) struct Recording {
    pending: Option<Iid>,
    written: Written,
}

/// Only rows with a dated event need an entry.
/// Every other row routes to the primary output,
/// whether by the writing event, the newest event or the fallback.
pub(crate) struct Written {
    rows: PaidVec<(Iid, std::ops::Range<usize>)>,
    events: PaidVec<AtOutput>,
}

impl Recording {
    pub(crate) fn new(memory: &Arc<MemoryBudget>) -> Self {
        Self { pending: None, written: Written { rows: PaidVec::new(memory), events: PaidVec::new(memory) } }
    }

    pub(crate) fn insert(&mut self, event: &PageEvent, slot: usize) -> Result<()> {
        let version = event.header().version();
        self.record(event.iid, ((event.system_from.0, version.transaction_version().0, version.ordinal()), slot))
    }

    fn record(&mut self, iid: Iid, at: AtOutput) -> Result<()> {
        if let Some(previous) = self.pending {
            if previous > iid { return Err(crate::invalid("A merge revisited an earlier row while routing index entries")); }
            if previous != iid {
                self.close_row(previous)?;
            } else if self.written.events.last() == Some(&at) {
                return Ok(());
            }
        }
        self.pending = Some(iid);
        self.written.events.push(at)
    }

    /// Keep the dated events first, followed by those of the primary (slot zero).
    /// Within each part, equal event coordinates are in publication order.
    fn close_row(&mut self, iid: Iid) -> Result<()> {
        let Written { rows, events } = &mut self.written;
        let start = rows.last().map_or(0, |(_, range)| range.end);
        let row = events.get_mut(start..).ok_or_else(missing_events)?;
        if row.iter().all(|&(_, slot)| slot == 0) {
            events.truncate(start);
            return Ok(());
        }
        row.sort_unstable_by_key(|&(order, slot)| (slot == 0, order, slot));
        rows.push((iid, start..events.len()))
    }

    pub(crate) fn finish(mut self) -> Result<Written> {
        if let Some(iid) = self.pending { self.close_row(iid)?; }
        Ok(self.written)
    }
}

fn missing_events() -> rtdb_value::error::Anomaly { crate::invalid("A row has no events at its recorded range") }

impl Written {
    /// Each part supplies at most one candidate for a writing commit or for the newest event.
    fn held(&self, iid: Iid) -> Result<[&[AtOutput]; 2]> {
        let Ok(at) = self.rows.binary_search_by_key(&iid, |(held, _)| *held) else { return Ok([&[], &[]]) };
        let row = self.rows.get(at).and_then(|(_, range)| self.events.get(range.clone())).ok_or_else(missing_events)?;
        let (dated, primary) = row.split_at(row.partition_point(|&(_, slot)| slot != 0));
        Ok([dated, primary])
    }
}

/// The first event at the writing commit, or the first exact occurrence for an original assertion.
fn first_at(events: &[AtOutput], time: i64, version: u64, ordinal: Option<u64>) -> Option<AtOutput> {
    let lower = (time, version, ordinal.unwrap_or_default());
    let at = events.partition_point(|&(order, _)| order < lower);
    events.get(at).copied().filter(|&((t, v, n), _)| (t, v) == (time, version) && ordinal.is_none_or(|o| o == n))
}

fn writer(entry: &SignedEntry, held: [&[AtOutput]; 2]) -> Option<AtOutput> {
    let original = section_step::is_original(
        matches!(entry.sign, Sign::Plus), (entry.time, entry.at), (entry.version.system_from, entry.version.version),
    );
    let ordinal = original.then_some(entry.version.ordinal);
    held.into_iter().filter_map(|events| first_at(events, entry.time, entry.at, ordinal)).reduce(section_step::earlier)
}

fn newest(held: [&[AtOutput]; 2]) -> Option<AtOutput> {
    held.into_iter().filter_map(|events| events.last().copied()).reduce(section_step::later)
}

/// An original assertion follows its version.
/// A retraction or a surviving slice follows the exact writing commit.
/// If its writer is hidden, the newest retained event takes it, then the primary output if none survives.
/// Dated slots start at one and publish in creation order before the primary.
pub(crate) fn carrier(entry: &SignedEntry, written: Option<&Written>, primary: usize) -> Result<usize> {
    let Some(written) = written else { return Ok(primary) };
    let held = written.held(Iid(entry.version.iid))?;
    let found = writer(entry, held).or_else(|| newest(held));
    Ok(section_step::entry_output(found.and_then(|(_, slot)| slot.checked_sub(1)), primary))
}

#[cfg(test)]
mod tests {
    use rtdb_index::{projection::VersionId, section::Summary};

    use super::*;

    fn entry(iid: u8, version: i64, time: i64, sign: Sign) -> SignedEntry {
        SignedEntry {
            key: vec![iid], version: VersionId { iid: [iid; 16], system_from: version, version: version as u64, ordinal: 0 }, at: time as u64, time, sign,
            payload: Vec::new(), summary: Summary { rows: 1, length: 0, sums: Vec::new() },
        }
    }

    #[tokio::test]
    async fn a_batch_of_spills_stores_the_same_runs_in_order_as_repeated_largest_first_selection() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(8 << 20);
        let key = |n: usize| SectionKey {
            table: rtdb_storage_encoding::id::TableRef::new("public", "docs"), identity: [7; 32], generation: n as u64,
        };
        let one = Section::new(vec![entry(0, 10, 10, Sign::Plus)]).read_bytes();
        let sizes = [[3, 1, 3, 2], [0, 0, 0, 0], [1, 3, 1, 2], [2, 1, 0, 3]];
        for carried in [false, true] {
            for limit in [0, one - 1, one, one * 4, one * 7, u64::MAX] {
                let mut files = Vec::new();
                for counts in sizes {
                    let mut file = if carried { SectionRuns::carried(&memory) } else { SectionRuns::derived(&memory) };
                    for (n, count) in counts.into_iter().enumerate().rev() {
                        file.extend(key(n), Section::default())?;
                        for iid in 0..count {
                            file.extend(key(n), Section::new(vec![entry(iid, 10, 10, Sign::Plus)]))?;
                        }
                    }
                    files.push(file);
                }
                let mut charges: Vec<_> = files.iter().flat_map(|file| file.held.values()).map(|run| run.memory.charged()).collect();
                let mut expected = vec![Vec::new(); files.len()];
                while let Some(place) = carry_step::run_to_store(&charges, limit) {
                    expected[place / 4].push((place % 4) as u64);
                    charges[place] = 0;
                }
                store_past(&mut files.iter_mut().collect::<Vec<_>>(), limit, &store).await?;
                for (file, order) in files.iter().zip(expected) {
                    assert_eq!(file.stored.iter().map(|run| run.generation.unwrap()).collect::<Vec<_>>(), order);
                }
                let left: Vec<_> = files.iter().flat_map(|file| file.held.values()).map(|run| run.memory.charged()).collect();
                assert_eq!(left, charges);
                assert_eq!(memory.used_bytes() as u64, charges.iter().sum::<u64>());
            }
        }
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn only_the_outputs_in_the_section_scope_count_toward_the_spill_limit() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let key = SectionKey { table: rtdb_storage_encoding::id::TableRef::new("public", "docs"), identity: [7; 32], generation: 1 };
        let section = Section::new(vec![entry(1, 10, 10, Sign::Plus)]);
        let bytes = section.read_bytes() as usize;
        let parent = MemoryBudget::new(bytes * 16);
        let _unrelated = parent.reserve(bytes * 3)?;
        for carried in [false, true] {
            let scope = parent.scope();
            let mut first = if carried { SectionRuns::carried(&scope) } else { SectionRuns::derived(&scope) };
            let mut second = first.sibling();
            let mut third = first.sibling();
            assert_eq!(second.carried, carried);
            first.extend(key.clone(), section.clone())?;
            second.extend(key.clone(), section.clone())?;
            assert!(first.group_fits() && second.group_fits());
            assert_eq!(scope.used_bytes(), bytes * 2);
            third.extend(key.clone(), section.clone())?;
            assert!(!first.group_fits() && !third.group_fits());
            assert_eq!(parent.used_bytes(), bytes * 6);
            store_past_limit(&mut [&mut first, &mut second, &mut third], &parent, &store).await?;
            assert_eq!((first.stored.len(), second.stored.len(), third.stored.len()), (1, 0, 0));
            assert!(first.group_fits() && third.group_fits());
            assert_eq!(scope.used_bytes(), bytes * 2);
            assert_eq!(parent.used_bytes(), bytes * 5);
        }
        assert_eq!(parent.used_bytes(), bytes * 3);
        Ok(())
    }

    #[tokio::test]
    async fn stored_runs_cover_just_their_generation_and_the_last_write_is_still_owed() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(1 << 20);
        let names = store.object_allocator()?;
        let mut runs = SectionRuns::derived(&memory);
        let key = |n| SectionKey { table: rtdb_storage_encoding::id::TableRef::new("public", "docs"), identity: [7; 32], generation: n };
        for generation in (1..=16).rev() {
            runs.extend(key(generation), Section::default())?;
            if generation % 2 == 0 {
                runs.extend(key(generation), Section::new(vec![entry(generation as u8, 10, 10, Sign::Plus)]))?;
                runs.store(&key(generation), &store, &names).await?;
            }
        }
        runs.extend(key(6), Section::new(vec![entry(6, 12, 12, Sign::Plus)]))?;
        runs.store(&key(6), &store, &names).await?;
        runs.extend(key(6), Section::default())?;
        runs.extend(key(8), Section::new(vec![entry(8, 20, 20, Sign::Plus)]))?;
        let stored = runs.finish(&store, &names).await?;
        assert_eq!(stored.iter().map(|run| run.generation.unwrap()).collect::<Vec<_>>(),
            [16, 14, 12, 10, 8, 6, 4, 2, 6, 1, 3, 5, 7, 8, 9, 11, 13, 15]);
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[test]
    fn derived_runs_keep_the_first_buffer_and_join_in_key_order() {
        assert!(joined(Vec::new()).is_empty());
        let mut entries = Vec::with_capacity(8);
        entries.push(entry(3, 10, 10, Sign::Plus));
        let start = entries.as_ptr();
        let single = joined(vec![Section::new(entries)]);
        assert_eq!(single.entries().as_ptr(), start);
        let combined = joined(vec![single, Section::new(vec![entry(1, 10, 10, Sign::Plus)]), Section::new(vec![entry(2, 10, 10, Sign::Plus)])]);
        assert_eq!(combined.entries().as_ptr(), start);
        assert_eq!(combined.entries(), &[1, 2, 3].map(|iid| entry(iid, 10, 10, Sign::Plus)));
    }

    #[tokio::test]
    async fn even_one_carried_run_must_refuse_a_duplicate() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(1 << 20);
        let key = SectionKey { table: rtdb_storage_encoding::id::TableRef::new("public", "docs"), identity: [7; 32], generation: 1 };
        let mut runs = SectionRuns::carried(&memory);
        runs.extend(key, Section::new(vec![entry(3, 10, 10, Sign::Plus); 2]))?;
        let err = runs.finish(&store, &store.object_allocator()?).await.err().unwrap();
        assert_eq!(err.code, rtdb_index::errors::DUPLICATE_INDEX_ENTRY);
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn runs_that_are_stored_early_hold_the_entries_of_the_one_section() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(64 << 20);
        let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
        let key = |identity: u8| SectionKey { table: table.clone(), identity: [identity; 32], generation: 3 };
        let parts = [entry(3, 5, 5, Sign::Plus), entry(1, 10, 10, Sign::Plus), entry(2, 7, 7, Sign::Plus)];
        let mut decoded = Vec::new();
        for limit in [0, u64::MAX] {
            let mut runs = SectionRuns::derived(&memory);
            runs.extend(key(9), Section::default())?;
            for part in &parts {
                runs.extend(key(7), Section::new(vec![part.clone()]))?;
                store_past(&mut [&mut runs], limit, &store).await?;
                assert_eq!(limit == 0, memory.used_bytes() == 0, "a stored run is no longer held");
            }
            let runs = runs.finish(&store, &store.object_allocator()?).await?;
            let of = |identity: u8| runs.iter().filter(move |run| run.identity.as_deref() == Some([identity; 32].as_slice()));
            assert_eq!(of(9).count(), 1, "an index without an entry still has its section");
            assert_eq!(of(7).count(), if limit == 0 { parts.len() } else { 1 });
            let mut sections = Vec::new();
            for run in of(7) {
                let name: rtdb_storage_encoding::object::ObjectName = run.object.as_ref().unwrap().name.clone().unwrap().try_into()?;
                let object = ObjectKey::new(rtdb_storage_encoding::object::published_object_key(name)?)?;
                sections.push(Section::decode(&store.read_object(&object, rtdb_store::ObjectRead::Whole).await?)?);
            }
            decoded.push(Section::merge(sections, i64::MIN)?.into_entries());
        }
        assert_eq!(decoded[0], decoded[1]);
        assert_eq!(decoded[0], Section::new(parts.to_vec()).into_entries());
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[test]
    fn a_mask_shares_an_untouched_run_and_copies_the_prefix_only_on_a_loss() -> Result<()> {
        use rtdb_fold_core::erasure::EraseMark;

        let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
        let key = SectionKey { table: table.clone(), identity: [7; 32], generation: 1 };
        let section = Section::new((0..=u8::MAX).map(|iid| SignedEntry {
            payload: vec![iid; 128], ..entry(iid, 12, 12, Sign::Plus)
        }).collect());
        let mut mask = LineageErasures::default();
        let shared = |mask: &LineageErasures| -> Result<()> {
            let kept = unerased(&section, &key, mask)?;
            assert!(std::ptr::eq(kept.entries(), section.entries()));
            Ok(())
        };
        shared(&mask)?;
        let exact = EraseMark { time: Timestamp(12), version: 12, ordinal: 0 };
        mask.erase_version(&table, Iid([200; 16]), EraseMark { ordinal: 1, ..exact }, (Timestamp(20), 20));
        shared(&mask)?;
        for iid in [200, 201, 255] { mask.erase_version(&table, Iid([iid; 16]), exact, (Timestamp(20), 20)); }
        let kept = unerased(&section, &key, &mask)?;
        let expected = section.entries().iter().filter(|e| !matches!(e.version.iid[0], 200 | 201 | 255)).cloned().collect::<Vec<_>>();
        assert_eq!(kept.entries(), expected.as_slice());
        assert_eq!(section.entries().len(), 256);
        Ok(())
    }

    #[test]
    fn a_unit_only_mask_checks_every_occupancy_posting_until_an_error() -> Result<()> {
        use rtdb_index::occupancy;
        use rtdb_storage_encoding::key_id::KeyId;

        let key = occupancy::key(rtdb_storage_encoding::id::TableRef::new("public", "docs"));
        let mut mask = LineageErasures::default();
        mask.close_units([KeyId::of(b"gone").0], Timestamp(20));
        let posting = |iid, unit: &[u8]| occupancy::posting(&[iid], entry(iid, 5, 5, Sign::Plus).version, 5, 0, [KeyId::of(unit)]);
        let open = posting(1, b"here");
        let lost = posting(2, b"gone");
        let run = Section::new(vec![open.clone(), lost.clone()]);
        assert_eq!(unerased(&run, &key, &mask)?.entries(), &[open]);
        let mut damaged = posting(3, b"here");
        damaged.payload.clear();
        let run = Section::new(vec![lost, damaged]);
        assert_eq!(unerased(&run, &key, &mask).err().unwrap().code, rtdb_index::errors::CORRUPT_SECTION);
        Ok(())
    }

    #[test]
    fn a_carried_section_names_no_erased_version() {
        use rtdb_fold_core::erasure::EraseMark;

        let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
        let key = SectionKey { table: table.clone(), identity: [7; 32], generation: 0 };
        let mut mask = LineageErasures::default();
        mask.erase_through(&table, Iid([1; 16]), EraseMark { time: Timestamp(10), version: 10, ordinal: u64::MAX });
        let section = Section::new(vec![
            entry(1, 10, 10, Sign::Plus), entry(1, 10, 20, Sign::Minus), entry(1, 20, 20, Sign::Plus), entry(2, 5, 5, Sign::Plus),
        ]);
        assert_eq!(unerased(&section, &key, &mask).unwrap().entries(), &[entry(1, 20, 20, Sign::Plus), entry(2, 5, 5, Sign::Plus)],
            "the retraction has the key of the erased row, so it goes with the assertion");
    }

    #[test]
    fn a_retraction_in_a_file_that_the_merge_did_not_read_changes_no_masked_read() {
        use rtdb_fold_core::erasure::EraseMark;
        use rtdb_index::section::{EraseMask, IndexRead};

        let table = rtdb_storage_encoding::id::TableRef::new("public", "docs");
        let key = SectionKey { table: table.clone(), identity: [7; 32], generation: 0 };
        let mut mask = LineageErasures::default();
        mask.erase_through(&table, Iid([1; 16]), EraseMark { time: Timestamp(10), version: 10, ordinal: u64::MAX });
        let read = Section::new(vec![entry(1, 10, 10, Sign::Plus), entry(1, 20, 20, Sign::Plus)]);
        let unread = Section::new(vec![entry(1, 10, 20, Sign::Minus)]);
        let merged = unerased(&read, &key, &mask).unwrap();
        let rows = |file: &Section, masks: &EraseMask| {
            let sections = [file.clone(), unread.clone()];
            IndexRead::new(&sections, 30, masks).count(&(Vec::new(), Vec::new()), None).0
        };
        let masks = EraseMask::new([entry(1, 10, 10, Sign::Plus).version]);
        assert_eq!((rows(&read, &masks), rows(&merged, &masks)), (1, 1));
        assert_eq!(rows(&merged, &EraseMask::default()), 0, "a mask older than the merge counts the retraction alone");
    }

    #[test]
    fn each_entry_goes_with_the_output_holding_the_event_that_wrote_it() -> Result<()> {
        let mut recording = Recording::new(&MemoryBudget::new(1 << 20));
        recording.record(Iid([1; 16]), ((20, 20, 0), 0))?;
        recording.record(Iid([1; 16]), ((10, 10, 0), 1))?;
        recording.record(Iid([2; 16]), ((30, 30, 0), 0))?;
        let written = recording.finish()?;
        let output = |signed: SignedEntry| carrier(&signed, Some(&written), 1);
        assert_eq!(output(entry(1, 10, 10, Sign::Plus))?, 0, "an assertion goes with its version");
        assert_eq!(output(entry(1, 10, 20, Sign::Minus))?, 1, "a retraction follows the event that ended it");
        assert_eq!(output(entry(1, 10, 20, Sign::Plus))?, 1, "a surviving fragment follows the event that split its slice");
        assert_eq!(output(entry(1, 20, 20, Sign::Plus))?, 1);
        assert_eq!(output(entry(2, 5, 5, Sign::Plus))?, 1);
        assert_eq!(output(entry(3, 5, 5, Sign::Plus))?, 1);
        assert_eq!(carrier(&entry(1, 10, 20, Sign::Minus), None, 0)?, 0);
        assert_eq!((written.rows.len(), written.events.len()), (1, 2));
        Ok(())
    }

    #[test]
    fn writing_commits_and_fallbacks_match_a_full_scan_in_publication_order() -> Result<()> {
        let memory = MemoryBudget::new(1 << 20);
        let mut recording = Recording::new(&memory);
        let primary = 71;
        let mut events = Vec::new();
        for n in 0..=u8::MAX {
            let iid = Iid([n; 16]);
            recording.record(iid, ((30, 3, 5), 0))?;
            if n != 42 { continue; }
            events.push(((30, 3, 5), primary));
            for slot in (1..=primary).rev() {
                let order = ((slot % 5) as i64, (slot % 4) as u64, (slot % 3) as u64);
                recording.record(iid, (order, slot))?;
                recording.record(iid, (order, slot))?;
                events.push((order, slot - 1));
            }
            for (order, slot) in [((30, 3, 5), 5), ((30, 3, 1), 0), ((30, 3, 1), 4), ((i64::MIN, u64::MAX, u64::MAX), 3)] {
                recording.record(iid, (order, slot))?;
                events.push((order, if slot == 0 { primary } else { slot - 1 }));
            }
        }
        let written = recording.finish()?;
        assert_eq!(written.rows.len(), 1);
        assert_eq!(written.events.len(), events.len());
        events.sort_by_key(|&(_, output)| output);
        let newest = events.iter().max_by_key(|&&(order, _)| order).unwrap().1;
        assert_eq!(newest, primary);
        for (time, at, ordinal) in events.iter().map(|&(order, _)| order).chain([(30, 3, 4), (i64::MAX, 0, 0)]) {
            for sign in [Sign::Plus, Sign::Minus] {
                let mut signed = entry(42, time, time, sign);
                signed.at = at;
                signed.version.version = at;
                signed.version.ordinal = ordinal;
                let found = if matches!(signed.sign, Sign::Plus) {
                    events.iter().find(|&&(order, _)| order == (time, at, ordinal))
                } else {
                    events.iter().filter(|&&((t, v, _), _)| (t, v) == (time, at)).min_by_key(|&&((_, _, n), _)| n)
                };
                assert_eq!(carrier(&signed, Some(&written), primary)?, found.map_or(newest, |&(_, output)| output));
            }
        }
        drop(written);
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[test]
    fn routing_keeps_the_last_dated_tie_and_rejects_an_iid_revisit_or_an_unfunded_entry() -> Result<()> {
        let mut recording = Recording::new(&MemoryBudget::new(1 << 20));
        let iid = Iid([1; 16]);
        for slot in [2, 3, 1] { recording.record(iid, ((10, 11, 0), slot))?; }
        recording.record(iid, ((10, 10, 0), 0))?;
        let written = recording.finish()?;
        let retraction = SignedEntry { at: 11, ..entry(1, 10, 10, Sign::Minus) };
        assert_eq!(carrier(&retraction, Some(&written), 3)?, 0);
        assert_eq!(carrier(&entry(1, 4, 4, Sign::Plus), Some(&written), 3)?, 2);
        let mut recording = Recording::new(&MemoryBudget::new(1 << 20));
        recording.record(iid, ((10, 11, 0), 0))?;
        assert!(recording.record(Iid([0; 16]), ((10, 11, 0), 1)).is_err());
        let mut denied = Recording::new(&MemoryBudget::new(0));
        assert!(denied.record(iid, ((10, 11, 0), 1)).unwrap_err().is_memory_exhausted());
        Ok(())
    }
}

//! Index section runs and the events that assign carried entries to outputs.

use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_budget::{memory::MemoryBudget, paid::PaidTreeSet};
use rtdb_catalog::{Admission, proto::publication};
use rtdb_fold_core::erasure::LineageErasures;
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
    let mut kept = Vec::new();
    for entry in section.entries() {
        let version = &entry.version;
        let erased = mask.slot(&key.table, Iid(version.iid), Timestamp(version.system_from), version.version, version.ordinal).is_some();
        let closed = section_step::check_occupancy(erased, occupancy) && rtdb_index::occupancy::closed(entry, |unit| mask.closes_in_memory(unit))?;
        if carry_step::keeps_entry(erased, closed) { kept.push(entry.clone()); }
    }
    Ok(Section::new(kept))
}

/// The most bytes of index sections that one merge or backfill holds before it stores a run of them.
pub(crate) const HELD_SECTION_BYTES: u64 = 64 << 20;

/// The sections of one key that are not stored yet, and the charge for what they take in memory.
struct HeldRun {
    sections: Vec<Section>,
    memory: Admission,
}

impl HeldRun {
    fn empty(memory: &Arc<MemoryBudget>) -> Result<Self> { Ok(Self { sections: Vec::new(), memory: Admission::read(memory)? }) }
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

impl SectionRuns {
    pub(crate) fn derived(memory: &Arc<MemoryBudget>) -> Self {
        Self { held: BTreeMap::new(), stored: Vec::new(), carried: false, memory: Arc::clone(memory) }
    }

    pub(crate) fn carried(memory: &Arc<MemoryBudget>) -> Self { Self { carried: true, ..Self::derived(memory) } }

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

    /// Stores what is held of `key` as one run. The joined entries and the encoded copy take about as much again, so the
    /// charge is doubled for the time of the write.
    async fn store(&mut self, key: &SectionKey, store: &UnitStore, names: &ObjectAllocator) -> Result<()> {
        let Some(held) = self.held.get_mut(key) else { return Ok(()) };
        let HeldRun { sections, mut memory } = std::mem::replace(held, HeldRun::empty(&self.memory)?);
        memory.charge(memory.charged())?;
        let section = if self.carried { Section::merge(sections, i64::MIN)? } else { joined(sections) };
        self.stored.push(put_section(store, names, key, section).await?);
        Ok(())
    }

    /// Stores the rest and gives every run of the file. A key without an entry has one empty run.
    pub(crate) async fn finish(mut self, store: &UnitStore, names: &ObjectAllocator) -> Result<Vec<publication::IndexSection>> {
        let keys: Vec<_> = self.held.iter()
            .filter(|(key, held)| section_step::owes_run(!held.sections.is_empty(), self.stored.iter().any(|run| {
                section_step::is_run_of(run.identity.as_deref() == Some(key.identity.as_slice()), run.generation, key.generation)
            })))
            .map(|(key, _)| key.clone()).collect();
        for key in &keys { self.store(key, store, names).await?; }
        Ok(self.stored)
    }
}

fn joined(sections: Vec<Section>) -> Section {
    let mut entries = Vec::with_capacity(sections.iter().map(|section| section.entries().len()).sum());
    for section in sections { entries.extend(section.into_entries()); }
    Section::new(entries)
}

/// Stores runs of `files` until what they hold together fits in the limit, or in an eighth of a budget too small for it.
pub(crate) async fn store_past_limit(files: &mut [&mut SectionRuns], memory: &MemoryBudget, store: &UnitStore) -> Result<()> {
    store_past(files, section_step::held_limit(HELD_SECTION_BYTES, memory.limit_bytes() as u64), store).await
}

async fn store_past(files: &mut [&mut SectionRuns], limit: u64, store: &UnitStore) -> Result<()> {
    loop {
        let held: Vec<u64> = files.iter().flat_map(|file| file.held.values()).map(|run| run.memory.charged()).collect();
        let Some(place) = carry_step::run_to_store(&held, limit) else { return Ok(()) };
        let (index, key) = files.iter().enumerate().flat_map(|(index, file)| file.held.keys().map(move |key| (index, key)))
            .nth(place).map(|(index, key)| (index, key.clone()))
            .ok_or_else(|| crate::invalid("A held index run has no place"))?;
        let names = store.object_allocator()?;
        let file = files.get_mut(index).ok_or_else(|| crate::invalid("A held index run has no file"))?;
        file.store(&key, store, &names).await?;
    }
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

/// The events one merge output holds, by iid, system time, version and ordinal: tracked where a merge splits rows over several
/// outputs and carries index sections, so each entry goes with the output holding the event that wrote it.
pub(crate) struct Written {
    events: PaidTreeSet<(Iid, i64, u64, u64)>,
}

impl Written {
    pub(crate) fn new(memory: &Arc<MemoryBudget>) -> Self { Self { events: PaidTreeSet::new(memory, 64) } }

    pub(crate) fn insert(&mut self, event: &PageEvent) -> Result<()> {
        self.events.insert((event.iid, event.system_from.0, event.header().version().transaction_version().0, event.header().ordinal()))?;
        Ok(())
    }

    /// The ordinal of this output's first event of `iid` written in the commit at `time` and `version`.
    fn first_at(&self, iid: Iid, time: i64, version: u64) -> Option<u64> {
        self.events.range((iid, time, version, 0)..=(iid, time, version, u64::MAX)).next().map(|(.., ordinal)| *ordinal)
    }

    /// This output's newest event of `iid`.
    fn newest(&self, iid: Iid) -> Option<(i64, u64, u64)> {
        self.events.range((iid, i64::MIN, 0, 0)..=(iid, i64::MAX, u64::MAX, u64::MAX)).next_back().map(|(_, time, version, ordinal)| (*time, *version, *ordinal))
    }
}

/// Which of a merge's outputs (`written`, in publication order; `None` where the merge writes one output and tracks
/// nothing) carries `entry`: the output holding the event that wrote it. An original assertion follows its version.
/// A retraction or a surviving slice asserted in a later commit follows the row at the exact writing commit.
/// An entry whose writing event the merge
/// did not keep (one an erase in the same row hid, whose version every read masks) goes with the row's newest kept
/// event, and with the primary output where the merge kept none of the row.
pub(crate) fn carrier(entry: &SignedEntry, written: &[Option<Written>], fallback: usize) -> usize {
    if written.len() == 1 { return fallback; }
    let iid = Iid(entry.version.iid);
    let found = writer(entry, iid, written).or_else(|| held(written, |output| output.newest(iid)).reduce(section_step::later));
    section_step::entry_output(found.map(|(_, index)| index), fallback)
}

/// The output that holds the event which wrote `entry`, with the order of that event.
fn writer(entry: &SignedEntry, iid: Iid, written: &[Option<Written>]) -> Option<((i64, u64, u64), usize)> {
    let version = (entry.version.system_from, entry.version.version, entry.version.ordinal);
    if section_step::is_original(matches!(entry.sign, Sign::Plus), (entry.time, entry.at), (version.0, version.1)) {
        held(written, |output| output.events.contains(&(iid, version.0, version.1, version.2)).then_some(version)).next()
    } else {
        held(written, |output| output.first_at(iid, entry.time, entry.at).map(|ordinal| (entry.time, entry.at, ordinal)))
            .reduce(section_step::earlier)
    }
}

/// Each tracked output's index with what `find` reads of it.
fn held<'a>(
    written: &'a [Option<Written>], find: impl Fn(&Written) -> Option<(i64, u64, u64)> + 'a,
) -> impl Iterator<Item = ((i64, u64, u64), usize)> + 'a {
    written.iter().enumerate().filter_map(move |(index, output)| output.as_ref().and_then(&find).map(|order| (order, index)))
}

#[cfg(test)]
mod tests {
    use rtdb_index::{projection::VersionId, section::Summary};

    use super::*;

    fn written(events: &[(u8, i64, u64, u64)]) -> Option<Written> {
        let memory = MemoryBudget::new(1 << 20);
        let mut written = Written::new(&memory);
        for (iid, time, version, ordinal) in events { written.events.insert((Iid([*iid; 16]), *time, *version, *ordinal)).unwrap(); }
        Some(written)
    }

    fn entry(iid: u8, version: i64, time: i64, sign: Sign) -> SignedEntry {
        SignedEntry {
            key: vec![iid], version: VersionId { iid: [iid; 16], system_from: version, version: version as u64, ordinal: 0 }, at: time as u64, time, sign,
            payload: Vec::new(), summary: Summary { rows: 1, length: 0, sums: Vec::new() },
        }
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
    fn each_entry_goes_with_the_output_holding_the_event_that_wrote_it() {
        let outputs = [written(&[(1, 10, 10, 0)]), written(&[(1, 20, 20, 0), (2, 30, 30, 0)])];
        assert_eq!(carrier(&entry(1, 10, 10, Sign::Plus), &outputs, 1), 0, "an assertion goes with its version");
        assert_eq!(carrier(&entry(1, 10, 20, Sign::Minus), &outputs, 1), 1, "a retraction goes with the event that ended it");
        assert_eq!(carrier(&entry(1, 10, 20, Sign::Plus), &outputs, 1), 1, "a surviving fragment goes with the event that split its slice");
        assert_eq!(carrier(&entry(1, 20, 20, Sign::Plus), &outputs, 1), 1);
        assert_eq!(carrier(&entry(2, 5, 5, Sign::Plus), &outputs, 1), 1, "an entry whose event was not kept goes with its row's newest");
        assert_eq!(carrier(&entry(3, 5, 5, Sign::Plus), &outputs, 1), 1, "a row the merge kept none of goes with the primary output");
        assert_eq!(carrier(&entry(1, 10, 20, Sign::Minus), &[None], 0), 0, "one output carries everything");
        assert_eq!(carrier(&entry(3, 5, 5, Sign::Plus), &outputs, 0), 0);
        let tied = [written(&[(1, 10, 10, 0)]), written(&[(1, 10, 11, 0)])];
        let retraction = SignedEntry { at: 11, ..entry(1, 10, 10, Sign::Minus) };
        assert_eq!(carrier(&retraction, &tied, 0), 1);
    }
}

use rtdb_catalog::{Admission, PublishRecord, Rewrite, proto::publication, recorded_rows};
use rtdb_format::catalog::entry::TableEntry;
use rtdb_format_keys::DataFormat;
use rtdb_format_keys::table_keys::TrieKey;
use rtdb_storage_encoding::page_layout::{FIXED, Paging};
use rtdb_format::ipc::pages::ARROW_FILE;
use rtdb_format::PARQUET_FILE;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};
use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_budget::{memory::MemoryBudget, paid::PaidTreeSet};
use rtdb_index::section::{Section, Sign, SignedEntry};
use rtdb_index::section::SectionKey;
use rtdb_fold_persisted::index::{FileSection, file_section, read_section};
use rtdb_format::event::{EncodedEvent as _, PageEvent};
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_storage_encoding::{id::{Iid, StatsSeed}, key_id::KeyId};
use {rtdb_storage_encoding::calendar::CivilDate, rtdb_value::timestamp::Timestamp};
use rtdb_scratch::ScratchFile;
use rtdb_unit_store::{unit_name::UnitName, unit_store::UnitStore};

use rtdb_unit_store::allocation::{FileNames, ObjectAllocator};
use crate::{CompactionJob, JobRank, RecencyMode, carry_step, RefusedGraduation, UnaccountedFile, compact::cold_tier::ColdTarget, merge::{MergeOutput, Merged, SegmentCompactor, layout::Normalized}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod section_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_tables_w35_step;
use key_tables_w35_step as step;

/// The files of a rewrite that are stored so far, with what each of its outputs tracked, in publication order.
struct StoredOutputs {
    names: ObjectAllocator,
    files: Vec<publication::File>,
    written: Vec<Option<Written>>,
    sections: Vec<Option<SectionRuns>>,
}

/// What the publication says that `job` was planned as.
fn rewrite_of(job: &CompactionJob, entry: &TableEntry) -> Rewrite {
    Rewrite {
        table_oid: entry.oid,
        base: rtdb_storage_encoding::coord::Lsn(job.base.0),
        absorbs_erase: job.absorbs_erase,
        horizon: job.horizon,
        retry_floor: job.retry_floor,
        dropped_below: job.dropped_below,
    }
}

fn certified(job: &CompactionJob, record: PublishRecord) -> Result<PublishRecord> {
    if job.certifies_pruning { record.certify_pruning() } else { Ok(record) }
}

/// The refusal of an output that takes no form. Only a graduation is refused as one.
fn refused_form(graduates: bool, error: rtdb_value::error::Anomaly, unread: &[UnaccountedFile]) -> rtdb_value::error::Anomaly {
    UnaccountedFile::blamed(if graduates { RefusedGraduation::refuse(error) } else { error }, unread)
}

/// Stores the sections that each output built of its own rows, and names them in its file.
async fn add_sections(
    files: &mut [publication::File], sections: Vec<Option<SectionRuns>>, store: &UnitStore, names: &ObjectAllocator,
) -> Result<()> {
    for (file, sections) in files.iter_mut().zip(sections) {
        if let Some(sections) = sections { file.sections.extend(sections.finish(store, names).await?); }
    }
    Ok(())
}

/// The refusal of a whole rewrite. No one input is at fault, so each is named.
fn unaccounted_inputs(job: &CompactionJob, message: String) -> rtdb_value::error::Anomaly {
    match job.inputs.iter().map(|input| UnaccountedFile::new(input.name(), &input.trie().key, input.recorded_rows(), None)).collect::<Result<Vec<_>>>() {
        Ok(files) => UnaccountedFile::refuse(message, &files),
        Err(error) => error,
    }
}

/// The refusal of a rewrite whose inputs hold an index version twice. The same inputs give the same refusal each time, so it
/// names them: they are tried apart, the one at fault is left out of later merges and an operator is told. Any other error stays.
fn repeated_version(job: &CompactionJob, error: rtdb_value::error::Anomaly) -> rtdb_value::error::Anomaly {
    if error.code != rtdb_index::errors::DUPLICATE_INDEX_ENTRY { return error; }
    unaccounted_inputs(job, format!("The index sections of {} inputs hold a version twice", job.inputs.len()))
}

impl SegmentCompactor {
    pub(crate) async fn publish_outputs(
        &self,
        job: &CompactionJob,
        entry: &TableEntry,
        merged: Merged,
        stats_seed: StatsSeed,
        cancellation: &CancellationToken,
    ) -> Result<PublishRecord> {
        let Merged { outputs, accounted, unread } = merged;
        let written: usize = outputs.iter().flat_map(|output| &output.leaves).map(|leaf| leaf.rows).sum();
        let counted = accounted.kept();
        let Some(rows) = accounted.written(job.inputs.len(), written as u64) else {
            return Err(unaccounted_inputs(job, format!("A rewrite of {} inputs writes {written} rows and accounts for {counted}", job.inputs.len())));
        };
        let primary_date = step::primary_date(matches!(job.recency_mode, RecencyMode::Preserve), job.output.recency());
        let outputs = self.finished_outputs(job, outputs, primary_date, cancellation)?;
        let primary = outputs.iter().position(|output| output.recency == primary_date);
        let mut stored = StoredOutputs { names: self.store.object_allocator()?, files: Vec::new(), written: Vec::new(), sections: Vec::new() };
        for output in outputs {
            self.store_output(job, output, &unread, stats_seed, &mut stored, cancellation).await?;
        }
        let StoredOutputs { names, mut files, written, sections } = stored;
        // The next rewrite of these files is held to the counts they record, so those must be the rows kept here.
        let recorded = recorded_rows(&files);
        let Some(kept) = rows.recorded(recorded, self.store.claims_for().map(Into::into)) else {
            return Err(unaccounted_inputs(job, format!(
                "A rewrite for {:?} keeps {counted} rows, and its files record {recorded:?} for {:?}", self.database, self.store.claims_for(),
            )));
        };
        add_sections(&mut files, sections, &self.store, &names).await?;
        let carries = section_step::carries_on(job.horizon.is_some(), self.projections.is_some());
        if let Some(primary) = step::carry_target(primary, carries) {
            self.carry_sections(job, &mut files, (&written, primary), &names, cancellation).await
                .map_err(|error| repeated_version(job, error))?;
        }
        certified(job, PublishRecord::rewrite(kept, rewrite_of(job, entry), files)?)
    }

    /// The outputs that are published, in the publication's historical-then-primary order.
    fn finished_outputs(
        &self, job: &CompactionJob, outputs: Vec<MergeOutput>, primary_date: Option<CivilDate>, cancellation: &CancellationToken,
    ) -> Result<Vec<MergeOutput>> {
        let mut outputs = outputs.into_iter().map(|output| output.finish(&self.memory, cancellation)).collect::<Result<Vec<_>>>()?;
        // A file emptied by the system-time horizon, receipt reclamation or a dropped table is dropped rather than published,
        // or the next plan would offer it again.
        let drops_empty = section_step::drops_empty(job.horizon.is_some(), job.retry_floor.is_some(), job.dropped_below.is_some());
        outputs.retain(|output| step::is_published(drops_empty, output.leaves.is_empty()));
        outputs.sort_by_key(|output| output.recency == primary_date);
        Ok(outputs)
    }

    /// Stores one output with its metadata and its unit set, and describes it as a file of the publication.
    async fn store_output(
        &self, job: &CompactionJob, mut output: MergeOutput, unread: &[UnaccountedFile], stats_seed: StatsSeed,
        stored: &mut StoredOutputs, cancellation: &CancellationToken,
    ) -> Result<()> {
        stored.written.push(output.written.take());
        stored.sections.push(output.sections.take());
        if cancellation.is_cancelled() {
            return Err(crate::closed());
        }
        let key = output_key(job, &output)?;
        let target = self.config.target_for_trie(&key, output.max_recency())?;
        // A graduation has no use but the cold form. Any other job goes on in the warm one, or a value that the cold form
        // cannot hold would stop an erasure too.
        let graduates = job.rank(false) == JobRank::ColdGraduation;
        let Normalized {
            compartment,
            data: data_file,
            format,
            metadata: meta_file,
            summary,
            run_index,
            zone_maps: _,
            unit_filter,
            unit_set,
        } = output.normalize_with_target(
            &job.table,
            target,
            step::fallback_form(graduates, target, ColdTarget::arrow(self.config.page_size)),
            &self.memory,
            stats_seed,
            cancellation,
        ).map_err(|error| refused_form(graduates, error, unread))?;
        if cancellation.is_cancelled() {
            return Err(crate::closed());
        }
        let reserved = stored.names.reserve_file()?;
        let (data, meta) = self.put_output(compartment, format, &reserved, (data_file, meta_file), cancellation).await?;
        let unit_count = section_step::recorded_units(unit_set.len());
        let unit_set = rtdb_catalog::put_unit_set(&self.store, reserved.unit_set, &unit_set).await?;
        stored.files.push(
            publication::File {
                cold_unit: compartment.map(|unit| unit.0.to_vec()),
                unit_set,
                unit_count,
                data: Some(data),
                metadata: Some(meta),
                trie_key: Some(key.to_string()),
                summary: Some(summary),
                run_index: run_index.map(Into::into),
                unit_filter: Some(unit_filter),
                ..Default::default()
            },
        );
        Ok(())
    }

    /// Writes the data and then the metadata of one file. A file that one unit owns is sealed under keys of its own, which
    /// are published once both are stored.
    async fn put_output(
        &self, compartment: Option<KeyId>, format: DataFormat, reserved: &FileNames, (data, metadata): (ScratchFile, ScratchFile),
        cancellation: &CancellationToken,
    ) -> Result<(publication::PhysicalObject, publication::PhysicalObject)> {
        let data_pager: &'static dyn Paging = match format {
            DataFormat::ArrowIpc => &ARROW_FILE,
            DataFormat::Parquet => &PARQUET_FILE,
        };
        let name = reserved.data;
        let isolated = compartment.map(|unit| {
            self.store.cold_publication(rtdb_keys::compartment::cold_object_scope(unit, &name.to_string()))
        }).transpose()?;
        let store = isolated.as_ref().map_or(self.store.as_ref(), |(store, _)| store);
        let data = Self::put_fresh(store, name, data_pager, data).await?;
        if cancellation.is_cancelled() {
            return Err(crate::closed());
        }
        let metadata = Self::put_fresh(store, reserved.metadata, &FIXED, metadata).await?;
        if let Some((_, keys)) = isolated { keys.publish().await?; }
        Ok((data, metadata))
    }

    /// Only historical keys outside the maintained projection set lack a current derivation.
    /// Carry those only when every contributing input supplies all its runs.
    /// The key of an entry is content of its row, and only an occupancy posting names the units of its row.
    /// So a merge under a mask that closes a unit carries no other key, and a later backfill or repair derives it again.
    async fn carry_sections(
        &self, job: &CompactionJob, files: &mut [publication::File], routing: (&[Option<Written>], usize), names: &ObjectAllocator,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        for key in self.carried_keys(job) {
            let lacks: Vec<_> = job.inputs.iter().map(|input| matches!(file_section(input.trie(), &key), FileSection::Missing)).collect();
            if !carry_step::none_lacks(&lacks) { continue; }
            let Some(carried) = self.read_carried(job, &key, files.len(), routing, cancellation).await? else { continue };
            for (file, runs) in files.iter_mut().zip(carried) {
                file.sections.extend(runs.finish(&self.store, names).await?);
            }
        }
        Ok(())
    }

    /// Keep a key's runs private until every advertised object has been read.
    async fn read_carried(
        &self, job: &CompactionJob, key: &SectionKey, outputs: usize, routing: (&[Option<Written>], usize),
        cancellation: &CancellationToken,
    ) -> Result<Option<Vec<SectionRuns>>> {
        let mut carried = Vec::with_capacity(outputs);
        for _ in 0..outputs {
            let mut runs = SectionRuns::carried(&self.memory);
            runs.extend(key.clone(), Section::default())?;
            carried.push(runs);
        }
        for input in &job.inputs {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            let FileSection::Advertised(objects) = file_section(input.trie(), key) else { continue };
            for object in objects {
                let Some(section) = read_section(&self.store, object, key, input.cap(), &self.memory).await? else { return Ok(None) };
                self.route_section(section, key, job.mask.as_deref(), routing, &mut carried)?;
                store_past_limit(&mut carried.iter_mut().collect::<Vec<_>>(), &self.memory, &self.store).await?;
            }
        }
        Ok(Some(carried))
    }

    fn route_section(
        &self, section: Section, key: &SectionKey, mask: Option<&LineageErasures>, routing: (&[Option<Written>], usize),
        carried: &mut [SectionRuns],
    ) -> Result<()> {
        let (written, fallback) = routing;
        let mut opened = Admission::read(&self.memory)?;
        opened.charge(section.read_bytes())?;
        let section = match mask {
            Some(mask) => unerased(&section, key, mask)?,
            None => section,
        };
        let mut parts = vec![Vec::new(); carried.len()];
        for entry in section.into_entries() {
            parts.get_mut(carrier(&entry, written, fallback))
                .ok_or_else(|| crate::invalid("An index entry belongs to no output of its merge"))?.push(entry);
        }
        for (runs, part) in carried.iter_mut().zip(parts) { runs.extend(key.clone(), Section::new(part))?; }
        Ok(())
    }

    /// The keys of the inputs whose sections `job` carries.
    fn carried_keys(&self, job: &CompactionJob) -> BTreeSet<SectionKey> {
        let closes = job.mask.as_deref().is_some_and(|mask| mask.closed_units().next().is_some());
        let routers = job.mask.as_deref().map(rtdb_fold_persisted::erasure::masked_router_sections).unwrap_or_default();
        let maintained: BTreeSet<_> = self.projections.iter().flat_map(|(projections, _)| projections.keys.iter())
            .filter(|key| key.table == job.table).cloned().collect();
        job.inputs.iter()
            .flat_map(|input| input.trie().index_sections().sections.iter().map(|((identity, generation), _)| SectionKey {
                table: job.table.clone(), identity: *identity, generation: *generation,
            }))
            .filter(|key| carry_step::carries(
                maintained.contains(key), routers.contains(&key.identity), closes, rtdb_index::occupancy::is_occupancy(key),
                key.generation, job.dropped_below.map(|below| below.0.0),
            ))
            .collect()
    }
}

/// The place of `output` among the files of its table.
fn output_key(job: &CompactionJob, output: &MergeOutput) -> Result<TrieKey> {
    TrieKey::new(
        job.output.level(),
        output.recency,
        job.output.part().to_vec(),
        job.output.through(),
    )?.beside(&job.output, output.nth)
}

/// `section` without the entries and retractions that name a version which `mask` erases, as an erase rewrites it, and
/// without the occupancy postings of a unit that it closes.
fn unerased(section: &Section, key: &SectionKey, mask: &LineageErasures) -> Result<Section> {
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

    fn carried(memory: &Arc<MemoryBudget>) -> Self { Self { carried: true, ..Self::derived(memory) } }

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
fn carrier(entry: &SignedEntry, written: &[Option<Written>], fallback: usize) -> usize {
    if written.len() == 1 { return fallback; }
    let iid = Iid(entry.version.iid);
    let version = (entry.version.system_from, entry.version.version, entry.version.ordinal);
    let writer = if section_step::is_original(matches!(entry.sign, Sign::Plus), (entry.time, entry.at), (version.0, version.1)) {
        held(written, |output| output.events.contains(&(iid, version.0, version.1, version.2)).then_some(version)).next()
    } else {
        held(written, |output| output.first_at(iid, entry.time, entry.at).map(|ordinal| (entry.time, entry.at, ordinal)))
            .reduce(section_step::earlier)
    };
    let found = writer.or_else(|| held(written, |output| output.newest(iid)).reduce(section_step::later));
    section_step::entry_output(found.map(|(_, index)| index), fallback)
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

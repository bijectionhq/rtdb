//! Publish completed merge outputs and carry the historical sections they still need.

use std::collections::BTreeSet;

use rtdb_catalog::{Admission, PublishRecord, Rewrite, proto::publication, recorded_rows};
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_persisted::index::{FileSection, file_section, read_section};
use rtdb_format::{PARQUET_FILE, catalog::entry::TableEntry, ipc::pages::ARROW_FILE};
use rtdb_format_keys::{DataFormat, table_keys::TrieKey};
use rtdb_index::section::{Section, SectionKey};
use rtdb_scratch::ScratchFile;
use rtdb_storage_encoding::{calendar::CivilDate, id::StatsSeed, key_id::KeyId, page_layout::{FIXED, Paging}};
use rtdb_unit_store::{allocation::{FileNames, ObjectAllocator}, unit_store::UnitStore};
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::{MergeOutput, Merged, SegmentCompactor, layout::Normalized};
use crate::{
    CompactionJob, JobRank, RecencyMode, RefusedGraduation, UnaccountedFile, carry_step, compact::cold_tier::ColdTarget,
    key_tables::{SectionRuns, Written, carrier, section_step, store_past_limit, unerased},
};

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

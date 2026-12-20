use rtdb_catalog::{Admission, PublishRecord, proto::publication};
use rtdb_format::catalog::entry::TableEntry;
use rtdb_format::DataFormat;
use rtdb_format::table_keys::TrieKey;
use rtdb_layout::{FIXED, Paging};
use rtdb_format::ipc::pages::ARROW_FILE;
use rtdb_format::parquet::PARQUET_FILE;
use {rtdb_value::error::Result, rtdb_value::object::ObjectRef, rtdb_catalog::publish::Publication};
use tokio_util::sync::CancellationToken;
use std::{collections::BTreeSet, sync::Arc};
use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_index::section::{Section, Sign, SignedEntry};
use rtdb_index::section::SectionKey;
use rtdb_fold_persisted::index::{FileSection, Repair, derive_section_runs, file_section, read_section};
use rtdb_fold_persisted::snapshot::Snapshot;
use futures::TryStreamExt;
use rtdb_index::section::IndexDelta;
use rtdb_format::event::{EncodedEvent as _, PageEvent};
use rtdb_value::id::Iid;
use rtdb_unit_store::{unit_name::UnitName, unit_store::UnitStore};

use rtdb_unit_store::allocation::ObjectAllocator;
use crate::{CompactionJob, RecencyMode, merge::{MergeOutput, SegmentCompactor, layout::Normalized}};

impl SegmentCompactor {
    pub(crate) async fn publish_outputs(
        &self,
        job: &CompactionJob,
        entry: &TableEntry,
        outputs: Vec<MergeOutput>,
        snapshot: &Snapshot,
        cancellation: &CancellationToken,
    ) -> Result<PublishRecord> {
        let primary_recency = match job.recency_mode {
            RecencyMode::Partition => None,
            RecencyMode::Preserve => job.output.recency(),
        };
        let mut outputs = outputs.into_iter().map(|output| output.finish(&self.memory, cancellation)).collect::<Result<Vec<_>>>()?;
        // A file emptied by the system-time horizon or receipt reclamation is dropped rather than published,
        // or the next plan would offer it again.
        if job.horizon.is_some() || job.retry_floor.is_some() {
            outputs.retain(|output| !output.leaves.is_empty());
        }
        // Keep the publication's historical-then-primary order, and record the primary's routing index explicitly.
        outputs.sort_by_key(|output| output.recency == primary_recency);
        let primary = outputs.iter().position(|output| output.recency == primary_recency);
        let mut files = Vec::new();
        let mut written = Vec::new();
        let mut pruned_sections = Vec::new();
        let names = self.store.object_allocator()?;
        for mut output in outputs {
            written.push(output.written.take());
            pruned_sections.push(output.pruned_sections.take());
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let key = TrieKey::new(
                job.output.level(),
                output.recency,
                job.output.part().to_vec(),
                job.output.through(),
            )?
            .with_epoch(job.output.epoch());
            let target = self.config.target_for_trie(&key, output.max_recency())?;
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
                &self.memory,
                snapshot.stats_seed(),
                cancellation,
            )?;
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let data_pager: &'static dyn Paging = match format {
                DataFormat::ArrowIpc => &ARROW_FILE,
                DataFormat::Parquet => &PARQUET_FILE,
            };
            let name = names.allocate()?;
            let isolated = compartment.map(|unit| {
                self.store.cold_publication(rtdb_keys::compartment::cold_object_scope(unit, &name.to_string()))
            }).transpose()?;
            let store = isolated.as_ref().map_or(self.store.as_ref(), |(store, _)| store);
            let data = Self::put_fresh(store, name, data_pager, data_file).await?;
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let meta = Self::put_fresh(store, names.allocate()?, &FIXED, meta_file).await?;
            if let Some((_, keys)) = isolated { keys.publish().await?; }
            let unit_count = (!unit_set.is_empty()).then_some(unit_set.len() as u64);
            let unit_set = rtdb_catalog::put_unit_set(&self.store, names.allocate()?, &unit_set).await?;
            files.push(publication::File {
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
            });
        }
        let mut rebuilt = BTreeSet::new();
        for (file, sections) in files.iter_mut().zip(pruned_sections) {
            for (key, entries) in sections.into_iter().flat_map(|sections| sections.entries) {
                file.sections.push(put_section(&self.store, &names, &key, &Section::new(entries)).await?);
                rebuilt.insert(key);
            }
        }
        if let Some(primary) = primary
            && (job.horizon.is_none() || self.projections.is_none())
        {
            self.carry_sections(job, &mut files, (&written, primary), &names, snapshot, &rebuilt, cancellation).await?;
        }
        let publication = Publication {
            table_oid: entry.oid,
            base: rtdb_value::coord::Lsn(job.base.0),
            inputs: job.names().collect(),
            tail: None,
            outputs: files.iter().cloned().map(ObjectRef::try_from).collect::<Result<_>>()?,
            drop_markers_below: None,
            absorbs_erase: job.absorbs_erase,
            horizon: job.horizon,
        };
        let record = PublishRecord::new(&publication, files)?;
        if job.certifies_pruning { record.certify_pruning() } else { Ok(record) }
    }

    /// Carries the inputs' index sections into the outputs for a merge that retains history: each index's sections
    /// are merged into one, and each entry goes with the output holding the event that wrote it
    /// ([`carrier`]), so every output's section holds exactly the entries its own rows wrote and the live files' sections
    /// still sum to the index at every retained cut.
    /// Missing sections of maintained projections derive from the same input events and their retained histories.
    async fn carry_sections(
        &self, job: &CompactionJob, files: &mut [publication::File], routing: (&[Option<Written>], usize), names: &ObjectAllocator,
        snapshot: &Snapshot, rebuilt: &BTreeSet<SectionKey>, cancellation: &CancellationToken,
    ) -> Result<()> {
        let (written, fallback) = routing;
        let routers = job.mask.as_deref().map(rtdb_fold_persisted::erasure::masked_router_sections).unwrap_or_default();
        let maintained: BTreeSet<_> = self.projections.iter().flat_map(|(projections, _)| projections.keys.iter())
            .filter(|key| key.table == job.table).cloned().collect();
        let keys: BTreeSet<SectionKey> = job.inputs.iter()
            .flat_map(|input| input.trie().index_sections().sections.iter().map(|((identity, generation), _)| SectionKey {
                table: job.table.clone(), identity: *identity, generation: *generation,
            }))
            .chain(maintained.iter().cloned())
            .filter(|key| !rebuilt.contains(key) && !routers.contains(&key.identity)).collect();
        'keys: for key in keys {
            let mut sections = Vec::with_capacity(job.inputs.len());
            for input in &job.inputs {
                if cancellation.is_cancelled() { return Err(crate::closed()); }
                let before = sections.len();
                match file_section(input.trie(), &key) {
                    FileSection::Predates => continue,
                    FileSection::Advertised(objects) => {
                        let mut intact = true;
                        for object in objects {
                            let Some(section) = read_section(&self.store, object, &key, input.cap(), input.trie().owned.as_deref(), &self.memory).await? else {
                                intact = false;
                                break;
                            };
                            sections.push(section);
                        }
                        if intact { continue; }
                        sections.truncate(before);
                    }
                    FileSection::Missing => {}
                }
                let Some((projections, storage)) = self.projections.as_ref().filter(|_| maintained.contains(&key))
                    else { continue 'keys };
                let repair = Repair { memory: &self.memory, derivation: projections.derivation.as_ref() };
                let derived = derive_section_runs(snapshot, storage, repair, input.trie(), &key, cancellation);
                futures::pin_mut!(derived);
                loop {
                    match derived.try_next().await {
                        Ok(Some(section)) => sections.push(section),
                        Ok(None) => break,
                        Err(error) if cancellation.is_cancelled() => return Err(error),
                        Err(error) => {
                            tracing::warn!(table = %job.table, trie = %input.trie().key, projection = ?key.identity,
                                code = %error.code.name, "Compaction could not derive an input's index section");
                            continue 'keys;
                        }
                    }
                }
            }
            let merged = Section::merge(sections, i64::MIN)?;
            let mut parts = vec![Vec::new(); files.len()];
            for entry in merged.entries() {
                parts[carrier(entry, written, fallback)].push(entry.clone());
            }
            for (file, part) in files.iter_mut().zip(parts) {
                file.sections.push(put_section(&self.store, names, &key, &Section::new(part)).await?);
            }
        }
        Ok(())
    }
}

/// One pruning output's canonical entries from the disjoint retained IID tasks.
pub(crate) struct PrunedSections {
    entries: IndexDelta,
    memory: Admission,
}

impl PrunedSections {
    pub(crate) fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { entries: IndexDelta::new(), memory: Admission::read(memory)? })
    }

    pub(crate) fn extend(&mut self, key: SectionKey, section: Section) -> Result<()> {
        self.memory.charge(section.read_bytes())?;
        self.entries.entry(key).or_default().extend(section.into_entries());
        Ok(())
    }
}

/// Writes `section`, an index section of `key`, under a fresh name through `store`, sealed if the store seals, and
/// describes it as the publication's index section.
pub(crate) async fn put_section(
    store: &UnitStore, names: &ObjectAllocator, key: &SectionKey, section: &Section,
) -> Result<publication::IndexSection> {
    Ok(publication::IndexSection {
        identity: Some(key.identity.to_vec()),
        generation: Some(key.generation),
        object: Some(put_section_object(store, names, section).await?),
    })
}

pub(crate) async fn put_section_object(
    store: &UnitStore, names: &ObjectAllocator, section: &Section,
) -> Result<publication::PhysicalObject> {
    let name = names.allocate()?;
    let unit = ObjectKey::new(name.to_string()).and_then(UnitName::new).map_err(crate::invalid)?;
    let stored = store.put_unit(&unit, &FIXED, Bytes::from(section.encode())).await?;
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
    events: BTreeSet<(Iid, i64, u64, u64)>,
    charge: Arc<MemoryReservation>,
}

/// The bytes one tracked event is charged.
const WRITTEN_EVENT_BYTES: usize = 64;

impl Written {
    pub(crate) fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { events: BTreeSet::new(), charge: memory.reserve(4096)? })
    }

    pub(crate) fn insert(&mut self, event: &PageEvent) -> Result<()> {
        if !self.events.insert((event.iid, event.system_from.0, event.header().version().transaction_version().0, event.header().ordinal())) { return Ok(()); }
        let bytes = self.events.len().saturating_mul(WRITTEN_EVENT_BYTES);
        let charge = Arc::get_mut(&mut self.charge).ok_or_else(|| crate::invalid("A merge output's written events are shared"))?;
        if bytes > charge.bytes() { charge.grow_to(bytes.max(charge.bytes().saturating_mul(2)))?; }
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
    let writer = match entry.sign {
        Sign::Plus if (entry.time, entry.at) == (version.0, version.1) => {
            held(written, |output| output.events.contains(&(iid, version.0, version.1, version.2)).then_some(version)).next()
        }
        Sign::Plus | Sign::Minus => held(written, |output| output.first_at(iid, entry.time, entry.at).map(|ordinal| (entry.time, entry.at, ordinal)))
            .min_by_key(|(order, _)| *order),
    };
    writer.or_else(|| held(written, |output| output.newest(iid)).max_by_key(|(order, _)| *order))
        .map_or(fallback, |(_, index)| index)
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
        Some(Written {
            events: events.iter().map(|(iid, time, version, ordinal)| (Iid([*iid; 16]), *time, *version, *ordinal)).collect(),
            charge: memory.reserve(0).unwrap(),
        })
    }

    fn entry(iid: u8, version: i64, time: i64, sign: Sign) -> SignedEntry {
        SignedEntry {
            key: vec![iid], version: VersionId { iid: [iid; 16], system_from: version, version: version as u64, ordinal: 0 }, at: time as u64, time, sign,
            payload: Vec::new(), summary: Summary { rows: 1, length: 0, sums: Vec::new() },
        }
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

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};
use rtdb_catalog::{PublishRecord, proto::publication};
use rtdb_format::table_keys::TrieKey;
use rtdb_catalog::CatalogTrie;
use rtdb_fold_persisted::catalog::{BoundedCatalog, CatalogFile, TableTries};
use rtdb_fold_persisted::history::DbHead;
use rtdb_catalog::ForkCap;
use rtdb_store::ExpectedObject;
use rtdb_format::trie::{FileClass, FileMeta};
use {rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, coord::Version}, rtdb_value::object::{ObjectName, ObjectRef}};

use rtdb_fold_core::erasure::LineageErasures;

use crate::compact::cold_tier::{ColdTierPolicy, partition_ceiling};
use crate::compact::decision_step::needs_cold_graduation;
use crate::unit_purge::UnitHits;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecencyMode { Partition, Preserve }

/// The files of a database that a rewrite could not account for, as one plan treats them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct HeldFiles {
    /// No job takes these.
    pub withheld: BTreeSet<ObjectName>,
    /// Only a trial takes these ([`plan_trial_jobs`]), or a rewrite of the whole slot of one ([`redate_capped`]).
    pub due: BTreeSet<ObjectName>,
    /// The tables whose files pass alone and are refused together. No job of these merges files that can go alone.
    pub apart: BTreeSet<TableRef>,
}

impl HeldFiles {
    /// The files no ordinary job takes.
    fn idle(&self) -> BTreeSet<ObjectName> { self.withheld.union(&self.due).copied().collect() }
}

/// One live file a job merges: the catalog's view of it, and the entry its objects are read through.
#[derive(Clone, Debug, PartialEq)]
pub struct CompactionInput {
    meta: FileMeta,
    /// When the catalog admitted the file: an erase after it may have removed rows the file still holds.
    admitted: Version,
    trie: CatalogTrie,
    edges: [ObjectRef; 2],
    /// The digest of the data object `trie` names: a replacement's where an erase replaced the catalog's file, whose
    /// own digest is in `edges`.
    data_digest: [u8; 32],
}

impl CompactionInput {
    fn from_file(file: &CatalogFile, table: &TableRef, fold: Option<&DbHead>) -> Result<Self> {
        let cap = fold.and_then(|fold| fold.inherited_file_cap(table, file.capped_at));
        Self::from_descriptor(&file.meta, &file.descriptor, file.admitted, cap)
            .map(|input| input.with_owned(file.serving_cells.clone()))
    }

    pub(crate) fn from_descriptor(meta: &FileMeta, descriptor: &publication::File, admitted: Version, cap: Option<ForkCap>) -> Result<Self> {
        let metadata = descriptor.metadata.as_ref()
            .ok_or_else(|| crate::invalid("A compaction input must name its metadata object"))?;
        let metadata_name: ObjectName = metadata.name.clone()
            .ok_or_else(|| crate::invalid("A compaction input's metadata has no object name"))?
            .try_into()?;
        let digest = metadata.sha256.as_deref().and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| crate::invalid("A compaction input's metadata has no complete digest"))?;
        let data_digest = descriptor.data.as_ref().and_then(|data| data.sha256.as_deref()).and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| crate::invalid("A compaction input's data object has no complete digest"))?;
        if meta.object.name == metadata_name {
            return Err(crate::invalid("A compaction input shares its data and metadata object"));
        }
        Ok(Self {
            meta: meta.clone(),
            admitted,
            trie: CatalogTrie::published(descriptor)?.with_fork_cap(cap),
            edges: [
                ObjectRef { name: meta.object.name, digest: meta.object.digest },
                ObjectRef { name: metadata_name, digest },
            ],
            data_digest,
        })
    }

    pub fn trie(&self) -> &CatalogTrie {
        &self.trie
    }

    /// The name of the file's data object.
    pub(crate) fn name(&self) -> ObjectName { self.meta.object.name }

    /// The rows the file records that it holds.
    pub(crate) fn recorded_rows(&self) -> Option<u64> {
        self.trie.metadata.as_ref().and_then(|metadata| metadata.row_count).and_then(|rows| u64::try_from(rows).ok())
    }

    /// This input read at the cells its catalog masks it to (SHARD-v2 R60 P1 §5): its rows outside them are dropped as it
    /// is read, as every read drops them, so the output carries no mask.
    fn with_owned(mut self, owned: Option<rtdb_domain::cell::CellMask>) -> Self {
        self.trie = self.trie.with_owned(owned);
        self
    }

    /// The stored data unit's digest, also used to identify legacy events in a page view of that unit.
    pub(crate) fn data_digest(&self) -> [u8; 32] {
        self.data_digest
    }

    /// What the catalog records of the metadata file's stored bytes: its digest and length.
    pub fn metadata_object(&self) -> ExpectedObject {
        ExpectedObject { sha256: self.edges[1].digest, length: self.trie.metadata_file_size }
    }

    pub fn admitted(&self) -> Version {
        self.admitted
    }

    /// The fork cap the merge reads this input under, if it is an ancestor's.
    pub fn cap(&self) -> Option<ForkCap> {
        self.trie.fork_cap
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct CompactionJob {
    pub(crate) table: TableRef,
    /// The catalog position the job was planned at: its `Publish` is refused if an ERASE has since landed.
    pub(crate) base: Version,
    pub(crate) inputs: Vec<CompactionInput>,
    pub(crate) part: Vec<u8>,
    pub(crate) output: TrieKey,
    pub(crate) recency_mode: RecencyMode,
    /// For a job that consumes a file admitted before the table's latest erase: the erase version
    /// its publication witnesses, covered by `mask`.
    pub(crate) absorbs_erase: Option<Version>,
    /// The first readable system time the planner passed in: the merge drops versions fully superseded before it,
    /// and the publication records it.
    pub(crate) horizon: Option<Timestamp>,
    /// The complete-table rewrite requested by an explicit floor raise.
    pub(crate) certifies_pruning: bool,
    /// For a job over the receipts table, the witnessed lower bound its planning root folded: the merge drops the receipt
    /// of every bounded key whose horizon it reached. Every head that can read the job's output folds this root or a
    /// later one, so it refuses such a key before it reads the missing row.
    pub(crate) retry_floor: Option<Timestamp>,
    /// For a job that takes a file with rows from before the last drop of its table: every row below this version is left
    /// out, because no read at or after the planning horizon shows one (`DbHead::dead_below`).
    pub(crate) dropped_below: Option<Version>,
    /// The one lineage erasure mask this merge applies to every input row.
    pub mask: Option<Arc<LineageErasures>>,
    /// For a job that takes a file holding a closed unit (SHARD-v2 §5.1 K11): the earliest rewrite deadline of the units its
    /// inputs hold. Such jobs run before every other, earliest deadline first.
    pub(crate) purge: Option<Timestamp>,
}

impl CompactionJob {
    /// Attaches `mask` to this job so its merge applies every erase of the lineage chain.
    pub fn with_mask(mut self, mask: Arc<LineageErasures>) -> Self {
        self.mask = Some(mask);
        self
    }

    pub fn key(&self) -> (TableRef, TrieKey) { (self.table.clone(), self.output.clone()) }

    pub fn horizon(&self) -> Option<Timestamp> { self.horizon }

    /// Whether any input carries an index section, so the merge carries sections beside its outputs.
    pub fn carries_sections(&self) -> bool {
        self.inputs.iter().any(|input| !input.trie().index_sections().sections.is_empty())
    }

    /// Whether this job rewrites one historical file under the horizon.
    pub fn is_horizon_rewrite(&self) -> bool {
        self.certifies_pruning || (self.horizon.is_some() && self.absorbs_erase.is_none() && self.inputs.len() == 1
            && self.inputs[0].meta.class == FileClass::Historical)
    }

    /// Whether this job rewrites one file a fork or restore cap still covers, or every file of that file's slot
    /// ([`redate_capped`]), which materializes the capped image.
    pub fn is_cap_rewrite(&self) -> bool {
        self.absorbs_erase.is_none() && match self.inputs.as_slice() {
            [input] => input.cap().is_some(),
            inputs => inputs.iter().any(|input| input.cap().is_some())
                && inputs.iter().all(|input| same_slot(&input.trie.key, &self.output)),
        }
    }

    /// Whether this job rewrites one masked file alone (SHARD-v2 R60 P1 §5): its output holds only the rows of the cells the
    /// file is read at and carries no mask, which materializes the composition that masked it.
    pub fn is_mask_rewrite(&self) -> bool {
        self.absorbs_erase.is_none() && matches!(self.inputs.as_slice(), [input] if input.trie.owned.is_some())
    }

    /// Whether this job rewrites one quiet `rtdb$receipts` file alone to reclaim expired bounded receipts.
    pub fn is_receipt_reclamation_rewrite(&self) -> bool {
        self.table == rtdb_fold_core::temporal::time_map::receipts_table()
            && self.retry_floor.is_some()
            && self.absorbs_erase.is_none()
            && self.purge.is_none()
            && self.horizon.is_none()
            && !self.is_mask_rewrite()
            && !self.is_cap_rewrite()
            && matches!(self.inputs.as_slice(), [input] if input.meta.level >= 1)
    }

    /// Whether this job rewrites one quiet file alone to leave out the rows that a drop of its table hides.
    pub fn is_drop_rewrite(&self) -> bool {
        self.dropped_below.is_some()
            && self.absorbs_erase.is_none()
            && self.purge.is_none()
            && self.horizon.is_none()
            && !self.is_mask_rewrite()
            && !self.is_cap_rewrite()
            && matches!(self.inputs.as_slice(), [input] if input.meta.level >= 1)
    }

    /// Whether this job rewrites one aged warm historical (`r<date>`) Arrow IPC file alone
    /// to graduate it into cold Parquet.
    pub fn is_cold_graduation_rewrite(&self) -> bool {
        self.absorbs_erase.is_none()
            && self.purge.is_none()
            && self.horizon.is_none()
            && !self.certifies_pruning
            && self.retry_floor.is_none()
            && !self.is_mask_rewrite()
            && !self.is_cap_rewrite()
            && matches!(
                self.inputs.as_slice(),
                [input] if input.meta.class == FileClass::Historical
                    && input.meta.level >= 1
                    && input.trie.key.recency().is_some()
                    && input.trie.run_index.is_some()
            )
    }

    /// Where the planner orders this job, `first` saying whether its table is rid of its caps before ordinary compaction.
    pub fn rank(&self, first: bool) -> JobRank {
        if self.absorbs_erase.is_some() || self.purge.is_some() { JobRank::Erasure }
        else if self.is_mask_rewrite() { JobRank::Unmask }
        else if self.is_cap_rewrite() { if first { JobRank::RestoreIndexes } else { JobRank::Materialize } }
        else if self.is_horizon_rewrite() { JobRank::Horizon }
        else if self.is_receipt_reclamation_rewrite() { JobRank::ReceiptReclamation }
        else if self.is_drop_rewrite() { JobRank::DroppedTable }
        else if self.is_cold_graduation_rewrite() { JobRank::ColdGraduation }
        else { JobRank::Compaction }
    }
    pub fn table(&self) -> &TableRef { &self.table }

    /// The rewrite deadline of the closed units this job removes, `None` for a job that removes none.
    pub fn purge_deadline(&self) -> Option<Timestamp> { self.purge }

    pub fn base(&self) -> Version { self.base }

    pub fn inputs(&self) -> &[CompactionInput] { &self.inputs }

    pub fn part(&self) -> &[u8] { &self.part }

    pub fn output(&self) -> &TrieKey { &self.output }

    pub fn recency_mode(&self) -> RecencyMode { self.recency_mode }

    /// The names the job's `Publish` retires.
    pub fn names(&self) -> impl Iterator<Item = ObjectName> + '_ { self.inputs.iter().map(|input| input.meta.object.name) }

    /// The authenticated data and metadata objects the job reads at its planning cut.
    pub fn job_edges(&self) -> Result<Vec<ObjectRef>> {
        let mut edges = BTreeMap::new();
        for edge in self.inputs.iter().flat_map(|input| &input.edges) {
            if edges.insert(edge.name, edge.digest).is_some_and(|digest| digest != edge.digest) {
                return Err(crate::invalid("A compaction job names one object with different digests"));
            }
        }
        Ok(edges.into_iter().map(|(name, digest)| ObjectRef { name, digest }).collect())
    }
}

/// The order the planner offers jobs in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum JobRank {
    Erasure,
    /// A rewrite of one masked file (SHARD-v2 R60 P1 §5): below K11's removals, above every compaction, at a bounded rate
    /// ([`MASK_REWRITES_PER_PLAN`]).
    Unmask,
    /// A cap rewrite that goes before ordinary compaction ([`DbHead::uncaps_first`]): of a table whose accelerators stand
    /// aside until its last capped file is gone, or of unit index entries under a restore, which every erase by unit reads.
    RestoreIndexes,
    Compaction,
    Horizon,
    /// A rewrite of one quiet `rtdb$receipts` file whose earliest bounded retry horizon the folded witnessed bound
    /// reached, below ordinary compaction and horizon pruning and withheld when closed-unit removal is behind.
    ReceiptReclamation,
    /// A rewrite of one quiet file that holds rows from before the last drop of its table, once no retained read shows them,
    /// below ordinary compaction and withheld when closed-unit removal is behind.
    DroppedTable,
    /// A rewrite of one aged warm historical (`r<date>`) Arrow IPC file to graduate it to cold Parquet,
    /// below ordinary compaction, horizon pruning, and receipt reclamation, and withheld when closed-unit removal is behind.
    ColdGraduation,
    /// Any other cap rewrite.
    Materialize,
}

/// A rewrite of one file a fork ancestor's cap covers, or of every file of its slot ([`redate_capped`]), by whether it goes
/// before ordinary compaction ([`DbHead::uncaps_first`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapRewrite { First, Last }

/// For a publication that rewrites one file a fork ancestor's cap covers in `catalog`, under `meta`, or every file of that
/// file's slot, whether it goes before ordinary compaction at the head of `meta`: the publications of the jobs
/// [`CompactionJob::is_cap_rewrite`] names. A re-seal, which copies its file under the same trie key, is not one.
pub async fn cap_rewrite(catalog: &BoundedCatalog, meta: &DbHead, record: &PublishRecord) -> Result<Option<CapRewrite>> {
    let publication = record.publication();
    if publication.inputs.is_empty() || publication.tail.is_some() || publication.absorbs_erase.is_some() { return Ok(None) }
    let table = catalog.published_table(record).map_err(|refusal|
        Anomaly::from_code(crate::errors::PUBLICATION_TABLE, format!("A rewrite names no registered table: {:?}", refusal.0)))?;
    let tries = catalog.tries(table).await?;
    let files: Vec<_> = tries.files().iter().filter(|file| publication.inputs.contains(&file.meta.object.name)).collect();
    if files.len() != publication.inputs.len() { return Ok(None) }
    let capped = files.iter().any(|file| meta.inherited_cap(file.capped_at).is_some()
        || (meta.fork_edge().is_some() && file.admitted == Version(0)));
    if !capped { return Ok(None) }
    let outputs = &record.wire().outputs;
    if let [file] = files.as_slice() {
        if outputs.first().is_some_and(|output| output.trie_key == file.descriptor.trie_key) { return Ok(None) }
    } else {
        let keys = files.iter().map(|file| &file.descriptor.trie_key).chain(outputs.iter().map(|output| &output.trie_key))
            .map(|key| key.as_deref().ok_or_else(|| crate::invalid("A published file has no trie key"))?.parse::<TrieKey>())
            .collect::<Result<Vec<_>>>()?;
        if !keys.iter().all(|key| same_slot(key, &keys[0])) { return Ok(None) }
    }
    Ok(Some(if meta.uncaps_first(table) { CapRewrite::First } else { CapRewrite::Last }))
}

/// Plans over the bounded catalog, loading one table's leaf pages at a time; tainted files wait for a planner with a
/// covering erasure mask.
pub async fn available_jobs(catalog: &BoundedCatalog) -> Result<Vec<CompactionJob>> {
    available_jobs_erasing(catalog, None, None).await
}

/// [`available_jobs`], with each table's tainted files planned under `mask`, in [`JobRank`] order.
/// A job can prune system history only with the complete flushed catalog and every live file of its table.
pub async fn available_jobs_erasing(
    catalog: &BoundedCatalog, mask: Option<Arc<LineageErasures>>, horizon: Option<Timestamp>,
) -> Result<Vec<CompactionJob>> {
    available_jobs_purging(catalog, &rtdb_fold_persisted::BaseHead, mask, horizon, &UnitHits::none(), false).await
}

/// [`available_jobs_erasing`], with the physical removal of closed units planned in (SHARD-v2 §5.1 K11): every file of `hits`
/// is taken by a job that applies `mask`, which drops each version attached to a closed unit, in the compaction that takes the
/// file or in a rewrite of its own. Those jobs run first, in order of their rewrite deadline, earliest first, ahead of every
/// other job. With `exclusive`, the database's removal is behind its deadlines and only those jobs are offered.
pub async fn available_jobs_purging(
    catalog: &BoundedCatalog, codec: &dyn rtdb_fold_persisted::HeadExtension,
    mask: Option<Arc<LineageErasures>>, horizon: Option<Timestamp>, hits: &UnitHits, exclusive: bool,
) -> Result<Vec<CompactionJob>> {
    available_jobs_purging_with_cold(
        catalog, codec, mask, horizon, hits, exclusive, Some((ColdTierPolicy::default(), None)),
    ).await
}

/// [`available_jobs_purging`], with explicit cold-tier graduation policy and optional keeper-witnessed
/// reference time override (`None` reads `DbHead::witnessed_lo()` from the catalog root).
pub async fn available_jobs_purging_with_cold(
    catalog: &BoundedCatalog, codec: &dyn rtdb_fold_persisted::HeadExtension,
    mask: Option<Arc<LineageErasures>>, horizon: Option<Timestamp>, hits: &UnitHits, exclusive: bool,
    cold: Option<(ColdTierPolicy, Option<Timestamp>)>,
) -> Result<Vec<CompactionJob>> {
    plan_catalog_tables(catalog, codec, mask, horizon, hits, exclusive, cold, &HeldFiles::default(), 0, catalog.tables()).await
}

#[expect(clippy::too_many_arguments, reason = "pure planning inputs from the caller and head image")]
pub(crate) async fn plan_catalog_tables<'a>(
    catalog: &BoundedCatalog, codec: &dyn rtdb_fold_persisted::HeadExtension,
    mask: Option<Arc<LineageErasures>>, horizon: Option<Timestamp>, hits: &UnitHits, exclusive: bool,
    cold: Option<(ColdTierPolicy, Option<Timestamp>)>, held: &HeldFiles,
    turn: u64, tables: impl Iterator<Item = &'a TableRef>,
) -> Result<Vec<CompactionJob>> {
    let base = catalog.at();
    let idle = held.idle();
    let first_read = horizon;
    // Completeness compares versions: the image's frontier, never the catalog position a job is planned at.
    let horizon = horizon.filter(|_| catalog.image_complete(catalog.frontier()));
    let meta = catalog.head_image_with(codec, &codec.inventory()?)?;
    let mask = mask.map(|mask| {
        let projected = match meta.as_ref().map(|head| head.source_erasures(&mask)) {
            Some(std::borrow::Cow::Owned(projected)) => Some(Arc::new(projected)),
            _ => None,
        };
        let projected = projected.unwrap_or(mask);
        let lasting = match projected.lasting() {
            std::borrow::Cow::Owned(lasting) => Some(Arc::new(lasting)),
            std::borrow::Cow::Borrowed(_) => None,
        };
        lasting.unwrap_or(projected)
    });
    let ancestors = meta.as_ref().map(|meta| meta.ancestors()).unwrap_or(&[]);
    let pruning = meta.as_ref().and_then(DbHead::raised_floor)
        .filter(|floor| horizon.is_some_and(|horizon| floor.time <= horizon))
        .map(|floor| floor.time);
    let mut jobs = Vec::new();
    let mut first = BTreeSet::new();
    for table in tables {
        let tries = catalog.tries(table).await?;
        if meta.as_ref().is_some_and(|meta| meta.uncaps_first(table)) { first.insert(table.clone()); }
        let witness = match (tries.last_erase(), oldest_tainted(&tries)) {
            (Some(witness), Some(_)) if mask.as_ref().is_some_and(|erased| erased.hold_erase_at(ancestors, witness.0)) => Some(witness),
            _ => None,
        };
        let planned = jobs.len();
        if let Some(horizon) = pruning.filter(|horizon| catalog.pruned_through(table).is_none_or(|pruned| pruned < *horizon))
            // Pruning takes every file of its table or none.
            && !held.apart.contains(table) && !tries.files().iter().any(|file| idle.contains(&file.meta.object.name))
            && let Some(job) = plan_pruning_job(&tries, base, witness, mask.as_ref(), horizon, meta.as_ref())?
        {
            jobs.push(job);
        } else {
            jobs.extend(table_jobs(&tries, base, witness, mask.as_ref(), horizon, meta.as_ref(), held, turn)?);
        }
        if !hits.is_empty() {
            let taken = taken(&jobs[planned..], &idle);
            jobs.extend(plan_purge_jobs(&tries, base, witness, mask.as_ref(), hits, &taken, meta.as_ref())?);
            for job in &mut jobs[planned..] {
                job.purge = job.purge.or_else(|| job.names().filter_map(|name| hits.get(&name)).map(|hit| hit.rewrite_deadline).min());
            }
        }
        if *table == rtdb_fold_core::temporal::time_map::receipts_table() {
            let retry_floor = meta.as_ref().and_then(DbHead::witnessed_lo);
            if let Some(floor) = retry_floor {
                let taken = taken(&jobs[planned..], &idle);
                jobs.extend(plan_receipt_reclamation_jobs(
                    &tries, base, witness, mask.as_ref(), &taken, meta.as_ref(), floor, turn,
                )?);
            }
            for job in &mut jobs[planned..] {
                job.retry_floor = retry_floor;
            }
        }
        // The files keep no row past the catalog's position, which is all that a dropped table needs.
        let dead_below = first_read.and_then(|first| meta.as_ref()?.dead_below(table, first))
            .map(|below| below.min(Version(base.0.saturating_add(1))));
        if let Some(below) = dead_below {
            let taken = taken(&jobs[planned..], &idle);
            jobs.extend(plan_dropped_table_jobs(&tries, base, witness, mask.as_ref(), &taken, meta.as_ref(), below, turn)?);
        }
        if let Some((policy, explicit_now)) = cold
            && let Some(now) = explicit_now.or_else(|| meta.as_ref().and_then(DbHead::witnessed_lo))
        {
            let taken = taken(&jobs[planned..], &idle);
            jobs.extend(plan_cold_graduation_jobs(
                &tries, base, witness, mask.as_ref(), &taken, meta.as_ref(), policy, now, turn,
            )?);
        }
        let redated = redate_capped(jobs.split_off(planned), &tries, witness, hits, meta.as_ref(), &held.withheld)?;
        jobs.extend(redated);
        if let Some(below) = dead_below {
            let older = before_drop(&tries, below);
            for job in &mut jobs[planned..] {
                job.dropped_below = job.names().any(|name| older.contains(&name)).then_some(below);
            }
        }
    }
    Ok(offer(jobs, &first, exclusive))
}

/// The files a further job may not take: those `jobs` take, and those withheld.
fn taken(jobs: &[CompactionJob], withheld: &BTreeSet<ObjectName>) -> BTreeSet<ObjectName> {
    jobs.iter().flat_map(CompactionJob::names).chain(withheld.iter().copied()).collect()
}

/// Whether two files came from one merge, or from rewrites in place of its outputs: they differ in date and epoch alone.
fn same_slot(left: &TrieKey, right: &TrieKey) -> bool {
    (left.level(), left.part(), left.through()) == (right.level(), right.part(), right.through())
}

/// The live files of the slot of `key`, `key`'s own among them, each with whether it is tainted.
fn slot_of(tries: &TableTries, key: &TrieKey, fold: Option<&DbHead>) -> Result<Vec<(CompactionInput, bool)>> {
    let mut slot = Vec::new();
    for file in tries.files().iter().filter(|file| i64::from(file.meta.level) == key.level() && file.meta.part == key.part()) {
        let input = CompactionInput::from_file(file, tries.table(), fold)?;
        if same_slot(&input.trie.key, key) { slot.push((input, file.tainted)); }
    }
    Ok(slot)
}

/// Whether the files of `slot` are rewritten together or not at all ([`redate_capped`]).
fn needs_new_dates(slot: &[(CompactionInput, bool)]) -> bool {
    slot.iter().any(|(input, _)| input.cap().is_some() && input.trie.key.recency().is_some())
}

/// Gives the rows of a capped historical file new dates when a job rewrites it.
///
/// A file's date is the last time one of its rows can be current, given every version that closed one. A cap hides some
/// of those versions, so a row they closed is current again, past the file's date. Reads therefore skip no capped file
/// by its date. The rewritten file has no cap, and under its old date every read at a later time would skip that row.
///
/// The rewrite of such a file takes every file of its slot and computes each date again from the rows the cap leaves.
/// Taking the whole slot leaves no other live file at the undated key of the output. A row closed by a version in
/// another file gets a later date than it needs, which hides nothing. A slot another job reads waits for a later plan,
/// and so does one with a file in `withheld`.
///
/// The output's epoch is above the job's base. An archived run of the slot is not a live file, and a new date can meet its
/// date. Every rewrite raises an epoch by one and takes a version of its own, or takes an epoch from here and publishes above
/// its base, so no file's epoch passes the version that published it, and no run published by the base has this one's key.
fn redate_capped(
    planned: Vec<CompactionJob>, tries: &TableTries, witness: Option<Version>, hits: &UnitHits, fold: Option<&DbHead>,
    withheld: &BTreeSet<ObjectName>,
) -> Result<Vec<CompactionJob>> {
    let mut jobs = Vec::with_capacity(planned.len());
    let mut redated: Vec<CompactionJob> = Vec::new();
    let mut waiting = Vec::new();
    for job in planned {
        let capped = matches!(job.inputs.as_slice(), [input] if input.cap().is_some())
            && job.recency_mode == RecencyMode::Preserve;
        if !capped {
            jobs.push(job);
            continue;
        }
        let slot = slot_of(tries, &job.inputs[0].trie.key, fold)?;
        if needs_new_dates(&slot) {
            waiting.push((job, slot));
        } else {
            jobs.push(job);
        }
    }
    let taken = taken(&jobs, withheld);
    for (mut job, slot) in waiting {
        if redated.iter().any(|other| same_slot(&other.output, &job.output)) { continue; }
        let tainted = slot.iter().any(|(_, tainted)| *tainted);
        if (tainted && witness.is_none()) || slot.iter().any(|(input, _)| taken.contains(&input.meta.object.name)) { continue; }
        let epoch = slot.iter().map(|(input, _)| input.trie.key.epoch()).max().unwrap_or(0).max(job.base.0)
            .checked_add(1).filter(|epoch| *epoch <= i64::MAX as u64)
            .ok_or_else(|| crate::invalid("Compaction epoch overflow"))?;
        job.output = TrieKey::new(job.output.level(), None, job.output.part().to_vec(), job.output.through())?.with_epoch(epoch);
        job.recency_mode = RecencyMode::Partition;
        job.absorbs_erase = witness.filter(|_| tainted);
        job.inputs = slot.into_iter().map(|(input, _)| input).collect();
        job.purge = job.names().filter_map(|name| hits.get(&name)).map(|hit| hit.rewrite_deadline).min();
        redated.push(job);
    }
    jobs.extend(redated);
    Ok(jobs)
}

/// The jobs in the order they are offered: those that remove closed units first, earliest rewrite deadline first, then every other
/// job by [`JobRank`]. While the database's removal is reprioritized (`exclusive`) and some job removes a closed unit, only those
/// jobs are offered, so that every worker the database has goes to its removal.
pub(crate) fn offer(mut jobs: Vec<CompactionJob>, first: &BTreeSet<TableRef>, exclusive: bool) -> Vec<CompactionJob> {
    if exclusive && jobs.iter().any(|job| job.purge.is_some()) {
        jobs.retain(|job| job.purge.is_some());
    }
    jobs.sort_by_key(|job| (job.rank(first.contains(&job.table)), job.purge.is_none(), job.purge));
    jobs
}

/// Pure planner for the rewrite of each file above level 0 that holds a closed unit and that no job in `taken` takes: alone, at
/// its own level and partition under the next epoch of its trie key, under `mask`. A tainted file is rewritten under the
/// erase `witness` or not at all.
pub fn plan_purge_jobs(
    tries: &TableTries, base: Version, witness: Option<Version>, mask: Option<&Arc<LineageErasures>>, hits: &UnitHits,
    taken: &BTreeSet<ObjectName>, fold: Option<&DbHead>,
) -> Result<Vec<CompactionJob>> {
    tries.files().iter()
        .filter(|file| file.meta.level >= 1 && !taken.contains(&file.meta.object.name) && (witness.is_some() || !file.tainted))
        .filter_map(|file| hits.get(&file.meta.object.name).map(|hit| (file, hit)))
        .map(|(file, hit)| {
            let meta = &file.meta;
            let input = CompactionInput::from_file(file, tries.table(), fold)?;
            let output = input.trie.key.clone().with_epoch(input.trie.key.epoch().saturating_add(1));
            Ok(CompactionJob {
                table: tries.table().clone(), base, part: meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
                inputs: vec![input], absorbs_erase: if file.tainted { witness } else { None }, horizon: None, certifies_pruning: false, retry_floor: None,
                dropped_below: None, mask: mask.cloned(), purge: Some(hit.rewrite_deadline),
            })
        })
        .collect()
}

/// A raised floor must be able to prune a table even when its files have no ordinary merge in common.
fn plan_pruning_job(
    tries: &TableTries, base: Version, witness: Option<Version>, mask: Option<&Arc<LineageErasures>>,
    horizon: Timestamp, fold: Option<&DbHead>,
) -> Result<Option<CompactionJob>> {
    let tainted = tries.files().iter().any(|file| file.tainted);
    if tries.files().is_empty() || (tainted && witness.is_none()) {
        return Ok(None);
    }
    let mut inputs = tries.files().iter().map(|file| CompactionInput::from_file(file, tries.table(), fold))
        .collect::<Result<Vec<_>>>()?;
    inputs.sort_by_key(|file| file.meta.object.name);
    let epoch = inputs.iter().map(|input| input.trie.key.epoch()).max().unwrap_or(0)
        .checked_add(1).ok_or_else(|| crate::invalid("Compaction epoch overflow"))?;
    let output = TrieKey::compacted(1, None, Vec::new(), inputs.iter().map(|input| &input.trie.key))?.with_epoch(epoch);
    Ok(Some(CompactionJob {
        table: tries.table().clone(), base, inputs, part: Vec::new(), output, recency_mode: RecencyMode::Partition,
        absorbs_erase: witness, horizon: Some(horizon), certifies_pruning: true, retry_floor: None, dropped_below: None, mask: mask.cloned(), purge: None,
    }))
}

/// One complete traversal from a raw catalog ordinal, before eligibility filters.
/// No copied inventory and no dependency on the previous turn succeeding.
pub(crate) fn planning_order<T>(items: &[T], turn: u64) -> impl Iterator<Item = &T> {
    let start = (turn % items.len().max(1) as u64) as usize;
    let (prefix, suffix) = items.split_at(start);
    suffix.iter().chain(prefix)
}

/// Every level-0 file rolls up with the table's root level-1 file into a new level-1 file; four current files of one
/// partition at one level split into the next level under that partition.
/// Files are taken in name order, which is the order their producer wrote them.
/// A file admitted before the table's latest erase is tainted: without `mask` no job takes it; with `mask`, any
/// compaction or fork-cap job that takes a tainted file applies the mask and witnesses the erase. No erasure-alone or
/// revocation rewrite is planned.
/// A file `fold` caps as a fork ancestor's is read under its cap by whichever job takes it, and one above level 0 that
/// no compaction job takes is rewritten alone under its cap, at most [`FORK_CAP_REWRITES_PER_PLAN`] of them, so that
/// the fork's capped image materializes.
/// A refused file is out of all of these. The trials come after them, so a trial that fails stops no other job.
#[expect(clippy::too_many_arguments, reason = "pure planning inputs from the caller and head image")]
fn table_jobs(
    tries: &TableTries, base: Version, witness: Option<Version>, mask: Option<&Arc<LineageErasures>>,
    horizon: Option<Timestamp>, fold: Option<&DbHead>, held: &HeldFiles, turn: u64,
) -> Result<Vec<CompactionJob>> {
    let tainted: BTreeSet<ObjectName> = tries.files().iter().filter(|file| file.tainted).map(|file| file.meta.object.name).collect();
    let idle = held.idle();
    let mut jobs = if held.apart.contains(tries.table()) {
        plan_apart_jobs(tries, base, &idle, witness.is_some(), fold)?
    } else {
        plan_compaction_jobs(tries, base, witness.is_some(), fold, &idle, turn)?
    };
    let trials = plan_trial_jobs(tries, base, held, &jobs, witness.is_some(), fold, turn)?;
    jobs.extend(trials);
    let taken = taken(&jobs, &idle);
    let unmasked = plan_mask_jobs(tries, base, &taken, witness.is_some(), fold, turn)?;
    let taken: BTreeSet<ObjectName> = taken.into_iter().chain(unmasked.iter().flat_map(CompactionJob::names)).collect();
    jobs.extend(unmasked);
    jobs.extend(plan_fork_cap_jobs(tries, base, &taken, witness.is_some(), fold, turn)?);
    if let Some(witness) = witness {
        for job in &mut jobs {
            if job.names().any(|name| tainted.contains(&name)) {
                job.absorbs_erase = Some(witness);
            }
        }
    }
    if let Some(mask) = mask {
        for job in &mut jobs {
            job.mask = Some(Arc::clone(mask));
        }
    }
    for job in &mut jobs {
        job.horizon = horizon.filter(|_| job.inputs.len() == tries.files().len());
    }
    Ok(jobs)
}

/// The most trials of one table in a plan.
pub(crate) const TRIALS_PER_PLAN: usize = 4;

/// Pure planner for the trials of `held.due`, at most [`TRIALS_PER_PLAN`] and in turn. Each takes one file alone, so that a
/// refusal is of that file and holds no other: a level-0 file in a roll-up of its own, and a file above level 0 at its
/// own level and partition under the next epoch of its trie key. A file that [`redate_capped`] rewrites with its slot is
/// one trial with the slot, however many files that has. A file that no job can take now uses up no trial.
fn plan_trial_jobs(
    tries: &TableTries, base: Version, held: &HeldFiles, planned: &[CompactionJob], masked: bool, fold: Option<&DbHead>, turn: u64,
) -> Result<Vec<CompactionJob>> {
    let blocked = taken(planned, &held.withheld);
    let mut jobs: Vec<CompactionJob> = Vec::new();
    for file in planning_order(tries.files(), turn).filter(|file| held.due.contains(&file.meta.object.name) && (masked || !file.tainted)) {
        if jobs.len() == TRIALS_PER_PLAN { break; }
        let input = CompactionInput::from_file(file, tries.table(), fold)?;
        if file.meta.class == FileClass::L0 {
            let job = roll_up(tries, base, vec![input], fold)?;
            // A worker finds a job by its output.
            if planned.iter().chain(&jobs).all(|other| other.output != job.output) { jobs.push(job); }
            continue;
        }
        if input.cap().is_some() {
            let slot = slot_of(tries, &input.trie.key, fold)?;
            if needs_new_dates(&slot) && (jobs.iter().any(|job| same_slot(&job.output, &input.trie.key))
                || slot.iter().any(|(member, tainted)| blocked.contains(&member.name()) || (*tainted && !masked)))
            {
                continue;
            }
        }
        let epoch = input.trie.key.epoch().checked_add(1).filter(|epoch| *epoch <= i64::MAX as u64)
            .ok_or_else(|| crate::invalid("Compaction epoch overflow"))?;
        let output = input.trie.key.clone().with_epoch(epoch);
        jobs.push(CompactionJob {
            table: tries.table().clone(), base, part: file.meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
            inputs: vec![input], absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
        });
    }
    Ok(jobs)
}

/// The compaction of a table whose files are refused together: each level-0 file outside `idle` rolls up alone, which frees
/// its level-0 place, and nothing splits or consolidates.
fn plan_apart_jobs(
    tries: &TableTries, base: Version, idle: &BTreeSet<ObjectName>, masked: bool, fold: Option<&DbHead>,
) -> Result<Vec<CompactionJob>> {
    let mut jobs: Vec<CompactionJob> = Vec::new();
    for file in tries.files().iter()
        .filter(|file| file.meta.class == FileClass::L0 && !idle.contains(&file.meta.object.name) && (masked || !file.tainted))
    {
        let job = roll_up(tries, base, vec![CompactionInput::from_file(file, tries.table(), fold)?], fold)?;
        if jobs.iter().all(|other| other.output != job.output) { jobs.push(job); }
    }
    Ok(jobs)
}

/// The rewrite of `inputs` into one file at the root of level 1.
///
/// A roll-up that takes a file an earlier one went past ends where that one ended. Its outputs would have the keys of the
/// earlier outputs, some still live and some archived, so it takes an epoch above them all, as a slot rewrite does
/// ([`redate_capped`]).
fn roll_up(tries: &TableTries, base: Version, inputs: Vec<CompactionInput>, fold: Option<&DbHead>) -> Result<CompactionJob> {
    let mut output = TrieKey::compacted(1, None, Vec::new(), inputs.iter().map(|input| &input.trie.key))?;
    let mut met = None;
    for file in tries.files().iter().filter(|file| file.meta.level == 1 && file.meta.part.is_empty()) {
        let key = CompactionInput::from_file(file, tries.table(), fold)?.trie.key;
        if same_slot(&key, &output) { met = met.max(Some(key.epoch().max(base.0))); }
    }
    if let Some(epoch) = met {
        let epoch = epoch.checked_add(1).filter(|epoch| *epoch <= i64::MAX as u64)
            .ok_or_else(|| crate::invalid("Compaction epoch overflow"))?;
        output = output.with_epoch(epoch);
    }
    Ok(CompactionJob {
        table: tries.table().clone(), base, inputs, part: Vec::new(), output, recency_mode: RecencyMode::Partition, absorbs_erase: None,
        horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
    })
}

/// The most capped files of one table that fork-cap rewrites take alone per plan.
pub const FORK_CAP_REWRITES_PER_PLAN: usize = 16;

/// Pure planner for fork-cap materialization: the capped files above level 0 not already in `taken`, each rewritten
/// alone under its cap at its own level and partition under the next epoch of its trie key.
pub fn plan_fork_cap_jobs(
    tries: &TableTries, base: Version, taken: &BTreeSet<ObjectName>, masked: bool, fold: Option<&DbHead>, turn: u64,
) -> Result<Vec<CompactionJob>> {
    let Some(fold) = fold.filter(|fold| fold.fork_edge().is_some() || !fold.fork_caps().is_empty()) else { return Ok(Vec::new()) };
    planning_order(tries.files(), turn)
        .filter(|file| {
            let must_rewrite = fold.inherited_cap(file.capped_at).is_some()
                || fold.fork_edge().is_some() && file.admitted == Version(0);
            file.meta.level >= 1 && !taken.contains(&file.meta.object.name) && must_rewrite && (masked || !file.tainted)
        })
        .take(FORK_CAP_REWRITES_PER_PLAN)
        .map(|file| {
            let meta = &file.meta;
            let input = CompactionInput::from_file(file, tries.table(), Some(fold))?;
            let output = input.trie.key.clone().with_epoch(input.trie.key.epoch().saturating_add(1));
            Ok(CompactionJob {
                table: tries.table().clone(), base, part: meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
                inputs: vec![input], absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
            })
        })
        .collect()
}

/// The most quiet `rtdb$receipts` files rewritten alone for bounded receipt reclamation per plan.
pub const RECEIPT_RECLAMATION_REWRITES_PER_PLAN: usize = 4;

/// Pure planner for quiet `rtdb$receipts` files above level 0 whose earliest bounded retry horizon `retry_floor`
/// has reached and that no other job in `taken` consumes. Rewrites at most
/// [`RECEIPT_RECLAMATION_REWRITES_PER_PLAN`] files alone under the next epoch of each file's trie key.
/// Perpetual-only files carry no `earliest_retry_horizon` and are never selected.
#[expect(clippy::too_many_arguments, reason = "the turn selects among otherwise eligible files")]
pub fn plan_receipt_reclamation_jobs(
    tries: &TableTries,
    base: Version,
    witness: Option<Version>,
    mask: Option<&Arc<LineageErasures>>,
    taken: &BTreeSet<ObjectName>,
    fold: Option<&DbHead>,
    retry_floor: Timestamp, turn: u64,
) -> Result<Vec<CompactionJob>> {
    if *tries.table() != rtdb_fold_core::temporal::time_map::receipts_table() {
        return Ok(Vec::new());
    }
    planning_order(tries.files(), turn)
        .filter(|file| {
            file.meta.level >= 1
                && !taken.contains(&file.meta.object.name)
                && (witness.is_some() || !file.tainted)
                && rtdb_value::retry_identity::expired(crate::jobs::file_horizon(file), Some(retry_floor))
        })
        .take(RECEIPT_RECLAMATION_REWRITES_PER_PLAN)
        .map(|file| {
            let meta = &file.meta;
            let input = CompactionInput::from_file(file, tries.table(), fold)?;
            let epoch = input.trie.key.epoch().checked_add(1)
                .filter(|epoch| *epoch <= i64::MAX as u64)
                .ok_or_else(|| crate::invalid("Compaction epoch overflow"))?;
            let output = input.trie.key.clone().with_epoch(epoch);
            Ok(CompactionJob {
                table: tries.table().clone(),
                base,
                part: meta.part.clone(),
                output,
                recency_mode: RecencyMode::Preserve,
                inputs: vec![input],
                absorbs_erase: if file.tainted { witness } else { None },
                horizon: None,
                certifies_pruning: false,
                retry_floor: Some(retry_floor),
                dropped_below: None,
                mask: mask.cloned(),
                purge: None,
            })
        })
        .collect()
}

/// The most quiet files of one table rewritten alone per plan to leave out what a drop of the table hides.
const DROPPED_TABLE_REWRITES_PER_PLAN: usize = 4;

/// The files of `tries` that can hold a row below `below`.
fn before_drop(tries: &TableTries, below: Version) -> BTreeSet<ObjectName> {
    tries.files().iter().filter(|file| file.first < below).map(|file| file.meta.object.name).collect()
}

/// Pure planner for the files above level 0 that can hold a row below `below`, hidden by a drop of the table, and that no
/// job in `taken` takes: each alone under the next epoch of its trie key, at most [`DROPPED_TABLE_REWRITES_PER_PLAN`]. A file
/// that keeps nothing is not written again, and one that keeps later rows says so, so none is offered twice.
#[expect(clippy::too_many_arguments, reason = "pure planner inputs mirror plan_receipt_reclamation_jobs")]
fn plan_dropped_table_jobs(
    tries: &TableTries, base: Version, witness: Option<Version>, mask: Option<&Arc<LineageErasures>>,
    taken: &BTreeSet<ObjectName>, fold: Option<&DbHead>, below: Version, turn: u64,
) -> Result<Vec<CompactionJob>> {
    planning_order(tries.files(), turn)
        .filter(|file| file.meta.level >= 1 && file.first < below && !taken.contains(&file.meta.object.name)
            && (witness.is_some() || !file.tainted))
        .take(DROPPED_TABLE_REWRITES_PER_PLAN)
        .map(|file| {
            let input = CompactionInput::from_file(file, tries.table(), fold)?;
            let epoch = input.trie.key.epoch().checked_add(1).filter(|epoch| *epoch <= i64::MAX as u64)
                .ok_or_else(|| crate::invalid("Compaction epoch overflow"))?;
            let output = input.trie.key.clone().with_epoch(epoch);
            Ok(CompactionJob {
                table: tries.table().clone(), base, part: file.meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
                inputs: vec![input], absorbs_erase: if file.tainted { witness } else { None }, horizon: None,
                certifies_pruning: false, retry_floor: None, dropped_below: Some(below), mask: mask.cloned(), purge: None,
            })
        })
        .collect()
}

/// The most aged warm historical (`r<date>`) Arrow IPC files graduated to cold Parquet per plan.
pub const COLD_GRADUATION_REWRITES_PER_PLAN: usize = 4;

/// Pure planner for graduating aged warm historical (`r<date>`) Arrow IPC files above level 0 into cold Parquet.
///
/// Warm Arrow IPC compaction outputs carry a `run_index`, whereas cold Parquet outputs clear `run_index`,
/// so once a file graduates to cold Parquet it is never offered for graduation again.
#[expect(clippy::too_many_arguments, reason = "pure planner inputs mirror plan_receipt_reclamation_jobs")]
pub fn plan_cold_graduation_jobs(
    tries: &TableTries,
    base: Version,
    witness: Option<Version>,
    mask: Option<&Arc<LineageErasures>>,
    taken: &BTreeSet<ObjectName>,
    fold: Option<&DbHead>,
    policy: ColdTierPolicy,
    now: Timestamp, turn: u64,
) -> Result<Vec<CompactionJob>> {
    let warm_micros = policy.warm_window_micros()?;
    planning_order(tries.files(), turn)
        .filter(|file| {
            file.meta.class == FileClass::Historical
                && file.meta.level >= 1
                && file.descriptor.run_index.is_some()
                && !taken.contains(&file.meta.object.name)
                && (witness.is_some() || !file.tainted)
        })
        .filter_map(|file| {
            let input = match CompactionInput::from_file(file, tries.table(), fold) {
                Ok(input) => input,
                Err(error) => return Some(Err(error)),
            };
            let ceiling = input.trie.key.recency().and_then(partition_ceiling)?;
            if !needs_cold_graduation(
                file.meta.class == FileClass::Historical,
                file.meta.level,
                ceiling.0,
                now.0,
                warm_micros,
                file.descriptor.run_index.is_some(),
            ) {
                return None;
            }
            Some(Ok((file, input)))
        })
        .take(COLD_GRADUATION_REWRITES_PER_PLAN)
        .map(|entry| {
            let (file, input) = entry?;
            let meta = &file.meta;
            let epoch = input.trie.key.epoch().checked_add(1)
                .filter(|epoch| *epoch <= i64::MAX as u64)
                .ok_or_else(|| crate::invalid("Compaction epoch overflow"))?;
            let output = input.trie.key.clone().with_epoch(epoch);
            Ok(CompactionJob {
                table: tries.table().clone(),
                base,
                part: meta.part.clone(),
                output,
                recency_mode: RecencyMode::Preserve,
                inputs: vec![input],
                absorbs_erase: if file.tainted { witness } else { None },
                horizon: None,
                certifies_pruning: false,
                retry_floor: None,
                dropped_below: None,
                mask: mask.cloned(),
                purge: None,
            })
        })
        .collect()
}

/// The most masked files of one table that materialization rewrites alone per plan (SHARD-v2 R60 P1 §5): the bound on its
/// rate, so a composition's masks drain without crowding out the database's own compaction.
pub const MASK_REWRITES_PER_PLAN: usize = 4;

/// Pure planner for materialization (SHARD-v2 R60 P1 §5): the masked files not already in `taken`, at most
/// [`MASK_REWRITES_PER_PLAN`] of them, each rewritten alone at its own level and partition under the next epoch of its trie
/// key, read at its mask, so the output holds only the cells the catalog reads it at and carries no mask. A file of level 0
/// is left to the roll-up, which takes every level-0 file. A tainted file is rewritten only by a planner with a covering
/// erasure mask, as every other job is. At N = 1 no file is masked and nothing is planned.
pub fn plan_mask_jobs(
    tries: &TableTries, base: Version, taken: &BTreeSet<ObjectName>, masked: bool, fold: Option<&DbHead>, turn: u64,
) -> Result<Vec<CompactionJob>> {
    planning_order(tries.files(), turn)
        .filter(|file| file.serving_cells.is_some() && file.meta.level >= 1 && !taken.contains(&file.meta.object.name) && (masked || !file.tainted))
        .take(MASK_REWRITES_PER_PLAN)
        .map(|file| {
            let meta = &file.meta;
            let input = CompactionInput::from_file(file, tries.table(), fold)?;
            let output = input.trie.key.clone().with_epoch(input.trie.key.epoch().saturating_add(1));
            Ok(CompactionJob {
                table: tries.table().clone(), base, part: meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
                inputs: vec![input], absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
            })
        })
        .collect()
}

fn oldest_tainted(tries: &TableTries) -> Option<Version> {
    tries.files().iter().filter(|file| file.tainted).map(|file| file.admitted).min()
}

/// Ordinary roll-up, current level splits and historical consolidation.
///
/// Roll-ups and splits go past a file in `withheld`, as they go past a tainted file that has no mask. A row keeps its
/// system time wherever it lies, and a row whose successor is in the file left out is dated as if it were still current,
/// which hides nothing. Such a job never takes every file, so it has no horizon and drops no superseded version.
/// A historical window must be unbroken in scan precedence, so none spans a file left out.
pub fn plan_compaction_jobs(
    tries: &TableTries, base: Version, masked: bool, fold: Option<&DbHead>, withheld: &BTreeSet<ObjectName>, turn: u64,
) -> Result<Vec<CompactionJob>> {
    let table = tries.table();
    let mut files = tries.files().iter().filter(|file| masked || !file.tainted)
        .map(|file| CompactionInput::from_file(file, tries.table(), fold))
        .collect::<Result<Vec<_>>>()?;
    files.sort_by_key(|file| file.meta.object.name);
    let usable = |file: &CompactionInput| !withheld.contains(&file.name());
    let mut jobs = Vec::new();
    let l0: Vec<CompactionInput> = files.iter().filter(|file| file.meta.class == FileClass::L0 && usable(file)).cloned().collect();
    if !l0.is_empty() {
        let inputs = files.iter().filter(|file| file.meta.class == FileClass::Current && file.meta.level == 1 && file.meta.part.is_empty() && usable(file))
            .cloned().chain(l0).collect();
        jobs.push(roll_up(tries, base, inputs, fold)?);
        return Ok(jobs);
    }
    let mut groups: BTreeMap<(u32, Vec<u8>), Vec<&CompactionInput>> = BTreeMap::new();
    for file in files.iter().filter(|file| file.meta.class == FileClass::Current && file.meta.level >= 1 && usable(file)) {
        groups.entry((file.meta.level, file.meta.part.clone())).or_default().push(file);
    }
    let mut taken = BTreeSet::new();
    for ((level, part), mut group) in groups {
        group.retain(|file| !taken.contains(&file.meta.object.name));
        if group.len() < 4 { continue; }
        let next = level.checked_add(1).ok_or_else(|| crate::invalid("Compaction level overflow"))?;
        let mut inputs: Vec<CompactionInput> = group.into_iter().take(4).cloned().collect();
        let mut output = TrieKey::compacted(i64::from(next), None, part.clone(), inputs.iter().map(|input| &input.trie.key))?;
        // A file that `redate_capped` made current again sits at its old position, whose first occupant may already be
        // one level up. Two live files cannot share a key, so this merge takes the one its output would meet.
        let met = tries.files().iter().filter(|file| file.meta.class == FileClass::Current && file.meta.level == next && file.meta.part == part)
            .map(|file| Ok((CompactionInput::from_file(file, tries.table(), fold)?, file.tainted)))
            .collect::<Result<Vec<_>>>()?.into_iter().find(|(file, _)| same_slot(&file.trie.key, &output));
        if let Some((met, tainted)) = met {
            if (tainted && !masked) || !usable(&met) { continue; }
            let epoch = met.trie.key.epoch().checked_add(1).filter(|epoch| *epoch <= i64::MAX as u64)
                .ok_or_else(|| crate::invalid("Compaction epoch overflow"))?;
            output = output.with_epoch(epoch);
            inputs.push(met);
        }
        taken.extend(inputs.iter().map(|input| input.meta.object.name));
        jobs.push(CompactionJob {
            table: table.clone(), base, inputs, part, output, recency_mode: RecencyMode::Preserve,
            absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
        });
    }
    // A skipped tainted file could stand between two candidates in scan precedence.
    if jobs.is_empty() && files.len() == tries.files().len()
        && files.iter().filter(|file| file.meta.class == FileClass::Historical).take(4).count() == 4
    {
        files.sort_by(|a, b| a.trie.key.scan_precedence().cmp(&b.trie.key.scan_precedence()));
        let mut best = None;
        // Preserve the cost winner on turn zero and whenever the nominated
        // raw window is ineligible. Never wrap a merge across scan precedence.
        let nominated = turn % (files.len() - 2) as u64;
        for (index, run) in files.windows(4).enumerate() {
            let last = &run[3].trie.key;
            let Some(date) = last.recency() else { continue };
            if !run.iter().all(|file| file.meta.class == FileClass::Historical && usable(file)
                && file.trie.key.level() == last.level() && file.trie.key.part() == last.part()
                && file.trie.key.recency() == Some(date)
                // Its rows need new dates, which this merge does not compute.
                && file.cap().is_none())
            {
                continue;
            }
            // Avoid folding a growing output into every small flush.
            let smallest = run.iter().map(|file| file.trie.data_file_size).min().expect("Four files");
            if run.iter().any(|file| file.trie.data_file_size > smallest.saturating_mul(2)) {
                continue;
            }
            // All candidates remove three descriptors. Prefer fewer input bytes
            // while old roots may still retain the entire input generation.
            let missing = run.iter().filter(|file| file.trie.metadata_file_size.is_none()).count();
            let known = run.iter().map(|file| i128::from(file.trie.data_file_size)
                + i128::from(file.trie.metadata_file_size.unwrap_or_default())).sum::<i128>();
            let cost = (nominated != index as u64 + 1, missing, known);
            if best.is_none_or(|(previous, _)| cost < previous) {
                best = Some((cost, run));
            }
        }
        if let Some((_, run)) = best {
            let last = &run[3].trie.key;
            // Reuse the last scan position in a fresh epoch. No outside source changes sides
            // of a same-time tie, and the maximum through position survives a resumed scan.
            let epoch = last.epoch().checked_add(1).filter(|epoch| *epoch <= i64::MAX as u64)
                .ok_or_else(|| crate::invalid("Compaction epoch overflow"))?;
            jobs.push(CompactionJob {
                table: table.clone(), base, inputs: run.to_vec(), part: last.part().to_vec(),
                output: last.clone().with_epoch(epoch), recency_mode: RecencyMode::Preserve,
                absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
            });
        }
    }
    Ok(jobs)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A level-1 file admitted at position 1.
    pub(crate) fn input(seq: u64, class: FileClass, cap: Option<ForkCap>) -> CompactionInput {
        use rtdb_value::object::PhysicalObjectName;

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        let name = PhysicalObjectName { sequence: seq, ..producer }.history_name();
        let metadata = PhysicalObjectName { sequence: seq + 10_000, ..producer }.history_name();
        let object = |name: ObjectName| Some(publication::PhysicalObject {
            name: Some(name.into()), length: Some(0), sha256: Some(vec![0; 32]), ..Default::default()
        });
        let trie = CatalogTrie::published(&publication::File {
            data: object(name), metadata: object(metadata),
            trie_key: Some(TrieKey::new(1, None, Vec::new(), Version(seq)).unwrap().to_string()),
            ..Default::default()
        }).unwrap();
        CompactionInput {
            meta: FileMeta { object: ObjectRef { name, digest: [0; 32] }, level: 1, part: Vec::new(), class },
            admitted: Version(1),
            trie: trie.with_fork_cap(cap),
            edges: [ObjectRef { name, digest: [0; 32] }, ObjectRef { name: metadata, digest: [0; 32] }],
            data_digest: [0; 32],
        }
    }

    fn job(table: &str, inputs: Vec<CompactionInput>, absorbs_erase: Option<Version>, horizon: Option<Timestamp>) -> CompactionJob {
        let table = TableRef::new("public", table);
        CompactionJob {
            output: TrieKey::l0(Version(99)).unwrap(), table, base: Version(1), inputs, part: Vec::new(), recency_mode: RecencyMode::Preserve,
            absorbs_erase, horizon, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
        }
    }

    #[test]
    fn an_indexed_tables_cap_rewrites_are_planned_after_erasures_and_before_compaction_and_an_unindexed_tables_last() {
        let capped = Some(ForkCap { at: 7, position: 5, system_time: Timestamp(5), valid_time: None });
        let mut jobs = vec![
            job("plain", vec![input(1, FileClass::Current, capped)], None, None),
            job("plain", (2..6).map(|seq| input(seq, FileClass::Current, None)).collect(), None, None),
            job("plain", vec![input(6, FileClass::Historical, None)], None, Some(Timestamp(9))),
            job("indexed", vec![input(7, FileClass::Historical, capped)], None, Some(Timestamp(9))),
            job("plain", vec![input(8, FileClass::Current, None)], Some(Version(1)), None),
        ];
        let indexed = BTreeSet::from([TableRef::new("public", "indexed")]);
        jobs.sort_by_key(|job| job.rank(indexed.contains(&job.table)));
        let ranks: Vec<_> = jobs.iter().map(|job| (job.rank(indexed.contains(&job.table)), job.inputs[0].meta.object.name.seq)).collect();
        assert_eq!(ranks, [
            (JobRank::Erasure, 8), (JobRank::RestoreIndexes, 7), (JobRank::Compaction, 2), (JobRank::Horizon, 6), (JobRank::Materialize, 1),
        ], "a capped historical file under the horizon still ranks as its table's cap rewrite");
    }

    fn purging(table: &str, seq: u64, deadline: i64) -> CompactionJob {
        CompactionJob { purge: Some(Timestamp(deadline)), ..job(table, vec![input(seq, FileClass::Current, None)], None, None) }
    }

    fn order(jobs: &[CompactionJob]) -> Vec<u64> { jobs.iter().map(|job| job.inputs[0].meta.object.name.seq).collect() }

    #[test]
    fn jobs_that_remove_closed_units_run_first_earliest_deadline_first_ahead_of_compaction() {
        let compaction = job("plain", (1..5).map(|seq| input(seq, FileClass::Current, None)).collect(), None, None);
        let erasure = job("plain", vec![input(9, FileClass::Current, None)], Some(Version(1)), None);
        let jobs = vec![compaction, purging("plain", 7, 300), erasure, purging("other", 8, 100), purging("plain", 6, 200)];
        let offered = offer(jobs, &BTreeSet::new(), false);
        assert_eq!(order(&offered), [8, 6, 7, 9, 1], "unit removals run by deadline before erase witnesses and compaction");
    }

    #[test]
    fn a_reprioritized_removal_offers_only_its_jobs_and_an_on_track_one_offers_every_job() {
        let compaction = || job("plain", (1..5).map(|seq| input(seq, FileClass::Current, None)).collect(), None, None);
        let jobs = || vec![compaction(), purging("plain", 7, 300), purging("plain", 6, 200)];
        assert_eq!(order(&offer(jobs(), &BTreeSet::new(), true)), [6, 7], "compaction waits while the removal is behind");
        assert_eq!(order(&offer(jobs(), &BTreeSet::new(), false)), [6, 7, 1]);
        assert_eq!(order(&offer(vec![compaction()], &BTreeSet::new(), true)), [1], "with nothing to remove, nothing is withheld");
    }

    #[test]
    fn a_job_that_removes_closed_units_ranks_as_an_erasure() {
        assert_eq!(purging("plain", 1, 5).rank(false), JobRank::Erasure);
        assert_eq!(purging("plain", 1, 5).purge_deadline(), Some(Timestamp(5)));
    }

    #[test]
    fn an_ordered_index_only_tables_cap_rewrite_ranks_before_compaction() {
        use rtdb_fold_persisted::meta::{BranchTable, IndexDefinition};
        let (ordered, plain) = (TableRef::new("public", "ordered"), TableRef::new("public", "plain"));
        let index = IndexDefinition { name: "by_v".into(), column: "v".into(), additional_columns: Vec::new() };
        let definition = BranchTable { indexes: BTreeMap::from([(index.name.clone(), index)]), ..BranchTable::default() };
        let meta = DbHead::genesis([1; 16]).define(ordered.clone(), definition, Timestamp::MIN).unwrap()
            .define(plain.clone(), BranchTable::default(), Timestamp::MIN).unwrap();
        assert!(meta.declares_accelerators(&ordered) && !meta.declares_accelerators(&plain));
        let cap = ForkCap { at: 7, position: 5, system_time: Timestamp(5), valid_time: None };
        let rewrite = job("ordered", vec![input(1, FileClass::Current, Some(cap))], None, None);
        let compaction = job("plain", (2..6).map(|seq| input(seq, FileClass::Current, None)).collect(), None, None);
        let (rewrite, compaction) = (rewrite.rank(meta.declares_accelerators(&ordered)), compaction.rank(meta.declares_accelerators(&plain)));
        assert_eq!((rewrite, compaction), (JobRank::RestoreIndexes, JobRank::Compaction));
        assert!(rewrite < compaction);
    }

    #[tokio::test]
    async fn quiet_receipt_files_are_planned_once_witnessed_lo_reaches_earliest_horizon_and_never_loop_on_perpetual_files() {
        use rtdb_catalog::{CatalogEvent, TableCatalog, publish::Publication};
        use rtdb_fold_persisted::catalog::PageCache;
        use rtdb_value::{coord::SpaceId, object::PhysicalObjectName};

        let table = rtdb_fold_core::temporal::time_map::receipts_table();
        let make_file = |seq: u64, earliest_retry_horizon: Option<i64>| {
            let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
            let name = PhysicalObjectName { sequence: seq, ..producer }.history_name();
            let metadata = PhysicalObjectName { sequence: seq + 10_000, ..producer }.history_name();
            let object = |name: ObjectName| Some(publication::PhysicalObject {
                name: Some(name.into()), length: Some(128), sha256: Some(vec![seq as u8; 32]), ..Default::default()
            });
            publication::File {
                data: object(name),
                metadata: object(metadata),
                trie_key: Some(TrieKey::new(1, None, Vec::new(), Version(seq)).unwrap().to_string()),
                summary: Some(publication::Summary { earliest_retry_horizon, ..Default::default() }),
                ..Default::default()
            }
        };
        let build_tries = |files: Vec<publication::File>, erase_after_first: bool| {
            let table = table.clone();
            async move {
                let store = rtdb_unit_store::memory::writer();
                let mut catalog = BoundedCatalog::empty(
                    SpaceId([1; 32]),
                    TableCatalog::default().with_entries_for([table.clone()]).unwrap(),
                    store,
                    rtdb_keys::memory::object_name_key(),
                    PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
                );
                let oid = catalog.table_catalog().entry(&table).unwrap().oid;
                let mut version = 1u64;
                for (index, file) in files.into_iter().enumerate() {
                    let flushed = Version(index as u64);
                    let publication = Publication {
                        table_oid: oid, base: rtdb_value::coord::Lsn(flushed.0), inputs: Vec::new(),
                        tail: Some((flushed, Version(flushed.0 + 1))), outputs: vec![ObjectRef::try_from(&file).unwrap()],
                        drop_markers_below: None, absorbs_erase: None, horizon: None,
                    };
                    let record = PublishRecord::fixture(&publication, vec![file]).unwrap();
                    catalog = catalog.step(Version(version), &CatalogEvent::Publish(record)).unwrap();
                    version += 1;
                    if erase_after_first && index == 0 {
                        let (taints, _owed) = rtdb_catalog::Taint::erased(
                            Version(version), Timestamp(1), vec![(table.clone(), rtdb_value::id::Iid([1; 16]), 0)],
                        );
                        for event in &taints {
                            catalog = catalog.step(Version(version), event).unwrap();
                        }
                        version += 1;
                    }
                }
                catalog.tries(&table).await.unwrap()
            }
        };

        // File 1 (horizon 50) is tainted by an erase after it; file 2 (100), file 3 (200), file 4 (perpetual) are clean.
        let tries = build_tries(vec![
            make_file(1, Some(50)),
            make_file(2, Some(100)),
            make_file(3, Some(200)),
            make_file(4, None),
        ], true).await;

        use crate::jobs::ReceiptWork;
        assert_eq!(ReceiptWork::from_files(&tries, None),
            ReceiptWork { rewrite_pending: false, next_witness: Some(Timestamp(50)) });
        assert_eq!(ReceiptWork::from_files(&tries, Some(Timestamp(99))),
            ReceiptWork { rewrite_pending: true, next_witness: Some(Timestamp(100)) });
        assert_eq!(ReceiptWork::from_files(&tries, Some(Timestamp(100))),
            ReceiptWork { rewrite_pending: true, next_witness: Some(Timestamp(200)) });
        assert_eq!(ReceiptWork::from_files(&tries, Some(Timestamp(200))),
            ReceiptWork { rewrite_pending: true, next_witness: None });
        let perpetual = build_tries(vec![make_file(11, None)], false).await;
        assert_eq!(ReceiptWork::from_files(&perpetual, Some(Timestamp(200))), ReceiptWork::default());

        assert!(plan_receipt_reclamation_jobs(&tries, Version(10), None, None, &BTreeSet::new(), None, Timestamp(99), 0).unwrap().is_empty(),
            "tainted file waits for witness and untainted bounded files have horizons above floor");

        let at_100 = plan_receipt_reclamation_jobs(&tries, Version(10), None, None, &BTreeSet::new(), None, Timestamp(100), 0).unwrap();
        assert_eq!(at_100.len(), 1);
        assert_eq!(at_100[0].inputs[0].meta.object.name.seq, 2);
        assert_eq!(at_100[0].rank(false), JobRank::ReceiptReclamation);
        assert_eq!(at_100[0].output.epoch(), 1);

        // Once the expired file is replaced by a perpetual-only file (earliest_retry_horizon = None), no loop is planned.
        let after = build_tries(vec![
            make_file(10, None),
            make_file(3, Some(200)),
            make_file(4, None),
        ], false).await;
        assert!(plan_receipt_reclamation_jobs(&after, Version(11), None, None, &BTreeSet::new(), None, Timestamp(100), 0).unwrap().is_empty());

        let backlog = build_tries((1..=9).map(|id| make_file(id, Some(50))).collect(), false).await;
        let mut attempted = BTreeSet::new();
        for turn in 0..9 {
            let jobs = plan_receipt_reclamation_jobs(
                &backlog, Version(20), None, None, &BTreeSet::new(), None, Timestamp(100), turn,
            ).unwrap();
            assert_eq!(jobs.len(), RECEIPT_RECLAMATION_REWRITES_PER_PLAN);
            attempted.insert(jobs[0].inputs[0].meta.object.name);
        }
        assert_eq!(attempted.len(), 9);

        // Exclusive closed-unit removal withholds receipt reclamation jobs.
        let offered = offer(vec![at_100[0].clone(), purging("plain", 7, 300)], &BTreeSet::new(), true);
        assert_eq!(order(&offered), [7]);
    }

    #[tokio::test]
    async fn aged_warm_historical_files_plan_cold_graduation_once_and_stop_once_parquet() {
        use rtdb_catalog::{CatalogEvent, TableCatalog, publish::Publication};
        use rtdb_fold_persisted::catalog::PageCache;
        use rtdb_format::run_index::RunIndexRef;
        use rtdb_value::{calendar::CivilDate, coord::SpaceId, object::PhysicalObjectName};

        const DAY: i64 = 86_400_000_000;
        let table = TableRef::new("public", "events");
        let old_day = CivilDate::from_epoch_day(10).unwrap();
        let warm_day = CivilDate::from_epoch_day(95).unwrap();
        let now = Timestamp(100 * DAY);

        let make_file = |seq: u64, recency: Option<CivilDate>, warm_arrow: bool| {
            let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
            let name = PhysicalObjectName { sequence: seq, ..producer }.history_name();
            let metadata = PhysicalObjectName { sequence: seq + 10_000, ..producer }.history_name();
            let object = |name: ObjectName| Some(publication::PhysicalObject {
                name: Some(name.into()), length: Some(128), sha256: Some(vec![seq as u8; 32]), ..Default::default()
            });
            publication::File {
                data: object(name),
                metadata: object(metadata),
                trie_key: Some(TrieKey::new(1, recency, Vec::new(), Version(seq)).unwrap().to_string()),
                run_index: warm_arrow.then(|| RunIndexRef { prefix_length: 64 }.into()),
                ..Default::default()
            }
        };

        let store = rtdb_unit_store::memory::writer();
        let mut catalog = BoundedCatalog::empty(
            SpaceId([2; 32]),
            TableCatalog::default().with_entries_for([table.clone()]).unwrap(),
            store,
            rtdb_keys::memory::object_name_key(),
            PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
        );
        let oid = catalog.table_catalog().entry(&table).unwrap().oid;
        let files = vec![
            make_file(1, None, true),            // current rc -> never graduates
            make_file(2, Some(warm_day), true),  // warm r<date> inside 14-day window -> stays warm
            make_file(3, Some(old_day), true),   // aged warm Arrow r<date> -> graduates
            make_file(4, Some(old_day), false),  // already cold Parquet (run_index = None) -> skipped
        ];
        for (index, file) in files.into_iter().enumerate() {
            let flushed = Version(index as u64);
            let publication = Publication {
                table_oid: oid, base: rtdb_value::coord::Lsn(flushed.0), inputs: Vec::new(),
                tail: Some((flushed, Version(flushed.0 + 1))), outputs: vec![ObjectRef::try_from(&file).unwrap()],
                drop_markers_below: None, absorbs_erase: None, horizon: None,
            };
            let record = PublishRecord::fixture(&publication, vec![file]).unwrap();
            catalog = catalog.step(Version(index as u64 + 2), &CatalogEvent::Publish(record)).unwrap();
        }

        let tries = catalog.tries(&table).await.unwrap();
        let policy = ColdTierPolicy::default();
        let planned = plan_cold_graduation_jobs(
            &tries, Version(10), None, None, &BTreeSet::new(), None, policy, now, 0,
        ).unwrap();
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].inputs[0].meta.object.name.seq, 3);
        assert!(planned[0].is_cold_graduation_rewrite());
        assert_eq!(planned[0].rank(false), JobRank::ColdGraduation);
        assert_eq!(planned[0].output.epoch(), 1);
        assert_eq!(planned[0].recency_mode(), RecencyMode::Preserve);

        // Cold graduation ranks below ordinary compaction and is withheld under exclusive erasure removal.
        let compaction = job("events", (11..15).map(|seq| input(seq, FileClass::Current, None)).collect(), None, None);
        let offered = offer(vec![planned[0].clone(), compaction], &BTreeSet::new(), false);
        assert_eq!(order(&offered), [11, 3]);
        let exclusive = offer(vec![planned[0].clone(), purging("events", 7, 300)], &BTreeSet::new(), true);
        assert_eq!(order(&exclusive), [7]);
    }
}

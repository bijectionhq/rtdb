use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};
use rtdb_index::section::SectionKey;
use serde::{Deserialize, Serialize};
use rtdb_catalog::{DroppedBelow, PublishRecord, RetryFloor, proto::publication};
use rtdb_format_keys::table_keys::TrieKey;
use rtdb_catalog::CatalogTrie;
use rtdb_fold_persisted::catalog::{BoundedCatalog, CatalogFile, TableTries};
use rtdb_fold_persisted::history::DbHead;
use rtdb_catalog::ForkCap;
use rtdb_store::ExpectedObject;
use rtdb_format::trie::{FileClass, FileMeta};
use {
    rtdb_storage_encoding::coord::Version,
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_storage_encoding::object::{ObjectName, ObjectRef},
};

use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_core::temporal::time_map::is_receipts_table;

use crate::compact::cold_tier::{ColdTierPolicy, DEFAULT_TARGET_COLD_FILE_BYTES, partition_ceiling};
use crate::compact::archive_step::cold_eligible;
use crate::compact::neighbour_step::{merge_together, rewritten_alone, target_bytes};
use crate::job_plan_step;
pub use crate::job_plan_step::JobRank;
use crate::job_step::{Met, first_of, in_turn, may_be_rewritten, place_beside};
use crate::unit_purge::UnitHits;
use crate::walk::{each, unless_failed};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecencyMode { Partition, Preserve }

/// A job, by its identity at its root.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum JobKind {
    /// The compaction of `table` whose output trie is `output`.
    Compaction { table: TableRef, output: String },
    /// An intrinsic entity-history job names one trie and has no declaration generation or pack repair.
    Artefact { table: TableRef, kind: String, generation: Option<u64>, tries: Vec<String>, repair: bool },
    /// One live trie's missing section of an index maintained at the root.
    Sections { key: SectionKey, trie: String },
    /// Offload aged compacted cold runs of `table` from the hot catalog into an immutable `ColdManifest`.
    ColdOffload { table: TableRef },
    /// The successor of `key`'s table's cold manifest `manifest` recording `key`'s section on every run of it that owes it:
    /// cold runs are sectioned where they lie.
    ColdSections { key: SectionKey, manifest: String },
    /// The successor of `table`'s cold manifest `manifest` settling every run's erasure through the table's latest erase,
    /// once the erase job's audit settled each erase after the manifest's settlement (`spec/erasure.allium`
    /// `SettleColdErasure`).
    ColdErasure { table: TableRef, manifest: String },
}

impl JobKind {
    pub(crate) fn table(&self) -> &TableRef {
        match self {
            Self::Compaction { table, .. }
            | Self::Artefact { table, .. }
            | Self::ColdOffload { table }
            | Self::ColdErasure { table, .. } => table,
            Self::Sections { key, .. } | Self::ColdSections { key, .. } => &key.table,
        }
    }
}

pub(crate) fn file_horizon(file: &CatalogFile) -> Option<Timestamp> {
    file.descriptor.summary.as_ref().and_then(|summary| summary.earliest_retry_horizon).map(Timestamp)
}

/// The files of a database that a rewrite could not account for, as one plan treats them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct HeldFiles {
    /// No job takes these.
    pub withheld: BTreeSet<ObjectName>,
    /// Only a trial takes these ([`plan_trial_jobs`]), or a rewrite of the whole slot of one ([`redate_capped`]).
    pub due: BTreeSet<ObjectName>,
    /// The tables whose files pass alone and are refused together. No job of these merges files that can go alone.
    pub apart: BTreeSet<TableRef>,
    /// The runs that the cold form cannot hold. Every job but a graduation takes these.
    pub warm: BTreeSet<ObjectName>,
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
    }

    /// The metadata object that `descriptor` names, with its complete digest.
    fn metadata_edge(descriptor: &publication::File) -> Result<ObjectRef> {
        let metadata = descriptor.metadata.as_ref()
            .ok_or_else(|| crate::invalid("A compaction input must name its metadata object"))?;
        let name: ObjectName = metadata.name.clone()
            .ok_or_else(|| crate::invalid("A compaction input's metadata has no object name"))?
            .try_into()?;
        let digest = metadata.sha256.as_deref().and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| crate::invalid("A compaction input's metadata has no complete digest"))?;
        Ok(ObjectRef { name, digest })
    }

    pub(crate) fn from_descriptor(meta: &FileMeta, descriptor: &publication::File, admitted: Version, cap: Option<ForkCap>) -> Result<Self> {
        let metadata = Self::metadata_edge(descriptor)?;
        let data_digest = descriptor.data.as_ref().and_then(|data| data.sha256.as_deref()).and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| crate::invalid("A compaction input's data object has no complete digest"))?;
        if meta.object.name == metadata.name {
            return Err(crate::invalid("A compaction input shares its data and metadata object"));
        }
        Ok(Self {
            meta: meta.clone(),
            admitted,
            trie: CatalogTrie::published(descriptor)?.with_fork_cap(cap),
            edges: [
                ObjectRef { name: meta.object.name, digest: meta.object.digest },
                metadata,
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
    pub(crate) retry_floor: Option<RetryFloor>,
    /// For a job that takes a file with rows from before the last drop of its table: every row below this version is left
    /// out, because no read at or after the planning horizon shows one (`DbHead::dead_below`).
    pub(crate) dropped_below: Option<DroppedBelow>,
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
        let single_historical = matches!(self.inputs.as_slice(), [input] if input.meta.class == FileClass::Historical);
        job_plan_step::is_horizon_rewrite_rule(
            self.certifies_pruning,
            self.horizon.is_some(),
            self.absorbs_erase.is_some(),
            single_historical,
        )
    }

    /// Whether this job rewrites one file a fork or restore cap still covers, or every file of that file's slot
    /// ([`redate_capped`]), which materializes the capped image.
    pub fn is_cap_rewrite(&self) -> bool {
        let single_capped = self.inputs.first().is_some_and(|input| input.cap().is_some());
        let any_capped = self.inputs.iter().any(|input| input.cap().is_some());
        let all_same_slot = self.inputs.iter().all(|input| same_slot(&input.trie.key, &self.output));
        job_plan_step::is_cap_rewrite_rule(
            self.absorbs_erase.is_some(),
            self.inputs.len(),
            single_capped,
            any_capped,
            all_same_slot,
        )
    }

    /// Whether this job rewrites one quiet `rtdb$receipts` file alone to reclaim expired bounded receipts.
    pub fn is_receipt_reclamation_rewrite(&self) -> bool {
        let [input] = self.inputs.as_slice() else { return false };
        job_plan_step::is_receipt_reclamation_rule(
            is_receipts_table(&self.table),
            self.retry_floor.is_some(),
            self.absorbs_erase.is_some(),
            self.purge.is_some(),
            self.horizon.is_some(),
            self.is_cap_rewrite(),
            input.meta.level >= 1,
        )
    }

    /// Whether this job rewrites one quiet file alone to leave out the rows that a drop of its table hides.
    pub fn is_drop_rewrite(&self) -> bool {
        let [input] = self.inputs.as_slice() else { return false };
        job_plan_step::is_drop_rewrite_rule(
            self.dropped_below.is_some(),
            self.absorbs_erase.is_some(),
            self.purge.is_some(),
            self.horizon.is_some(),
            self.is_cap_rewrite(),
            input.meta.level >= 1,
        )
    }

    /// Whether this job rewrites one aged warm historical (`r<date>`) Arrow IPC file alone
    /// to graduate it into cold Parquet.
    pub fn is_cold_graduation_rewrite(&self) -> bool {
        let [input] = self.inputs.as_slice() else { return false };
        let single_warm_historical = job_plan_step::is_warm_run(
            input.meta.class == FileClass::Historical,
            input.meta.level,
            input.trie.key.recency().is_some(),
            input.trie.run_index.is_some(),
        );
        job_plan_step::is_cold_graduation_rule(
            self.absorbs_erase.is_some(),
            self.purge.is_some(),
            self.horizon.is_some(),
            self.certifies_pruning,
            self.retry_floor.is_some(),
            self.is_cap_rewrite(),
            single_warm_historical,
        )
    }

    /// Where the planner orders this job, `first` saying whether its table is rid of its caps before ordinary compaction.
    pub fn rank(&self, first: bool) -> JobRank {
        if self.absorbs_erase.is_some() || self.purge.is_some() { JobRank::Erasure }
        else {
            job_plan_step::non_erasure_rank(
                self.is_cap_rewrite(),
                first,
                self.is_horizon_rewrite(),
                self.is_receipt_reclamation_rewrite(),
                self.is_drop_rewrite(),
                self.is_cold_graduation_rewrite(),
            )
        }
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
    #[cfg(test)]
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

/// A rewrite of one file a fork ancestor's cap covers, or of every file of its slot ([`redate_capped`]), by whether it goes
/// before ordinary compaction ([`DbHead::uncaps_first`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapRewrite { First, Last }

fn cap_rewrite_outputs_compatible(files: &[&CatalogFile], outputs: &[publication::File]) -> Result<bool> {
    if let [file] = files {
        return Ok(!outputs.first().is_some_and(|output| output.trie_key == file.descriptor.trie_key));
    }
    let mut keys = files.iter().map(|file| &file.descriptor.trie_key).chain(outputs.iter().map(|output| &output.trie_key))
        .map(|key| key.as_deref().ok_or_else(|| crate::invalid("A published file has no trie key"))?.parse::<TrieKey>());
    let Some(first) = keys.next().transpose()? else { return Ok(true) };
    let mut compatible = true;
    for key in keys { compatible &= same_slot(&first, &key?); }
    Ok(compatible)
}

fn can_have_caps(meta: &DbHead) -> bool {
    job_plan_step::head_may_cap(meta.fork_edge().is_some(), !meta.fork_caps().is_empty())
}

/// Return live inputs in catalog order. Repeated names cannot make up for a missing file.
fn live_inputs<'a>(tries: &'a TableTries, inputs: &[ObjectName]) -> Option<Vec<&'a CatalogFile>> {
    if inputs.len() > tries.files().len() { return None; }
    let mut files = Vec::with_capacity(inputs.len());
    if inputs.is_sorted() {
        files.extend(tries.files().iter().filter(|file| inputs.binary_search(&file.meta.object.name).is_ok()));
    } else {
        let mut names: Vec<_> = inputs.iter().collect();
        names.sort_unstable();
        files.extend(tries.files().iter().filter(|file| names.binary_search(&&file.meta.object.name).is_ok()));
    }
    job_plan_step::every_input_live(files.len(), inputs.len()).then_some(files)
}

/// The live files that `inputs` names, if every one is live and a cap covers at least one of them.
fn capped_inputs<'a>(tries: &'a TableTries, meta: &DbHead, inputs: &[ObjectName]) -> Option<Vec<&'a CatalogFile>> {
    if !can_have_caps(meta) { return None; }
    let files = live_inputs(tries, inputs)?;
    let capped = files.iter().any(|file| job_plan_step::file_is_inherited_capped(
        meta.inherited_cap(file.capped_at).is_some(),
        meta.fork_edge().is_some(),
        file.admitted.0,
    ));
    capped.then_some(files)
}

fn cap_rewrite_order(meta: &DbHead, table: &TableRef) -> CapRewrite {
    if meta.uncaps_first(table) { CapRewrite::First } else { CapRewrite::Last }
}

/// For a publication that rewrites one file a fork ancestor's cap covers in `catalog`, under `meta`, or every file of that
/// file's slot, whether it goes before ordinary compaction at the head of `meta`: the publications of the jobs
/// [`CompactionJob::is_cap_rewrite`] names. A re-seal, which copies its file under the same trie key, is not one.
pub async fn cap_rewrite(catalog: &BoundedCatalog, meta: &DbHead, record: &PublishRecord) -> Result<Option<CapRewrite>> {
    let publication = record.publication();
    if !job_plan_step::cap_rewrite_eligible_publication(
        publication.inputs.is_empty(),
        publication.tail.is_some(),
        publication.absorbs_erase.is_some(),
    ) { return Ok(None) }
    let table = catalog.published_table(record).map_err(|refusal|
        Anomaly::from_code(crate::errors::PUBLICATION_TABLE, format!("A rewrite names no registered table: {:?}", refusal.0)))?;
    let tries = catalog.tries(table).await?;
    let Some(files) = capped_inputs(&tries, meta, &publication.inputs) else { return Ok(None) };
    if !cap_rewrite_outputs_compatible(&files, &record.wire().outputs)? { return Ok(None) }
    Ok(Some(cap_rewrite_order(meta, table)))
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
/// other job. With `exclusive`, the database's removal is behind its deadlines and only those jobs are offered. No run
/// graduates to the cold tier.
pub async fn available_jobs_purging(
    catalog: &BoundedCatalog, codec: &dyn rtdb_fold_persisted::HeadExtension,
    mask: Option<Arc<LineageErasures>>, horizon: Option<Timestamp>, hits: &UnitHits, exclusive: bool,
) -> Result<Vec<CompactionJob>> {
    available_jobs_purging_with_cold(catalog, codec, mask, horizon, hits, exclusive, None).await
}

/// [`available_jobs_purging`], with explicit cold-tier graduation policy and optional keeper-witnessed
/// reference time override (`None` reads `DbHead::witnessed_lo()` from the catalog root).
pub async fn available_jobs_purging_with_cold(
    catalog: &BoundedCatalog, codec: &dyn rtdb_fold_persisted::HeadExtension,
    mask: Option<Arc<LineageErasures>>, horizon: Option<Timestamp>, hits: &UnitHits, exclusive: bool,
    cold: Option<(ColdTierPolicy, Option<Timestamp>)>,
) -> Result<Vec<CompactionJob>> {
    plan_catalog_tables(catalog, codec, mask, horizon, hits, exclusive, cold, &HeldFiles::default(), 0, catalog.tables()).await?.whole()
}

/// The jobs of the tables that could be planned, and what is wrong with each other one.
pub(crate) struct Planned {
    pub(crate) jobs: Vec<CompactionJob>,
    pub(crate) unreadable: Vec<(TableRef, Anomaly)>,
}

impl Planned {
    /// The jobs, for a caller that needs every table.
    pub(crate) fn whole(self) -> Result<Vec<CompactionJob>> { unless_failed(self.jobs, self.unreadable) }
}

fn project_lineage_mask(meta: Option<&DbHead>, mask: Option<Arc<LineageErasures>>) -> Option<Arc<LineageErasures>> {
    let mask = mask?;
    let projected = match meta.map(|head| head.source_erasures(&mask)) {
        Some(std::borrow::Cow::Owned(projected)) => Arc::new(projected),
        _ => mask,
    };
    Some(match projected.lasting() {
        std::borrow::Cow::Owned(lasting) => Arc::new(lasting),
        std::borrow::Cow::Borrowed(_) => projected,
    })
}

fn table_erase_witness(
    tries: &TableTries, mask: Option<&Arc<LineageErasures>>, ancestors: &[rtdb_fold_core::ancestry::Ancestor],
) -> Option<Version> {
    let witness = tries.last_erase()?;
    let erased = mask?;
    let tainted = tries.files().iter().any(|file| file.tainted);
    (tainted && erased.hold_erase_at(ancestors, witness.0)).then_some(witness)
}

#[expect(clippy::too_many_arguments, reason = "pure table planning inputs")]
fn plan_base_table_jobs(
    catalog: &BoundedCatalog, table: &TableRef, tries: &TableTries, base: Version, witness: Option<Version>,
    mask: Option<&Arc<LineageErasures>>, pruning: Option<Timestamp>, horizon: Option<Timestamp>,
    meta: Option<&DbHead>, held: &HeldFiles, idle: &BTreeSet<ObjectName>, turn: u64, target: u64,
) -> Result<Vec<CompactionJob>> {
    let pruned_below = job_plan_step::raised_floor_unmet(pruning.map(|floor| floor.0), catalog.pruned_through(table).map(|pruned| pruned.0));
    let any_idle = !idle.is_empty() && tries.files().iter().any(|file| idle.contains(&file.meta.object.name));
    if job_plan_step::table_pruning_eligible(pruning.is_some(), pruned_below, held.apart.contains(table), any_idle)
        && let Some(pruning_horizon) = pruning
        && let Some(job) = plan_pruning_job(tries, base, witness, mask, pruning_horizon, meta)?
    {
        return Ok(vec![job]);
    }
    table_jobs(tries, base, witness, mask, horizon, meta, held, idle, turn, target)
}

/// The earliest time by which a closed unit in an input of `job` is to be removed.
fn earliest_removal(job: &CompactionJob, hits: &UnitHits) -> Option<Timestamp> {
    job.names().filter_map(|name| hits.get(&name)).map(|hit| hit.rewrite_deadline).min()
}

fn attach_purge_deadlines(planned: &mut [CompactionJob], hits: &UnitHits) {
    for job in planned {
        job.purge = job.purge.or_else(|| earliest_removal(job, hits));
    }
}

/// The erase that a job over an input witnesses: only a tainted input needs one.
fn input_witness(tainted: bool, witness: Option<Version>) -> Option<Version> {
    job_plan_step::index_cleanup_witness(tainted, witness.map(|at| at.0)).map(Version)
}

fn highest_epoch<'a>(inputs: impl Iterator<Item = &'a CompactionInput>) -> u64 {
    inputs.map(|input| input.trie.key.epoch()).max().unwrap_or(0)
}

struct TableFollowups;

impl TableFollowups {
    /// Adds the rewrites of the files that hold closed units, and gives each job the removal deadline of its inputs.
    #[expect(clippy::too_many_arguments, reason = "removal planning uses the table plan and its file exclusions")]
    fn with_removals(
        tries: &TableTries, base: Version, witness: Option<Version>, mask: Option<&Arc<LineageErasures>>, hits: &UnitHits,
        meta: Option<&DbHead>, idle: &BTreeSet<ObjectName>, mut planned: Vec<CompactionJob>,
    ) -> Result<Vec<CompactionJob>> {
        if hits.is_empty() { return Ok(planned); }
        let taken = taken(&planned, &idle);
        planned.extend(plan_purge_jobs(tries, base, witness, mask, hits, &taken, meta)?);
        attach_purge_deadlines(&mut planned, hits);
        Ok(planned)
    }

    /// Adds the reclamation of expired receipts, and gives every job of the receipts table the folded retry floor.
    #[expect(clippy::too_many_arguments, reason = "receipt planning uses the table plan and its file exclusions")]
    fn with_receipts(
        table: &TableRef, tries: &TableTries, base: Version, witness: Option<Version>, mask: Option<&Arc<LineageErasures>>,
        meta: &Option<DbHead>, idle: &BTreeSet<ObjectName>, turn: u64, mut planned: Vec<CompactionJob>,
    ) -> Result<Vec<CompactionJob>> {
        if !is_receipts_table(table) { return Ok(planned); }
        let retry_floor = meta.as_ref().and_then(DbHead::witnessed_lo);
        if let Some(floor) = retry_floor {
            let taken = taken(&planned, &idle);
            planned.extend(plan_receipt_reclamation_jobs(tries, base, witness, mask, &taken, meta.as_ref(), floor, turn)?);
        }
        planned.iter_mut().for_each(|job| {
            job.retry_floor = retry_floor.map(RetryFloor);
        });
        Ok(planned)
    }

    #[expect(clippy::too_many_arguments, reason = "pure post-base table planning inputs")]
    fn plan(
        table: &TableRef, tries: &TableTries, base: Version, witness: Option<Version>, mask: Option<&Arc<LineageErasures>>,
        index_clean_through: Option<Version>,
        first_read: Option<Timestamp>, hits: &UnitHits, cold: Option<(ColdTierPolicy, Option<Timestamp>)>,
        meta: &Option<DbHead>, held: &HeldFiles, idle: &BTreeSet<ObjectName>, turn: u64, target: u64,
        planned: Vec<CompactionJob>,
    ) -> Result<Vec<CompactionJob>> {
        let mut planned = Self::with_removals(tries, base, witness, mask, hits, meta.as_ref(), idle, planned)?;
        if let Some(clean_through) = index_clean_through {
            let taken = taken(&planned, &idle);
            planned.extend(plan_index_erasure_cleanup_jobs(tries, base, witness, mask, &taken, meta.as_ref(), clean_through, turn)?);
        }
        let mut planned = Self::with_receipts(table, tries, base, witness, mask, meta, idle, turn, planned)?;
        let dead_below = first_read.and_then(|first| meta.as_ref()?.dead_below(table, first))
            .map(|below| below.min(base.next_or_last()));
        if let Some(below) = dead_below {
            let taken = taken(&planned, &idle);
            planned.extend(plan_dropped_table_jobs(tries, base, witness, mask, &taken, meta.as_ref(), below, turn)?);
        }
        Self::extend_cold(&mut planned, tries, base, witness, mask, cold, meta.as_ref(), held, idle, turn)?;
        plan_table_full_and_redate(tries, base, witness, mask, dead_below, hits, cold.is_some(), meta.as_ref(), held, idle, turn, target, planned)
    }

    #[expect(clippy::too_many_arguments, reason = "cold graduation uses the table plan and its file exclusions")]
    fn extend_cold(
        planned: &mut Vec<CompactionJob>, tries: &TableTries, base: Version, witness: Option<Version>,
        mask: Option<&Arc<LineageErasures>>, cold: Option<(ColdTierPolicy, Option<Timestamp>)>,
        meta: Option<&DbHead>, held: &HeldFiles, idle: &BTreeSet<ObjectName>, turn: u64,
    ) -> Result<()> {
        if let Some((policy, explicit_now)) = cold
            && let Some(now) = explicit_now.or_else(|| meta.and_then(DbHead::witnessed_lo))
        {
            let idle: BTreeSet<ObjectName> = idle.union(&held.warm).copied().collect();
            let taken = taken(planned, &idle);
            planned.extend(plan_cold_graduation_jobs(tries, base, witness, mask, &taken, meta, policy, now, turn)?);
        }
        Ok(())
    }
}

#[expect(clippy::too_many_arguments, reason = "pure full-file and redate planning inputs")]
fn plan_table_full_and_redate(
    tries: &TableTries, base: Version, witness: Option<Version>, mask: Option<&Arc<LineageErasures>>,
    dead_below: Option<Version>, hits: &UnitHits, has_cold: bool,
    meta: Option<&DbHead>, held: &HeldFiles, idle: &BTreeSet<ObjectName>, turn: u64, target: u64,
    mut planned: Vec<CompactionJob>,
) -> Result<Vec<CompactionJob>> {
    if has_cold && let Some(witness) = witness {
        let taken = taken(&planned, idle);
        planned.extend(plan_full_file_jobs(tries, base, witness, mask, &taken, meta, target, turn)?);
    }
    let mut planned = redate_capped(planned, tries, witness, hits, meta, &held.withheld)?;
    if let Some(below) = dead_below {
        tag_dropped_below(&mut planned, tries, below);
    }
    Ok(planned)
}

fn tag_dropped_below(planned: &mut [CompactionJob], tries: &TableTries, below: Version) {
    let older = before_drop(tries, below);
    for job in planned {
        let has_older = job.names().any(|name| older.contains(&name));
        job.dropped_below = has_older.then_some(DroppedBelow(below));
    }
}

fn collect_uncaps_first(tables: &[&TableRef], meta: Option<&DbHead>) -> BTreeSet<TableRef> {
    let mut first = BTreeSet::new();
    for table in tables.iter().copied() {
        if meta.is_some_and(|meta| meta.uncaps_first(table)) { first.insert(table.clone()); }
    }
    first
}

/// The raised floor of the head that reads at `horizon` already left behind.
fn pruning_floor(meta: Option<&DbHead>, horizon: Option<Timestamp>) -> Option<Timestamp> {
    meta.and_then(DbHead::raised_floor)
        .filter(|floor| horizon.is_some_and(|horizon| floor.time <= horizon)).map(|floor| floor.time)
}

/// Plans each of `tables` by itself: one that cannot be read or planned leaves the jobs of the others as they are.
#[expect(clippy::too_many_arguments, reason = "pure planning inputs from the caller and head image")]
pub(crate) async fn plan_catalog_tables<'a>(
    catalog: &BoundedCatalog, codec: &dyn rtdb_fold_persisted::HeadExtension,
    mask: Option<Arc<LineageErasures>>, horizon: Option<Timestamp>, hits: &UnitHits, exclusive: bool,
    cold: Option<(ColdTierPolicy, Option<Timestamp>)>, held: &HeldFiles,
    turn: u64, tables: impl Iterator<Item = &'a TableRef>,
) -> Result<Planned> {
    let (base, idle, first_read) = (catalog.at(), held.idle(), horizon);
    // Completeness compares versions: the image's frontier, never the catalog position a job is planned at.
    let horizon = horizon.filter(|_| catalog.image_complete(catalog.frontier()));
    let meta = catalog.head_image_with(codec, &codec.inventory()?)?;
    let mask = project_lineage_mask(meta.as_ref(), mask);
    let ancestors = meta.as_ref().map_or(&[][..], DbHead::ancestors);
    let pruning = pruning_floor(meta.as_ref(), horizon);
    let target = target_bytes(cold.map(|(policy, _)| policy.target_cold_file_bytes), DEFAULT_TARGET_COLD_FILE_BYTES);
    let tables: Vec<&TableRef> = tables.collect();
    let first = collect_uncaps_first(&tables, meta.as_ref());
    let (meta, mask, idle) = (&meta, &mask, &idle);
    let walk = each(tables, move |table| async move {
        let tries = catalog.tries(table).await?;
        let witness = table_erase_witness(&tries, mask.as_ref(), ancestors);
        let index_clean_through = index_erasure_clean_through(catalog, table, mask.as_ref(), meta.as_ref()).await?;
        let planned = plan_base_table_jobs(catalog, table, &tries, base, witness, mask.as_ref(), pruning, horizon, meta.as_ref(), held, idle, turn, target)?;
        TableFollowups::plan(table, &tries, base, witness, mask.as_ref(), index_clean_through, first_read, hits, cold, meta, held, idle, turn, target, planned)
    }).await;
    Ok(Planned {
        jobs: offer(walk.done.into_iter().flat_map(|(_, planned)| planned).collect(), &first, exclusive),
        unreadable: walk.failed.into_iter().map(|(table, error)| (table.clone(), error)).collect(),
    })
}

/// The files a further job may not take: those `jobs` take, and those withheld.
fn taken(jobs: &[CompactionJob], withheld: &BTreeSet<ObjectName>) -> BTreeSet<ObjectName> {
    jobs.iter().flat_map(CompactionJob::names).chain(withheld.iter().copied()).collect()
}

/// Whether two files came from one merge, or from rewrites in place of its outputs: they differ in date, ordinal and epoch alone.
fn same_slot(left: &TrieKey, right: &TrieKey) -> bool {
    (left.level(), left.part(), left.through()) == (right.level(), right.part(), right.through())
}

/// A pass considers a whole slot once, even if a withheld member prevents its rewrite.
enum RewriteSlot<'a> {
    Single,
    Whole(Vec<&'a CatalogFile>),
    Considered,
}

type RequestedSlots<'a> = BTreeMap<i64, BTreeMap<&'a [u8], BTreeSet<Version>>>;

#[derive(Default)]
struct RewritePart<'a> {
    unread: Vec<&'a CatalogFile>,
    requested: Option<BTreeSet<Version>>,
    whole: BTreeMap<Version, RewriteSlot<'a>>,
}

/// One pass over candidates with the same exclusions.
/// Opening a partition on first demand preserves both the order of refusals and catalog order within a slot.
struct RewriteSlots<'a> {
    table: &'a TableRef,
    fold: Option<&'a DbHead>,
    levels: BTreeMap<i64, BTreeMap<&'a [u8], RewritePart<'a>>>,
}

impl<'a> RewriteSlots<'a> {
    fn new(tries: &'a TableTries, fold: Option<&'a DbHead>, mut wanted: Option<RequestedSlots<'_>>) -> Self {
        let mut slots = Self { table: tries.table(), fold, levels: BTreeMap::new() };
        for file in tries.files() {
            let (level, part) = (i64::from(file.meta.level), file.meta.part.as_slice());
            let request = match &mut wanted {
                Some(levels) => {
                    let Some(versions) = levels.get_mut(&level).and_then(|parts| parts.get_mut(part)) else { continue };
                    Some(versions)
                }
                None => None,
            };
            let group = slots.levels.entry(level).or_default().entry(part).or_insert_with(|| RewritePart {
                requested: request.map(std::mem::take), ..Default::default()
            });
            group.unread.push(file);
        }
        slots
    }

    fn slot_of(&mut self, key: &TrieKey) -> Result<RewriteSlot<'a>> {
        let Some(part) = self.levels.get_mut(&key.level()).and_then(|parts| parts.get_mut(key.part())) else {
            return Ok(RewriteSlot::Single);
        };
        if !part.unread.is_empty() { part.open(self.table, self.fold)?; }
        Ok(match part.whole.get_mut(&key.through()) {
            Some(slot) => std::mem::replace(slot, RewriteSlot::Considered),
            None => RewriteSlot::Single,
        })
    }
}

impl<'a> RewritePart<'a> {
    fn includes(&self, key: &TrieKey, file: &CatalogFile) -> bool {
        let requested = self.requested.as_ref().is_none_or(|versions| versions.contains(&key.through()));
        job_plan_step::in_requested_slot(key.level(), file.meta.level, key.part() == file.meta.part.as_slice(), requested)
    }

    /// Validate every descriptor in this partition, even a sibling of an unrelated through version.
    /// Keep only references to the members of slots with a capped date, including their undated members.
    fn open(&mut self, table: &TableRef, fold: Option<&DbHead>) -> Result<()> {
        let mut members = Vec::new();
        for file in std::mem::take(&mut self.unread) {
            let input = CompactionInput::from_file(file, table, fold)?;
            let key = &input.trie.key;
            if !self.includes(key, file) { continue; }
            members.push((key.through(), file));
            if needs_new_dates(&input) {
                self.whole.entry(key.through()).or_insert_with(|| RewriteSlot::Whole(Vec::new()));
            }
        }
        self.requested = None;
        for (through, file) in members {
            if let Some(RewriteSlot::Whole(slot)) = self.whole.get_mut(&through) { slot.push(file); }
        }
        Ok(())
    }
}

fn needs_new_dates(input: &CompactionInput) -> bool {
    input.cap().is_some() && input.trie.key.recency().is_some()
}

/// The slot to inspect for a date a cap made wrong ([`redate_capped`]).
fn slot_to_redate(job: &CompactionJob) -> Option<&TrieKey> {
    let input = job.inputs.first()?;
    let preserves = job.recency_mode == RecencyMode::Preserve;
    job_plan_step::redate_slot_needed(job.inputs.len() == 1, input.cap().is_some(), preserves).then_some(&input.trie.key)
}

/// The jobs that stay as planned, and those that wait for the files of their slot.
fn split_redate_candidates<'a>(
    planned: Vec<CompactionJob>, tries: &'a TableTries, fold: Option<&'a DbHead>,
) -> Result<(Vec<CompactionJob>, Vec<(CompactionJob, Vec<&'a CatalogFile>)>)> {
    let mut wanted = RequestedSlots::new();
    for key in planned.iter().filter_map(slot_to_redate) {
        wanted.entry(key.level()).or_default().entry(key.part()).or_default().insert(key.through());
    }
    if wanted.is_empty() { return Ok((planned, Vec::new())); }
    let mut slots = RewriteSlots::new(tries, fold, Some(wanted));
    let mut jobs = Vec::with_capacity(planned.len());
    let mut waiting = Vec::new();
    for job in planned {
        match slot_to_redate(&job).map(|key| slots.slot_of(key)).transpose()? {
            Some(RewriteSlot::Whole(slot)) => waiting.push((job, slot)),
            Some(RewriteSlot::Considered) => {}
            Some(RewriteSlot::Single) | None => jobs.push(job),
        }
    }
    Ok((jobs, waiting))
}

/// Whether a job may take every file of `slot`.
fn slot_is_free(slot: &[&CatalogFile], taken: &BTreeSet<ObjectName>, witnessed: bool) -> bool {
    slot.iter().all(|file| may_be_rewritten(file.meta.level, taken.contains(&file.meta.object.name), file.tainted, witnessed))
}

fn redate_one_slot(
    mut job: CompactionJob, slot: Vec<&CatalogFile>, witness: Option<Version>,
    hits: &UnitHits, taken: &BTreeSet<ObjectName>, fold: Option<&DbHead>,
) -> Result<Option<CompactionJob>> {
    if !slot_is_free(&slot, taken, witness.is_some()) { return Ok(None); }
    let tainted = slot.iter().any(|file| file.tainted);
    job.inputs.clear();
    job.inputs.reserve_exact(slot.len());
    for file in slot { job.inputs.push(CompactionInput::from_file(file, &job.table, fold)?); }
    let epoch = job_plan_step::redate_output_epoch(highest_epoch(job.inputs.iter()), job.base.0);
    job.output = TrieKey::new(job.output.level(), None, job.output.part().to_vec(), job.output.through())?.after_epoch(epoch)?;
    job.recency_mode = RecencyMode::Partition;
    job.absorbs_erase = input_witness(tainted, witness);
    job.purge = earliest_removal(&job, hits);
    Ok(Some(job))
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
    let (mut jobs, waiting) = split_redate_candidates(planned, tries, fold)?;
    if waiting.is_empty() { return Ok(jobs); }
    let taken = taken(&jobs, withheld);
    for (job, slot) in waiting {
        jobs.extend(redate_one_slot(job, slot, witness, hits, &taken, fold)?);
    }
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
        .filter(|file| may_be_rewritten(file.meta.level, taken.contains(&file.meta.object.name), file.tainted, witness.is_some()))
        .filter_map(|file| hits.get(&file.meta.object.name).map(|hit| (file, hit)))
        .map(|(file, hit)| {
            let meta = &file.meta;
            let input = CompactionInput::from_file(file, tries.table(), fold)?;
            let output = input.trie.key.renewed()?;
            Ok(CompactionJob {
                table: tries.table().clone(), base, part: meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
                inputs: vec![input], absorbs_erase: input_witness(file.tainted, witness), horizon: None, certifies_pruning: false, retry_floor: None,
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
    if !job_plan_step::pruning_inputs_eligible(tries.files().is_empty(), tainted, witness.is_some()) {
        return Ok(None);
    }
    let mut inputs = tries.files().iter().map(|file| CompactionInput::from_file(file, tries.table(), fold))
        .collect::<Result<Vec<_>>>()?;
    inputs.sort_by_key(|file| file.meta.object.name);
    let epoch = highest_epoch(inputs.iter());
    let output = TrieKey::compacted(1, None, Vec::new(), inputs.iter().map(|input| &input.trie.key))?.after_epoch(epoch)?;
    Ok(Some(CompactionJob {
        table: tries.table().clone(), base, inputs, part: Vec::new(), output, recency_mode: RecencyMode::Partition,
        absorbs_erase: witness, horizon: Some(horizon), certifies_pruning: true, retry_floor: None, dropped_below: None, mask: mask.cloned(), purge: None,
    }))
}

/// One complete traversal from a raw catalog ordinal, before eligibility filters.
/// No copied inventory and no dependency on the previous turn succeeding.
pub(crate) fn planning_order<T>(items: &[T], turn: u64) -> impl Iterator<Item = &T> {
    let (prefix, suffix) = items.split_at(first_of(items.len(), turn));
    suffix.iter().chain(prefix)
}

/// The files of `tries` that a plan rewrites alone on this `turn`: at most `most` of those that are `due` and that no job in
/// `taken` takes. A tainted file is among them only if the jobs witness the erase.
fn files_in_turn<'a>(
    tries: &'a TableTries, turn: u64, most: usize, taken: &BTreeSet<ObjectName>, witnessed: bool, due: impl Fn(&CatalogFile) -> bool,
) -> impl Iterator<Item = &'a CatalogFile> {
    let files = tries.files();
    in_turn(files, turn, most, |file: &CatalogFile| {
        may_be_rewritten(file.meta.level, taken.contains(&file.meta.object.name), file.tainted, witnessed) && due(file)
    }).into_iter().filter_map(move |at| files.get(at))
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
fn attach_table_job_context(
    jobs: &mut [CompactionJob], tries: &TableTries, witness: Option<Version>, mask: Option<&Arc<LineageErasures>>,
    horizon: Option<Timestamp>,
) {
    // TableTries derives taint from this same admission and last erase, including for inherited files.
    let last_erase = witness.and(tries.last_erase());
    for job in jobs {
        let absorbs = last_erase.is_some_and(|erase| job.inputs.iter().any(|input| input.admitted() < erase));
        job.absorbs_erase = input_witness(absorbs, witness);
        job.mask = mask.cloned();
        job.horizon = crate::compact::horizon_step::horizon_of_whole(horizon, job.inputs.len(), tries.files().len());
    }
}

#[expect(clippy::too_many_arguments, reason = "pure planning inputs from the caller and head image")]
fn table_jobs(
    tries: &TableTries, base: Version, witness: Option<Version>, mask: Option<&Arc<LineageErasures>>,
    horizon: Option<Timestamp>, fold: Option<&DbHead>, held: &HeldFiles, idle: &BTreeSet<ObjectName>, turn: u64, target: u64,
) -> Result<Vec<CompactionJob>> {
    let mut rolls = SingleRollUps::new(tries, base, fold);
    let mut jobs = if held.apart.contains(tries.table()) {
        plan_apart_jobs(&mut rolls, idle, witness.is_some())?
    } else {
        plan_compaction_jobs(tries, base, witness.is_some(), fold, idle, turn, target)?
    };
    jobs.extend(plan_trial_jobs(&mut rolls, held, &jobs, witness.is_some(), turn)?);
    drop(rolls);
    if fold.is_some_and(can_have_caps) {
        let taken = taken(&jobs, idle);
        jobs.extend(plan_fork_cap_jobs(tries, base, &taken, witness.is_some(), fold, turn)?);
    }
    attach_table_job_context(&mut jobs, tries, witness, mask, horizon);
    Ok(jobs)
}

/// The most trials of one table in a plan.
pub(crate) const TRIALS_PER_PLAN: usize = 4;

/// Pure planner for the trials of `held.due`, at most [`TRIALS_PER_PLAN`] and in turn. Each takes one file alone, so that a
/// refusal is of that file and holds no other: a level-0 file in a roll-up of its own, and a file above level 0 at its
/// own level and partition under the next epoch of its trie key. A file that [`redate_capped`] rewrites with its slot is
/// one trial with the slot, however many files that has. A file that no job can take now uses up no trial.
fn trial_slot_free<'a>(
    rolls: &SingleRollUps<'a>, slots: &mut Option<RewriteSlots<'a>>, input: &CompactionInput,
    jobs: &[CompactionJob], blocked: &BTreeSet<ObjectName>, masked: bool,
) -> Result<bool> {
    if input.cap().is_none() { return Ok(true); }
    let slots = slots.get_or_insert_with(|| RewriteSlots::new(rolls.tries, rolls.fold, None));
    Ok(match slots.slot_of(&input.trie.key)? {
        RewriteSlot::Single => true,
        RewriteSlot::Considered => false,
        RewriteSlot::Whole(slot) => !jobs.iter().any(|job| same_slot(&job.output, &input.trie.key)) && slot_is_free(&slot, blocked, masked),
    })
}

/// A roll-up of one level-0 file leaves every level-1 file live.
/// For a fixed table and base its output therefore depends only on the input's through version.
struct SingleRollUps<'a> {
    tries: &'a TableTries,
    base: Version,
    fold: Option<&'a DbHead>,
    attempted: BTreeSet<Version>,
    slots: Vec<(Version, Met)>,
    met: Vec<Met>,
}

impl<'a> SingleRollUps<'a> {
    fn new(tries: &'a TableTries, base: Version, fold: Option<&'a DbHead>) -> Self {
        Self { tries, base, fold, attempted: BTreeSet::new(), slots: Vec::new(), met: Vec::new() }
    }

    fn alone(&mut self, input: CompactionInput) -> Result<Option<CompactionJob>> {
        let output = TrieKey::compacted(1, None, Vec::new(), [&input.trie.key])?;
        if self.attempted.is_empty() {
            for root in root_files(self.tries, self.fold, |_| true) {
                self.slots.push(root?);
            }
            self.slots.sort_unstable_by_key(|(through, _)| *through);
        }
        if !self.attempted.insert(output.through()) { return Ok(None); }
        let start = self.slots.partition_point(|(through, _)| *through < output.through());
        self.met.clear();
        self.met.extend(self.slots.iter().skip(start).take_while(|(through, _)| *through == output.through()).map(|(_, met)| *met));
        roll_up(self.tries, self.base, vec![input], output, &self.met).map(Some)
    }
}

/// The roll-up of one level-0 file alone, unless another job already writes its output.
fn trial_roll_up(
    rolls: &mut SingleRollUps<'_>, input: CompactionInput, planned: &BTreeSet<&TrieKey>, jobs: &[CompactionJob],
) -> Result<Option<CompactionJob>> {
    let Some(job) = rolls.alone(input)? else { return Ok(None) };
    Ok((!planned.contains(&job.output) && jobs.iter().all(|other| other.output != job.output)).then_some(job))
}

fn plan_one_trial<'a>(
    rolls: &mut SingleRollUps<'a>, slots: &mut Option<RewriteSlots<'a>>, file: &CatalogFile, planned: &BTreeSet<&TrieKey>, jobs: &[CompactionJob],
    blocked: &BTreeSet<ObjectName>, masked: bool,
) -> Result<Option<CompactionJob>> {
    let (tries, base, fold) = (rolls.tries, rolls.base, rolls.fold);
    let input = CompactionInput::from_file(file, tries.table(), fold)?;
    if file.meta.class == FileClass::L0 { return trial_roll_up(rolls, input, planned, jobs); }
    if !trial_slot_free(rolls, slots, &input, jobs, blocked, masked)? { return Ok(None); }
    let output = input.trie.key.renewed()?;
    Ok(Some(CompactionJob {
        table: tries.table().clone(), base, part: file.meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
        inputs: vec![input], absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
    }))
}

fn plan_trial_jobs(
    rolls: &mut SingleRollUps<'_>, held: &HeldFiles, planned: &[CompactionJob], masked: bool, turn: u64,
) -> Result<Vec<CompactionJob>> {
    if held.due.is_empty() { return Ok(Vec::new()); }
    let due = |file: &&CatalogFile| job_plan_step::trial_due(held.due.contains(&file.meta.object.name), file.tainted, masked);
    let tries = rolls.tries;
    let mut files = planning_order(tries.files(), turn).filter(due).peekable();
    if files.peek().is_none() { return Ok(Vec::new()); }
    let blocked = taken(planned, &held.withheld);
    let outputs = planned.iter().map(CompactionJob::output).filter(|key| key.level() == 1).collect();
    let mut slots = None;
    let mut jobs: Vec<CompactionJob> = Vec::new();
    for file in files {
        if jobs.len() == TRIALS_PER_PLAN { break; }
        let trial = plan_one_trial(rolls, &mut slots, file, &outputs, &jobs, &blocked, masked)?;
        jobs.extend(trial);
    }
    Ok(jobs)
}

/// The compaction of a table whose files are refused together: each level-0 file outside `idle` rolls up alone, which frees
/// its level-0 place, and nothing splits or consolidates.
fn plan_apart_jobs(
    rolls: &mut SingleRollUps<'_>, idle: &BTreeSet<ObjectName>, masked: bool,
) -> Result<Vec<CompactionJob>> {
    let mut jobs: Vec<CompactionJob> = Vec::new();
    let alone = |file: &&CatalogFile| job_plan_step::rolls_up_alone(
        file.meta.class == FileClass::L0, idle.contains(&file.meta.object.name), file.tainted, masked,
    );
    let (tries, fold) = (rolls.tries, rolls.fold);
    for file in tries.files().iter().filter(alone) {
        let input = CompactionInput::from_file(file, tries.table(), fold)?;
        jobs.extend(rolls.alone(input)?);
    }
    Ok(jobs)
}

fn root_placement(key: &TrieKey, stays: bool) -> Option<(Version, Met)> {
    let met = Met { epoch: key.epoch(), ordinal: key.ordinal(), stays };
    let at_root = u32::try_from(key.level()).is_ok_and(|level| job_plan_step::at_roll_up_root(level, key.part().is_empty()));
    at_root.then_some((key.through(), met))
}

/// Validate the remaining root descriptors in catalog order, even those left out of the roll-up.
fn root_files<'a>(
    tries: &'a TableTries, fold: Option<&'a DbHead>, remaining: impl Fn(&CatalogFile) -> bool + 'a,
) -> impl Iterator<Item = Result<(Version, Met)>> + 'a {
    tries.files().iter().filter(move |file| remaining(file) && job_plan_step::at_roll_up_root(file.meta.level, file.meta.part.is_empty()))
        .filter_map(move |file| CompactionInput::from_file(file, tries.table(), fold).map(|input| root_placement(&input.trie.key, true)).transpose())
}

/// Every live file in the output slot, including any tainted roots that the readable pass had to skip.
fn met_files(
    tries: &TableTries, fold: Option<&DbHead>, masked: bool, roots: Vec<(Version, Met)>, output: &TrieKey,
) -> Result<Vec<Met>> {
    let mut met: Vec<_> = roots.into_iter().filter_map(|(through, file)| (through == output.through()).then_some(file)).collect();
    if !masked {
        for root in root_files(tries, fold, |file| file.tainted) {
            let (through, file) = root?;
            if through == output.through() { met.push(file); }
        }
    }
    Ok(met)
}

/// The rewrite of `inputs` into one file at the root of level 1.
///
/// A roll-up that takes a file an earlier one went past ends where that one ended. Its outputs would have the keys of the
/// earlier outputs. Some are archived, so it takes an epoch above them all, as a slot rewrite does ([`redate_capped`]). Some
/// stay live, and a table's view holds one file at a position whatever its epoch, so it counts on from their ordinals.
fn roll_up(tries: &TableTries, base: Version, inputs: Vec<CompactionInput>, mut output: TrieKey, met: &[Met]) -> Result<CompactionJob> {
    let place = place_beside(met, base.0).ok_or_else(|| crate::invalid("The ordinals of a slot are at their limit"))?;
    if let Some(epoch) = place.after { output = output.after_epoch(epoch)?; }
    let output = output.at_ordinal(place.ordinal);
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
    let Some(fold) = fold.filter(|fold| can_have_caps(fold)) else { return Ok(Vec::new()) };
    let capped = |file: &CatalogFile| job_plan_step::file_is_inherited_capped(
        fold.inherited_cap(file.capped_at).is_some(),
        fold.fork_edge().is_some(),
        file.admitted.0,
    );
    files_in_turn(tries, turn, FORK_CAP_REWRITES_PER_PLAN, taken, masked, capped)
        .map(|file| {
            let meta = &file.meta;
            let input = CompactionInput::from_file(file, tries.table(), Some(fold))?;
            let output = input.trie.key.renewed()?;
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
    if !is_receipts_table(tries.table()) {
        return Ok(Vec::new());
    }
    let expired = |file: &CatalogFile| rtdb_domain::retry_identity::expired(file_horizon(file), Some(retry_floor));
    files_in_turn(tries, turn, RECEIPT_RECLAMATION_REWRITES_PER_PLAN, taken, witness.is_some(), expired)
        .map(|file| {
            let meta = &file.meta;
            let input = CompactionInput::from_file(file, tries.table(), fold)?;
            let output = input.trie.key.renewed()?;
            Ok(CompactionJob {
                table: tries.table().clone(),
                base,
                part: meta.part.clone(),
                output,
                recency_mode: RecencyMode::Preserve,
                inputs: vec![input],
                absorbs_erase: input_witness(file.tainted, witness),
                horizon: None,
                certifies_pruning: false,
                retry_floor: Some(RetryFloor(retry_floor)),
                dropped_below: None,
                mask: mask.cloned(),
                purge: None,
            })
        })
        .collect()
}

/// Whether `mask` can hide a row of the table that an index names.
fn mask_reaches(mask: &LineageErasures, indexed: &TableRef) -> bool {
    !mask.is_empty() && job_plan_step::index_mask_applies(mask.names_rows_of(indexed), mask.inherits_erase_of(indexed), mask.has_closed_units())
}

/// The newest erase of the head's own ledger that `mask` applies.
fn newest_applied(mask: &LineageErasures, head: &DbHead) -> Option<u64> {
    let database = head.head().basis.database.0;
    mask.applied_ledger_mark(database).newest(database)
}

/// The version through which an erase reached the typed table indexed by `table` (`$changes` or `$places`), when
/// `mask` covers an erase on that table. Files of `table` admitted before that version are rewritten once to drop entries
/// naming erased rows or emptied places.
async fn index_erasure_clean_through(
    catalog: &BoundedCatalog, table: &TableRef, mask: Option<&Arc<LineageErasures>>, meta: Option<&DbHead>,
) -> Result<Option<Version>> {
    use rtdb_typed_index::seek::Index;

    let Some((_, indexed)) = Index::named(table) else { return Ok(None) };
    let indexed_ref = indexed.table_ref();
    let Some(mask) = mask.filter(|mask| mask_reaches(mask, &indexed_ref)) else { return Ok(None) };
    if catalog.table_catalog().entry(&indexed_ref).is_none() { return Ok(None); }
    let indexed_erase = catalog.tries(&indexed_ref).await?.last_erase();
    let own_erase = meta.and_then(|head| newest_applied(mask, head));
    let through = job_plan_step::index_cleanup_version(indexed_erase.map(|v| v.0), own_erase);
    Ok(Some(Version(through)))
}

/// Rewrites quiet `$changes` / `$places` files admitted before `clean_through` alone under `mask`, dropping entries
/// whose row or place has no surviving unmasked version in the indexed table.
#[expect(clippy::too_many_arguments, reason = "pure planner inputs mirror plan_dropped_table_jobs")]
fn plan_index_erasure_cleanup_jobs(
    tries: &TableTries, base: Version, witness: Option<Version>, mask: Option<&Arc<LineageErasures>>,
    taken: &BTreeSet<ObjectName>, fold: Option<&DbHead>, clean_through: Version, turn: u64,
) -> Result<Vec<CompactionJob>> {
    files_in_turn(tries, turn, DROPPED_TABLE_REWRITES_PER_PLAN, taken, witness.is_some(), |file| {
        job_plan_step::index_cleanup_due(file.admitted.0, clean_through.0)
    })
        .map(|file| {
            let input = CompactionInput::from_file(file, tries.table(), fold)?;
            let output = input.trie.key.renewed()?;
            Ok(CompactionJob {
                table: tries.table().clone(), base, part: file.meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
                inputs: vec![input], absorbs_erase: input_witness(file.tainted, witness),
                horizon: None,
                certifies_pruning: false, retry_floor: None, dropped_below: None, mask: mask.cloned(), purge: None,
            })
        })
        .collect()
}

/// The most quiet files of one table rewritten alone per plan to leave out what a drop of the table hides.
const DROPPED_TABLE_REWRITES_PER_PLAN: usize = 4;

/// The files of `tries` that can hold a row below `below`.
fn before_drop(tries: &TableTries, below: Version) -> BTreeSet<ObjectName> {
    tries.files().iter().filter(|file| job_plan_step::before_drop_file(file.first.0, below.0)).map(|file| file.meta.object.name).collect()
}

/// Pure planner for the files above level 0 that can hold a row below `below`, hidden by a drop of the table, and that no
/// job in `taken` takes: each alone under the next epoch of its trie key, at most [`DROPPED_TABLE_REWRITES_PER_PLAN`]. A file
/// that keeps nothing is not written again, and one that keeps later rows says so, so none is offered twice.
#[expect(clippy::too_many_arguments, reason = "pure planner inputs mirror plan_receipt_reclamation_jobs")]
fn plan_dropped_table_jobs(
    tries: &TableTries, base: Version, witness: Option<Version>, mask: Option<&Arc<LineageErasures>>,
    taken: &BTreeSet<ObjectName>, fold: Option<&DbHead>, below: Version, turn: u64,
) -> Result<Vec<CompactionJob>> {
    files_in_turn(tries, turn, DROPPED_TABLE_REWRITES_PER_PLAN, taken, witness.is_some(), |file| file.first < below)
        .map(|file| {
            let input = CompactionInput::from_file(file, tries.table(), fold)?;
            let output = input.trie.key.renewed()?;
            Ok(CompactionJob {
                table: tries.table().clone(), base, part: file.meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
                inputs: vec![input], absorbs_erase: input_witness(file.tainted, witness), horizon: None,
                certifies_pruning: false, retry_floor: None, dropped_below: Some(DroppedBelow(below)), mask: mask.cloned(), purge: None,
            })
        })
        .collect()
}

/// The most aged warm historical (`r<date>`) Arrow IPC files graduated to cold Parquet per plan.
pub const COLD_GRADUATION_REWRITES_PER_PLAN: usize = 4;

/// Whether a warm file's rows are all older than the warm window at `now`.
fn aged_for_cold(tries: &TableTries, file: &CatalogFile, fold: Option<&DbHead>, warm_micros: i64, now: Timestamp) -> bool {
    if !job_plan_step::cold_graduation_candidate(file.meta.class == FileClass::Historical, file.descriptor.run_index.is_some()) {
        return false;
    }
    // A file that cannot be read is taken, and then the plan of its table says what is wrong with it.
    let Ok(input) = CompactionInput::from_file(file, tries.table(), fold) else { return true };
    input.trie.key.recency().and_then(partition_ceiling)
        .is_some_and(|ceiling| cold_eligible(ceiling.0, now.0, warm_micros))
}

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
    let aged = |file: &CatalogFile| aged_for_cold(tries, file, fold, warm_micros, now);
    files_in_turn(tries, turn, COLD_GRADUATION_REWRITES_PER_PLAN, taken, witness.is_some(), aged)
        .map(|file| {
            let input = CompactionInput::from_file(file, tries.table(), fold)?;
            let meta = &file.meta;
            let output = input.trie.key.renewed()?;
            Ok(CompactionJob {
                table: tries.table().clone(),
                base,
                part: meta.part.clone(),
                output,
                recency_mode: RecencyMode::Preserve,
                inputs: vec![input],
                absorbs_erase: input_witness(file.tainted, witness),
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

/// The most full cold files of one table rewritten alone per plan to leave out what an erase named.
const FULL_FILE_REWRITES_PER_PLAN: usize = 4;

/// Pure planner for the cold files that no merge takes any more because they are full, and that an erase patched
/// ([`rewritten_alone`]). Each is rewritten alone under the next epoch of its trie key and witnesses the erase. The new file has
/// no patch, so a later erase makes it due only if it has rows there. Without this a patched full file would keep its taint, and
/// a patched file never leaves the hot catalog. A full file that no erase patched keeps its taint, and leaves once every erase
/// since its admission answered that it holds none of its rows.
#[expect(clippy::too_many_arguments, reason = "pure planner inputs mirror plan_receipt_reclamation_jobs")]
pub(crate) fn plan_full_file_jobs(
    tries: &TableTries, base: Version, witness: Version, mask: Option<&Arc<LineageErasures>>,
    taken: &BTreeSet<ObjectName>, fold: Option<&DbHead>, target: u64, turn: u64,
) -> Result<Vec<CompactionJob>> {
    let full = |file: &CatalogFile| {
        // A file that cannot be read is taken, and then the plan of its table says what is wrong with it.
        let Ok(input) = CompactionInput::from_file(file, tries.table(), fold) else { return true };
        let Ok(size) = u64::try_from(input.trie.data_file_size) else { return true };
        let cold = file.meta.class == FileClass::Historical && file.descriptor.run_index.is_none();
        rewritten_alone(file.tainted, file.is_patched(), cold, size, target)
    };
    files_in_turn(tries, turn, FULL_FILE_REWRITES_PER_PLAN, taken, true, full)
        .map(|file| {
            let input = CompactionInput::from_file(file, tries.table(), fold)?;
            u64::try_from(input.trie.data_file_size).map_err(crate::invalid)?;
            let output = input.trie.key.renewed()?;
            Ok(CompactionJob {
                table: tries.table().clone(), base, part: file.meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
                inputs: vec![input], absorbs_erase: Some(witness), horizon: None, certifies_pruning: false, retry_floor: None,
                dropped_below: None, mask: mask.cloned(), purge: None,
            })
        })
        .collect()
}

struct SplitFile<'a> {
    source: &'a CatalogFile,
    checked: &'a mut bool,
}

impl SplitFile<'_> {
    fn open(&mut self, table: &TableRef, fold: Option<&DbHead>) -> Result<CompactionInput> {
        let input = CompactionInput::from_file(self.source, table, fold)?;
        *self.checked = true;
        Ok(input)
    }

    fn name(&self) -> ObjectName { self.source.meta.object.name }
}

type CurrentGroups<'a> = BTreeMap<(u32, &'a [u8]), Vec<SplitFile<'a>>>;

/// Keep catalog order until a group has served as the target of the level below.
fn group_current_files<'a>(tries: &'a TableTries, checked: &'a mut [bool]) -> CurrentGroups<'a> {
    let mut groups = CurrentGroups::new();
    for (file, checked) in tries.files().iter().zip(checked) {
        if file.meta.class == FileClass::Current && file.meta.level >= 1 {
            groups.entry((file.meta.level, file.meta.part.as_slice())).or_default().push(SplitFile { source: file, checked });
        }
    }
    groups
}

/// The first four available names, excluding the target of any earlier split.
fn open_group<'a>(
    mut group: Vec<SplitFile<'a>>, masked: bool, withheld: &BTreeSet<ObjectName>, taken: &BTreeSet<ObjectName>,
) -> Option<[SplitFile<'a>; 4]> {
    group.retain(|file| (masked || !file.source.tainted) && !withheld.contains(&file.name()) && !taken.contains(&file.name()));
    if !job_plan_step::split_group_ready(group.len()) { return None; }
    if group.len() > 4 {
        group.select_nth_unstable_by_key(4, SplitFile::name);
        group.truncate(4);
    }
    group.sort_unstable_by_key(SplitFile::name);
    group.try_into().ok()
}

fn plan_current_splits(
    tries: &TableTries, base: Version, masked: bool, fold: Option<&DbHead>,
    withheld: &BTreeSet<ObjectName>, checked: &mut [bool],
) -> Result<Vec<CompactionJob>> {
    let mut groups = group_current_files(tries, checked);
    let mut taken = BTreeSet::new();
    let mut jobs = Vec::new();
    while let Some(((level, part), group)) = groups.pop_first() {
        let Some(group) = open_group(group, masked, withheld, &taken) else { continue };
        let next = job_plan_step::next_compaction_level(level).ok_or_else(|| crate::invalid("Compaction level overflow"))?;
        let above = groups.get_mut(&(next, part)).map(Vec::as_mut_slice).unwrap_or_default();
        let Some(job) = build_split_job(tries, next, part, group, above, base, masked, fold, withheld)? else { continue };
        taken.extend(job.names());
        jobs.push(job);
    }
    Ok(jobs)
}

/// The first live current file at the slot of `output`, with whether it is tainted.
/// Even a later tainted file in this partition must have a valid descriptor.
fn split_target(
    table: &TableRef, above: &mut [SplitFile<'_>], output: &TrieKey, masked: bool, fold: Option<&DbHead>,
) -> Result<Option<(CompactionInput, bool)>> {
    let mut target = None;
    for file in above {
        if target.is_some() && (masked || !file.source.tainted) { continue; }
        let input = file.open(table, fold)?;
        if target.is_none() && same_slot(&input.trie.key, output) { target = Some((input, file.source.tainted)); }
    }
    Ok(target)
}

#[expect(clippy::too_many_arguments, reason = "pure split job builder inputs")]
fn build_split_job(
    tries: &TableTries, next: u32, part: &[u8], group: [SplitFile<'_>; 4], above: &mut [SplitFile<'_>], base: Version,
    masked: bool, fold: Option<&DbHead>, withheld: &BTreeSet<ObjectName>,
) -> Result<Option<CompactionJob>> {
    let mut inputs = Vec::with_capacity(4 + usize::from(!above.is_empty()));
    for mut file in group { inputs.push(file.open(tries.table(), fold)?); }
    let mut output = TrieKey::compacted(i64::from(next), None, part.to_vec(), inputs.iter().map(|input| &input.trie.key))?;
    if let Some((met, tainted)) = split_target(tries.table(), above, &output, masked, fold)? {
        if !may_be_rewritten(met.meta.level, withheld.contains(&met.name()), tainted, masked) { return Ok(None); }
        output = output.after_epoch(met.trie.key.epoch())?.at_ordinal(met.trie.key.ordinal());
        inputs.push(met);
    }
    Ok(Some(CompactionJob {
        table: tries.table().clone(), base, inputs, part: part.to_vec(), output, recency_mode: RecencyMode::Preserve,
        absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
    }))
}

/// The scan position and cost of one validated file.
/// Only the chosen four need their sections, artefacts and filters opened together.
struct WindowFile<'a> {
    source: &'a CatalogFile,
    key: TrieKey,
    capped: bool,
    data_file_size: i64,
    metadata_file_size: Option<u64>,
}

impl<'a> WindowFile<'a> {
    fn project(source: &'a CatalogFile, input: CompactionInput) -> Self {
        Self {
            source, capped: input.cap().is_some(), key: input.trie.key,
            data_file_size: input.trie.data_file_size, metadata_file_size: input.trie.metadata_file_size,
        }
    }

    fn name(&self) -> ObjectName { self.source.meta.object.name }
}

fn historical_window_eligible(run: &[WindowFile<'_>; 4], last: &TrieKey, withheld: &BTreeSet<ObjectName>, target: u64) -> Result<bool> {
    let Some(date) = last.recency() else { return Ok(false) };
    let matches_run = run.iter().all(|file| {
        let key = &file.key;
        let beside = (key.level(), key.part(), key.recency()) == (last.level(), last.part(), Some(date));
        job_plan_step::joins_window(file.source.meta.class == FileClass::Historical, withheld.contains(&file.name()), file.capped, beside)
    });
    if !matches_run { return Ok(false); }
    let mut sizes = [0; 4];
    for (size, file) in sizes.iter_mut().zip(run) {
        *size = u64::try_from(file.data_file_size).map_err(crate::invalid)?;
    }
    Ok(merge_together(&sizes, target))
}

fn historical_window_cost(run: &[WindowFile<'_>; 4], nominated: u64, index: usize) -> (bool, usize, i128) {
    let missing = run.iter().filter(|file| file.metadata_file_size.is_none()).count();
    let known = run.iter().map(|file| i128::from(file.data_file_size) + i128::from(file.metadata_file_size.unwrap_or_default())).sum::<i128>();
    (nominated != index as u64 + 1, missing, known)
}

/// The cheapest run of four neighbours that one file can replace, the nominated one before any other, and the earliest of equals.
fn cheapest_window<'a>(
    files: &'a [WindowFile<'_>], nominated: u64, withheld: &BTreeSet<ObjectName>, target: u64,
) -> Result<Option<(usize, &'a TrieKey)>> {
    let mut best = None;
    for (index, run) in files.array_windows::<4>().enumerate() {
        let [_, _, _, end] = run;
        let last = &end.key;
        if !historical_window_eligible(run, last, withheld, target)? { continue; }
        let cost = historical_window_cost(run, nominated, index);
        if best.as_ref().is_none_or(|(least, _, _)| cost < *least) {
            best = Some((cost, index, last));
        }
    }
    Ok(best.map(|(_, index, last)| (index, last)))
}

fn plan_historical_consolidation(
    table: &TableRef, mut files: Vec<WindowFile<'_>>, base: Version, fold: Option<&DbHead>,
    withheld: &BTreeSet<ObjectName>, turn: u64, target: u64,
) -> Result<Option<CompactionJob>> {
    let Some(nominated) = job_plan_step::historical_window_nominated(turn, files.len()) else { return Ok(None) };
    files.sort_unstable_by(|a, b| a.key.scan_precedence().cmp(&b.key.scan_precedence()).then_with(|| a.name().cmp(&b.name())));
    let Some((start, last)) = cheapest_window(&files, nominated, withheld, target)? else { return Ok(None) };
    let output = last.renewed()?;
    let mut inputs = Vec::with_capacity(4);
    for file in files.into_iter().skip(start).take(4) {
        inputs.push(CompactionInput::from_file(file.source, table, fold)?);
    }
    Ok(Some(CompactionJob {
        table: table.clone(), base, inputs, part: output.part().to_vec(),
        output, recency_mode: RecencyMode::Preserve,
        absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
    }))
}

struct RollUpInputs {
    inputs: Vec<CompactionInput>,
    roots: Vec<(Version, Met)>,
}

/// Validate every readable descriptor, retaining the inputs and just the placement of each root.
fn roll_up_inputs(
    tries: &TableTries, masked: bool, fold: Option<&DbHead>, withheld: &BTreeSet<ObjectName>,
) -> Result<RollUpInputs> {
    let mut inputs = Vec::new();
    let mut roots = Vec::new();
    for file in tries.files().iter().filter(|file| masked || !file.tainted) {
        let input = CompactionInput::from_file(file, tries.table(), fold)?;
        let meta = &input.meta;
        let held = withheld.contains(&input.name());
        let takes = job_plan_step::rolls_up(meta.class == FileClass::L0, held)
            || job_plan_step::joins_roll_up(meta.class == FileClass::Current, meta.level, meta.part.is_empty(), held);
        if job_plan_step::at_roll_up_root(meta.level, meta.part.is_empty()) {
            roots.extend(root_placement(&input.trie.key, !takes));
        }
        if takes { inputs.push(input); }
    }
    inputs.sort_by_cached_key(|input| (input.meta.class == FileClass::L0, input.name()));
    Ok(RollUpInputs { inputs, roots })
}

/// The roll-up of every level-0 file that is not withheld with the files at the root of level 1.
fn plan_l0_rollup(
    tries: &TableTries, base: Version, masked: bool, fold: Option<&DbHead>, withheld: &BTreeSet<ObjectName>,
) -> Result<Option<CompactionJob>> {
    let starts = tries.files().iter().filter(|file| masked || !file.tainted)
        .any(|file| job_plan_step::rolls_up(file.meta.class == FileClass::L0, withheld.contains(&file.meta.object.name)));
    if !starts { return Ok(None); }
    let RollUpInputs { inputs, roots } = roll_up_inputs(tries, masked, fold, withheld)?;
    let output = TrieKey::compacted(1, None, Vec::new(), inputs.iter().map(|input| &input.trie.key))?;
    let met = met_files(tries, fold, masked, roots, &output)?;
    roll_up(tries, base, inputs, output, &met).map(Some)
}

/// Validate the remaining readable files in catalog order before returning any split or split error.
/// A checked position was opened successfully, even when its group could not split.
fn readable_inputs<'a>(
    tries: &'a TableTries, masked: bool, fold: Option<&DbHead>, checked: &[bool], historical: bool,
) -> Result<Option<Vec<WindowFile<'a>>>> {
    let mut files = historical.then(|| Vec::with_capacity(tries.files().len()));
    for (file, &checked) in tries.files().iter().zip(checked) {
        if !masked && file.tainted { continue; }
        if checked && !historical { continue; }
        let input = CompactionInput::from_file(file, tries.table(), fold)?;
        if let Some(files) = &mut files { files.push(WindowFile::project(file, input)); }
    }
    Ok(files)
}

fn has_historical_window(files: &[CatalogFile], masked: bool, jobs_empty: bool) -> bool {
    if !jobs_empty { return false; }
    let four = files.iter().filter(|file| file.meta.class == FileClass::Historical).take(4).count() == 4;
    if !four { return false; }
    let readable = if masked { files.len() } else { files.iter().filter(|file| !file.tainted).count() };
    job_plan_step::historical_consolidation_eligible(jobs_empty, readable, files.len(), four)
}

/// Ordinary roll-up, current level splits and historical consolidation.
///
/// Roll-ups and splits go past a file in `withheld`, as they go past a tainted file that has no mask. A row keeps its
/// system time wherever it lies, and a row whose successor is in the file left out is dated as if it were still current,
/// which hides nothing. Such a job never takes every file, so it has no horizon and drops no superseded version.
/// A historical window must be unbroken in scan precedence, so none spans a file left out. A historical file of `target` bytes or
/// more is merged with no neighbour again ([`merge_together`]).
pub fn plan_compaction_jobs(
    tries: &TableTries, base: Version, masked: bool, fold: Option<&DbHead>, withheld: &BTreeSet<ObjectName>, turn: u64, target: u64,
) -> Result<Vec<CompactionJob>> {
    if let Some(job) = plan_l0_rollup(tries, base, masked, fold, withheld)? { return Ok(vec![job]); }
    let mut checked = vec![false; tries.files().len()];
    let splits = plan_current_splits(tries, base, masked, fold, withheld, &mut checked);
    let historical = has_historical_window(tries.files(), masked, splits.as_ref().is_ok_and(Vec::is_empty));
    let files = readable_inputs(tries, masked, fold, &checked, historical)?;
    let mut jobs = splits?;
    if let Some(files) = files
        && let Some(job) = plan_historical_consolidation(tries.table(), files, base, fold, withheld, turn, target)?
    {
        jobs.push(job);
    }
    Ok(jobs)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A level-1 file admitted at position 1.
    pub(crate) fn input(seq: u64, class: FileClass, cap: Option<ForkCap>) -> CompactionInput {
        use rtdb_storage_encoding::object::PhysicalObjectName;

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

    #[tokio::test]
    async fn only_jobs_taking_an_older_admission_witness_the_erase_and_only_the_whole_table_gets_a_horizon() {
        let table = TableRef::new("public", "logs");
        let descriptors = (1..=6).map(|seq| test_descriptor(seq, TrieKey::l0(Version(seq)).unwrap())).collect();
        let tries = test_tries(&table, descriptors, true).await;
        let erase = tries.last_erase().unwrap();
        let mut mask = LineageErasures::default();
        mask.read_own_through(Some(erase.0 - 1));
        assert_eq!(table_erase_witness(&tries, Some(&Arc::new(mask)), &[]), None);
        let mut mask = LineageErasures::default();
        mask.read_own_through(Some(erase.0));
        let mask = Arc::new(mask);
        let horizon = Some(Timestamp(42));
        let plan = |held: &HeldFiles, mask: Option<&Arc<LineageErasures>>| {
            let witness = table_erase_witness(&tries, mask, &[]);
            table_jobs(&tries, Version(7), witness, mask, horizon, None, held, &held.idle(), 0, 100).unwrap()
        };
        let mut held = HeldFiles::default();
        held.withheld.insert(input(2, FileClass::L0, None).name());
        held.due.insert(input(3, FileClass::L0, None).name());
        let separate = plan(&held, Some(&mask));
        assert_eq!(separate.iter().map(|job| job.absorbs_erase).collect::<Vec<_>>(), [Some(erase), None]);
        assert_eq!(separate[0].names().map(|name| name.seq).collect::<Vec<_>>(), [1, 4, 5, 6]);
        assert_eq!(separate[1].names().map(|name| name.seq).collect::<Vec<_>>(), [3]);
        assert!(separate.iter().all(|job| job.horizon().is_none() && Arc::ptr_eq(job.mask.as_ref().unwrap(), &mask)));
        let unread = plan(&held, None);
        assert!(unread.iter().all(|job| job.absorbs_erase.is_none() && job.inputs().iter().all(|input| input.admitted() >= erase)));
        let full = plan(&HeldFiles::default(), Some(&mask));
        assert_eq!((full[0].inputs().len(), full[0].absorbs_erase, full[0].horizon()), (6, Some(erase), horizon));
    }

    #[tokio::test]
    async fn publication_input_order_preserves_catalog_slots_and_validates_keys_after_a_mismatch() {
        let table = TableRef::new("public", "logs");
        let key = TrieKey::new(1, None, vec![2], Version(8)).unwrap();
        let descriptors = (1..=12).map(|seq| test_descriptor(seq, key.clone().at_ordinal(seq))).collect();
        let tries = test_tries(&table, descriptors, false).await;
        let names: Vec<_> = tries.files().iter().map(|file| file.meta.object.name).collect();
        let mut subset: Vec<_> = names.iter().copied().step_by(2).collect();
        subset.sort_unstable();
        let ordered = live_inputs(&tries, &subset).unwrap();
        subset.reverse();
        let reversed = live_inputs(&tries, &subset).unwrap();
        assert!(ordered.iter().zip(&reversed).all(|(a, b)| std::ptr::eq(*a, *b)));
        assert_eq!(ordered.iter().map(|file| file.meta.object.name).collect::<Vec<_>>(), names.iter().copied().step_by(2).collect::<Vec<_>>());
        assert!(live_inputs(&tries, &[names[0], names[0]]).is_none());
        assert!(live_inputs(&tries, &[names[1], input(99, FileClass::Current, None).name()]).is_none());
        assert!(capped_inputs(&tries, &DbHead::genesis([1; 16]), &subset).is_none());

        assert!(cap_rewrite_outputs_compatible(&ordered, &[test_descriptor(23, key.renewed().unwrap())]).unwrap());
        assert!(!cap_rewrite_outputs_compatible(&ordered[..1], std::slice::from_ref(ordered[0].descriptor.as_ref())).unwrap());
        let other = test_descriptor(24, TrieKey::new(1, None, vec![3], Version(8)).unwrap());
        assert!(!cap_rewrite_outputs_compatible(&ordered, std::slice::from_ref(&other)).unwrap());
        assert!(cap_rewrite_outputs_compatible(&ordered, &[other, publication::File::default()]).is_err());
    }

    #[tokio::test]
    async fn historical_choice_keeps_raw_nominations_stable_ties_and_errors_after_the_winner() {
        use rtdb_storage_encoding::calendar::CivilDate;

        let table = TableRef::new("app", "logs");
        let day = CivilDate::from_epoch_day(2).unwrap();
        let descriptors = (1..=8).map(|seq| {
            let mut file = test_descriptor(seq, TrieKey::new(1, Some(day), vec![2], Version(seq)).unwrap());
            file.data.as_mut().unwrap().length = Some(if (2..=6).contains(&seq) { 10 } else { 20 });
            file.metadata.as_mut().unwrap().length = Some(2);
            file
        }).collect();
        let tries = test_tries(&table, descriptors, true).await;
        let held = BTreeSet::new();
        assert!(plan_compaction_jobs(&tries, Version(9), false, None, &held, 4, 21).unwrap().is_empty());
        let nominated = plan_compaction_jobs(&tries, Version(9), true, None, &held, 4, 21).unwrap();
        assert_eq!(nominated[0].names().map(|name| name.seq).collect::<Vec<_>>(), [4, 5, 6, 7]);
        let mut files = readable_inputs(&tries, true, None, &[false; 8], true).unwrap().unwrap();
        assert!(files.iter().zip(tries.files()).all(|(file, source)| std::ptr::eq(file.source, source)));
        files.sort_by_key(WindowFile::name);
        let selected = |files: &[WindowFile<'_>], nominated, held: &BTreeSet<ObjectName>| {
            cheapest_window(files, nominated, held, 21).unwrap().map(|(start, _)| start)
        };
        assert_eq!(selected(&files, 0, &held), Some(1));
        for nominated in 1..=5 {
            assert_eq!(selected(&files, nominated, &held), Some(nominated as usize - 1));
        }
        files[1].metadata_file_size = None;
        assert_eq!(selected(&files, 0, &held), Some(2));
        assert_eq!(selected(&files, 5, &BTreeSet::from([files[5].name()])), Some(1));
        files[7].data_file_size = -1;
        assert!(cheapest_window(&files, 1, &held, 21).is_err());
        files[7].data_file_size = 20;
        let original = CompactionInput::from_file(files[2].source, &table, None).unwrap();
        files.reverse();
        let job = plan_historical_consolidation(&table, files, Version(9), None, &held, 0, 21).unwrap().unwrap();
        assert_eq!(job.names().map(|name| name.seq).collect::<Vec<_>>(), vec![3, 4, 5, 6]);
        assert_eq!(job.inputs[0], original);
        assert_eq!((job.output.through(), job.output.epoch(), job.output.recency()), (Version(6), 1, Some(day)));
    }

    #[test]
    fn single_file_ranks_do_not_apply_to_a_merge_or_hide_a_whole_slot_cap() {
        let day = rtdb_storage_encoding::calendar::CivilDate::from_epoch_day(2).unwrap();
        let mut warm = input(1, FileClass::Historical, None);
        warm.trie.key = TrieKey::new(1, Some(day), vec![], Version(1)).unwrap();
        warm.trie.run_index = Some(rtdb_format::run_index::RunIndexRef { prefix_length: 64 });
        let mut work = job("logs", vec![warm], None, None);
        work.table = rtdb_fold_core::temporal::time_map::receipts_table();
        work.output = work.inputs[0].trie.key.renewed().unwrap();
        assert_eq!(work.rank(false), JobRank::ColdGraduation);
        work.dropped_below = Some(DroppedBelow(Version(2)));
        assert_eq!(work.rank(false), JobRank::DroppedTable);
        work.retry_floor = Some(RetryFloor(Timestamp(7)));
        assert_eq!(work.rank(false), JobRank::ReceiptReclamation);
        work.table.schema.push('x');
        assert_eq!(work.rank(false), JobRank::DroppedTable);
        assert_eq!(work.table.schema.pop(), Some('x'));

        let mut other = input(2, FileClass::Current, None);
        other.trie.key = TrieKey::new(1, None, vec![], Version(1)).unwrap();
        work.inputs.push(other);
        assert_eq!(work.rank(false), JobRank::Compaction);
        work.retry_floor = None;
        assert!(!work.is_cold_graduation_rewrite());
        work.inputs[1].trie.fork_cap = Some(ForkCap { at: 2, position: 1, system_time: Timestamp(1), valid_time: None });
        assert_eq!(work.rank(true), JobRank::RestoreIndexes);
        work.inputs.clear();
        assert_eq!(work.rank(true), JobRank::Compaction);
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

    fn test_descriptor(seq: u64, key: TrieKey) -> publication::File {
        use rtdb_storage_encoding::object::PhysicalObjectName;

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        let name = PhysicalObjectName { sequence: seq, ..producer }.history_name();
        let metadata = PhysicalObjectName { sequence: seq + 10_000, ..producer }.history_name();
        let object = |name: ObjectName| Some(publication::PhysicalObject {
            name: Some(name.into()), length: Some(128), sha256: Some(vec![seq as u8; 32]), ..Default::default()
        });
        publication::File {
            data: object(name), metadata: object(metadata), trie_key: Some(key.to_string()), ..Default::default()
        }
    }

    async fn test_tries(table: &TableRef, files: Vec<publication::File>, erase_after_first: bool) -> Arc<TableTries> {
        use rtdb_catalog::{CatalogEvent, TableCatalog, publish::Publication};
        use rtdb_fold_persisted::catalog::PageCache;
        use rtdb_storage_encoding::coord::SpaceId;

        let store = rtdb_unit_store::memory::writer();
        let mut catalog = BoundedCatalog::empty(
            SpaceId([1; 32]),
            TableCatalog::default().with_entries_for([table.clone()]).unwrap(),
            store,
            rtdb_keys::memory::object_name_key(),
            PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
        );
        let oid = catalog.table_catalog().entry(table).unwrap().oid;
        let mut version = 1u64;
        for (index, file) in files.into_iter().enumerate() {
            let flushed = Version(index as u64);
            let publication = Publication {
                table_oid: oid, base: rtdb_storage_encoding::coord::Lsn(flushed.0), inputs: Vec::new(),
                tail: Some((flushed, Version(flushed.0 + 1))), outputs: vec![ObjectRef::try_from(&file).unwrap()],
                absorbs_erase: None, horizon: None,
            };
            let record = PublishRecord::fixture(&publication, vec![file]).unwrap();
            catalog = catalog.step(Version(version), &CatalogEvent::Publish(record)).unwrap();
            version += 1;
            if erase_after_first && index == 0 {
                let (taints, _owed) = rtdb_catalog::Taint::erased(
                    Version(version), Timestamp(1), vec![(table.clone(), rtdb_storage_encoding::id::Iid([1; 16]), 0)],
                );
                for event in &taints {
                    catalog = catalog.step(Version(version), event).unwrap();
                }
                version += 1;
            }
        }
        catalog.tries(table).await.unwrap()
    }

    #[tokio::test]
    async fn quiet_receipt_files_are_planned_once_witnessed_lo_reaches_earliest_horizon_and_never_loop_on_perpetual_files() {
        let table = rtdb_fold_core::temporal::time_map::receipts_table();
        let make_file = |seq: u64, earliest_retry_horizon: Option<i64>| publication::File {
            summary: Some(publication::Summary { earliest_retry_horizon, ..Default::default() }),
            ..test_descriptor(seq, TrieKey::new(1, None, Vec::new(), Version(seq)).unwrap())
        };

        // File 1 (horizon 50) is tainted by an erase after it; file 2 (100), file 3 (200), file 4 (perpetual) are clean.
        let tries = test_tries(&table, vec![
            make_file(1, Some(50)),
            make_file(2, Some(100)),
            make_file(3, Some(200)),
            make_file(4, None),
        ], true).await;

        use crate::jobs::ReceiptWork;
        assert_eq!(ReceiptWork::default(), ReceiptWork { rewrite_pending: false, next_witness: None });
        assert_eq!(ReceiptWork::from_files(&tries, None),
            ReceiptWork { rewrite_pending: false, next_witness: Some(Timestamp(50)) });
        assert_eq!(ReceiptWork::from_files(&tries, Some(Timestamp(99))),
            ReceiptWork { rewrite_pending: true, next_witness: Some(Timestamp(100)) });
        assert_eq!(ReceiptWork::from_files(&tries, Some(Timestamp(100))),
            ReceiptWork { rewrite_pending: true, next_witness: Some(Timestamp(200)) });
        assert_eq!(ReceiptWork::from_files(&tries, Some(Timestamp(200))),
            ReceiptWork { rewrite_pending: true, next_witness: None });
        let perpetual = test_tries(&table, vec![make_file(11, None)], false).await;
        assert_eq!(ReceiptWork::from_files(&perpetual, Some(Timestamp(200))), ReceiptWork::default());

        assert!(plan_receipt_reclamation_jobs(&tries, Version(10), None, None, &BTreeSet::new(), None, Timestamp(99), 0).unwrap().is_empty(),
            "tainted file waits for witness and untainted bounded files have horizons above floor");

        let at_100 = plan_receipt_reclamation_jobs(&tries, Version(10), None, None, &BTreeSet::new(), None, Timestamp(100), 0).unwrap();
        assert_eq!(at_100.len(), 1);
        assert_eq!(at_100[0].inputs[0].meta.object.name.seq, 2);
        assert_eq!(at_100[0].rank(false), JobRank::ReceiptReclamation);
        assert_eq!(at_100[0].output.epoch(), 1);

        // Once the expired file is replaced by a perpetual-only file (earliest_retry_horizon = None), no loop is planned.
        let after = test_tries(&table, vec![
            make_file(10, None),
            make_file(3, Some(200)),
            make_file(4, None),
        ], false).await;
        assert!(plan_receipt_reclamation_jobs(&after, Version(11), None, None, &BTreeSet::new(), None, Timestamp(100), 0).unwrap().is_empty());

        let backlog = test_tries(&table, (1..=9).map(|id| make_file(id, Some(50))).collect(), false).await;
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
        use rtdb_storage_encoding::{coord::SpaceId, object::PhysicalObjectName};
        use rtdb_storage_encoding::calendar::CivilDate;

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
                table_oid: oid, base: rtdb_storage_encoding::coord::Lsn(flushed.0), inputs: Vec::new(),
                tail: Some((flushed, Version(flushed.0 + 1))), outputs: vec![ObjectRef::try_from(&file).unwrap()],
                absorbs_erase: None, horizon: None,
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

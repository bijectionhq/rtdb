use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};
use rtdb_format::{CustodyIndex, PublishRecord, keys::TrieKey, log::proto::publication};
use rtdb_index::{CatalogTrie, catalog::{BoundedCatalog, TableTries}, fold_meta::FoldMeta};
use rtdb_storage::{ExpectedObject, reclaim::kernel::{Edge, Name}};
use rtdb_trie::{FileClass, FileMeta};
use rtdb_types::{Anomaly, Result, TableRef, Timestamp, kernel::{ObjectName, Pos}};

use crate::erase_mask::{EraseMask, ErasedSource, NoErasures, ScopedErase};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecencyMode { Partition, Preserve }

/// One live file a job merges: the catalog's view of it, and the entry its objects are read through.
#[derive(Clone, Debug, PartialEq)]
pub struct CompactionInput {
    meta: FileMeta,
    /// When the catalog admitted the file: an erase after it may have removed rows the file still holds.
    admitted: Pos,
    trie: CatalogTrie,
    edges: [Edge; 2],
    /// The digest of the data object `trie` names: a replacement's where an erase replaced the catalog's file, whose
    /// own digest is in `edges`.
    data_digest: [u8; 32],
    /// For a file of a fork ancestor's, read under the fork's cap: the system time above which its events are dropped
    /// as they are read, before any other merge rule.
    cap: Option<Timestamp>,
    /// The custody groups the file read through `trie` may hold rows of.
    custody: CustodyIndex,
}

impl CompactionInput {
    fn from_descriptor(meta: &FileMeta, descriptor: &publication::File, (admitted, capped_at): (Pos, Pos), fold: Option<&FoldMeta>) -> Result<Self> {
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
            trie: CatalogTrie::published(descriptor)?,
            edges: [
                Edge { name: Name::Obj(meta.object.name), digest: meta.object.digest },
                Edge { name: Name::Obj(metadata_name), digest },
            ],
            cap: fold.and_then(|fold| fold.inherited_cap(capped_at)),
            data_digest,
            custody: CustodyIndex::of_file(descriptor),
        })
    }

    pub fn trie(&self) -> &CatalogTrie {
        &self.trie
    }

    /// What the descriptor the input is read through records of the data file's stored bytes: its digest and length.
    pub fn data_object(&self) -> ExpectedObject {
        ExpectedObject { sha256: self.data_digest, length: u64::try_from(self.trie.data_file_size).ok() }
    }

    /// What the catalog records of the metadata file's stored bytes: its digest and length.
    pub fn metadata_object(&self) -> ExpectedObject {
        ExpectedObject { sha256: self.edges[1].digest, length: self.trie.metadata_file_size }
    }

    pub fn admitted(&self) -> Pos {
        self.admitted
    }

    /// The fork cap the merge reads this input under, if it is an ancestor's.
    pub fn cap(&self) -> Option<Timestamp> {
        self.cap
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct CompactionJob {
    pub(crate) table: TableRef,
    /// The catalog position the job was planned at: its `Publish` is refused if an ERASE has since landed.
    pub(crate) base: Pos,
    pub(crate) inputs: Vec<CompactionInput>,
    pub(crate) part: Vec<u8>,
    pub(crate) output: TrieKey,
    pub(crate) recency_mode: RecencyMode,
    /// The custody groups the database has revoked, whose versions the merge writes as deletes, so that its files stop
    /// holding their clear columns, and an ancestor's sealed cells.
    pub(crate) revoked_custody: BTreeSet<[u8; 16]>,
    /// Of `revoked_custody`, the groups of the newest [`rtdb_format::CUSTODY_INDEX_GROUPS`] revocations that still
    /// taint a live file of the table: its publication records them, and an output past its listed bound excludes
    /// them, so that the output clears their taint. An older one keeps its taint until a later rewrite filters it.
    pub(crate) filtered_custody: BTreeSet<[u8; 16]>,
    /// For a job that consumes a file admitted before the table's latest erase: the erases its merge applies to such
    /// files, which its publication witnesses.
    pub(crate) erasure: Option<EraseMask>,
    /// The compaction horizon the planner passed in: the merge drops every version whose successor's system time is at
    /// or before it, and the publication records it.
    pub(crate) horizon: Option<Timestamp>,
    /// The erases whose versions the merge drops from every input by system time: an erase's successor's one erase,
    /// or, for a compaction, every erase of the database's lineage chain as of the ledger state it was planned with.
    pub scoped_erases: Vec<ScopedErase>,
}

impl CompactionJob {
    /// This job dropping, besides what it masks by position, every version `erases` name at or below their `t_e`.
    pub fn with_scoped_erases(mut self, erases: Vec<ScopedErase>) -> Self {
        self.scoped_erases.extend(erases);
        self
    }

    pub fn key(&self) -> (TableRef, TrieKey) { (self.table.clone(), self.output.clone()) }

    /// Keeps of the revoked custody groups only those some input's index says it may hold rows of, and filters those of
    /// them whose revocations, the table's outstanding ones' groups oldest first, still taint.
    fn narrow_custody(&mut self, outstanding: impl DoubleEndedIterator<Item = [u8; 16]>) {
        let inputs = &self.inputs;
        self.revoked_custody.retain(|group| inputs.iter().any(|input| input.custody.may_hold(group)));
        let revoked = &self.revoked_custody;
        self.filtered_custody = outstanding.rev().filter(|group| revoked.contains(group)).take(rtdb_format::CUSTODY_INDEX_GROUPS).collect();
    }

    /// The custody groups the job's publication records as filtered.
    pub fn filtered_custody(&self) -> &BTreeSet<[u8; 16]> { &self.filtered_custody }

    pub fn horizon(&self) -> Option<Timestamp> { self.horizon }

    /// Whether this job rewrites one historical file under the horizon.
    pub fn is_horizon_rewrite(&self) -> bool {
        self.horizon.is_some() && self.erasure.is_none() && self.inputs.len() == 1
            && self.inputs[0].meta.class == FileClass::Historical
    }

    /// Whether this job rewrites one file a fork ancestor's cap still covers, which materializes the fork's image.
    pub fn is_cap_rewrite(&self) -> bool {
        self.erasure.is_none() && matches!(self.inputs.as_slice(), [input] if input.cap.is_some())
    }

    /// Where the planner orders this job, `indexed` saying whether its table declares an accelerated index.
    pub fn rank(&self, indexed: bool) -> JobRank {
        if self.erasure.is_some() { JobRank::Erasure }
        else if self.is_cap_rewrite() { if indexed { JobRank::RestoreIndexes } else { JobRank::Materialize } }
        else if self.is_horizon_rewrite() { JobRank::Horizon }
        else { JobRank::Compaction }
    }
    pub fn table(&self) -> &TableRef { &self.table }

    pub fn base(&self) -> Pos { self.base }

    pub fn inputs(&self) -> &[CompactionInput] { &self.inputs }

    pub fn part(&self) -> &[u8] { &self.part }

    pub fn output(&self) -> &TrieKey { &self.output }

    pub fn recency_mode(&self) -> RecencyMode { self.recency_mode }

    /// The names the job's `Publish` retires.
    pub fn names(&self) -> impl Iterator<Item = ObjectName> + '_ { self.inputs.iter().map(|input| input.meta.object.name) }

    /// The authenticated data and metadata objects the job reads at its planning cut.
    pub fn job_edges(&self) -> Result<Vec<Edge>> {
        let mut edges = BTreeMap::new();
        for edge in self.inputs.iter().flat_map(|input| &input.edges) {
            if edges.insert(edge.name.clone(), edge.digest).is_some_and(|digest| digest != edge.digest) {
                return Err(crate::invalid("A compaction job names one object with different digests"));
            }
        }
        Ok(edges.into_iter().map(|(name, digest)| Edge { name, digest }).collect())
    }
}

/// The order the planner offers jobs in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum JobRank {
    Erasure,
    /// A cap rewrite of a table that declares an accelerated index: its partition's accelerators stand aside until the
    /// last capped file is gone.
    RestoreIndexes,
    Compaction,
    Horizon,
    /// A cap rewrite of a table no accelerator answers for.
    Materialize,
}

/// A rewrite of one file a fork ancestor's cap covers, by whether its table declares an accelerated index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapRewrite { Indexed, Unindexed }

/// For a publication that rewrites one file a fork ancestor's cap covers in `catalog`, under `meta`, whether that file's
/// table declares an accelerated index at the head of `meta`. A re-seal, which copies its file under the same trie key,
/// is not one.
pub async fn cap_rewrite(catalog: &BoundedCatalog, meta: &FoldMeta, record: &PublishRecord) -> Result<Option<CapRewrite>> {
    let publication = record.publication();
    let ([input], None, None) = (publication.inputs.as_slice(), publication.tail, publication.absorbs_erase) else { return Ok(None) };
    let table = catalog.published_table(record).map_err(|refusal|
        Anomaly::fault("rtdb.maintenance/publication-table", format!("A rewrite names no registered table: {:?}", refusal.0)))?;
    let tries = catalog.tries(table).await?;
    let Some(index) = tries.files().iter().position(|file| file.object.name == *input) else { return Ok(None) };
    if meta.inherited_cap(tries.capped_at()[index]).is_none() { return Ok(None) }
    let resealed = record.wire().outputs.first().is_some_and(|output| output.trie_key == tries.descriptors()[index].trie_key);
    if resealed { return Ok(None) }
    Ok(Some(if meta.declares_accelerators(table) { CapRewrite::Indexed } else { CapRewrite::Unindexed }))
}

/// Plans over the bounded catalog, loading one table's leaf pages at a time; tainted files wait for a planner with an
/// erase source.
pub async fn available_jobs(catalog: &BoundedCatalog) -> Result<Vec<CompactionJob>> {
    available_jobs_erasing(catalog, &(Arc::new(NoErasures) as Arc<dyn ErasedSource>), None).await
}

/// [`available_jobs`], with each table's tainted files planned under the mask `erasures` reads, in [`JobRank`] order.
/// A job can prune system history only with the complete flushed catalog and every live file of its table.
pub async fn available_jobs_erasing(catalog: &BoundedCatalog, erasures: &Arc<dyn ErasedSource>, horizon: Option<Timestamp>)
    -> Result<Vec<CompactionJob>>
{
    let base = catalog.at();
    let horizon = horizon.filter(|_| catalog.image_complete(base));
    let meta = catalog.fold_meta()?;
    let (revoked, revocations): (BTreeSet<[u8; 16]>, BTreeSet<Pos>) =
        meta.as_ref().map(|meta| meta.revoked_custody_positions().unzip()).unwrap_or_default();
    let mut jobs = Vec::new();
    let mut indexed = BTreeSet::new();
    for table in catalog.tables() {
        let tries = catalog.tries(table).await?;
        if meta.as_ref().is_some_and(|meta| meta.declares_accelerators(table)) { indexed.insert(table.clone()); }
        let mask = match (tries.last_erase(), oldest_tainted(&tries)) {
            (Some(witness), Some(since)) => match erasures.erases(table, since, witness).await? {
                Some(erases) => EraseMask::from_window(since, witness, table.clone(), erases, Arc::clone(erasures), &revocations)?,
                None => None,
            },
            _ => None,
        };
        jobs.extend(table_jobs(&tries, base, &revoked, mask.as_ref(), horizon, meta.as_ref())?);
    }
    jobs.sort_by_key(|job| job.rank(indexed.contains(&job.table)));
    Ok(jobs)
}

/// The job that rewrites file `index` of `tries` alone, without the versions `erase` drops: the replacement an erase's
/// successor names. Its output keeps the file's trie key at the next epoch, as an erasure rewrite's does.
/// It reads the file under no fork cap: the replacement serves every database of the erase's scope, and each reads it
/// under its own cap.
pub fn successor_job(tries: &TableTries, index: usize, base: Pos, erase: ScopedErase) -> Result<SuccessorJob> {
    let (Some(meta), Some(descriptor), Some(admitted), Some(capped_at)) =
        (tries.files().get(index), tries.descriptors().get(index), tries.admitted().get(index), tries.capped_at().get(index))
    else {
        return Err(crate::invalid("A successor job names a file its table does not hold"));
    };
    let input = CompactionInput::from_descriptor(meta, descriptor, (*admitted, *capped_at), None)?;
    let output = input.trie.key.clone().with_epoch(input.trie.key.epoch().saturating_add(1));
    Ok(SuccessorJob(CompactionJob {
        table: tries.table().clone(), base, part: meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
        inputs: vec![input], revoked_custody: BTreeSet::new(), filtered_custody: BTreeSet::new(), erasure: None, horizon: None, scoped_erases: vec![erase],
    }))
}

/// A successor rewrite of one file. It preserves recency, which is the only thing that splits a merge's output, so it
/// writes one file or none; [`Replacement::of`] refuses a record that says otherwise.
pub struct SuccessorJob(CompactionJob);

impl SuccessorJob {
    pub fn job(&self) -> &CompactionJob { &self.0 }
}

/// What a successor rewrite replaces its file with.
pub enum Replacement {
    /// The erase removed every version the file held.
    Emptied,
    File(Box<publication::File>),
}

impl Replacement {
    /// The replacement `record`, the output of a [`SuccessorJob`], describes.
    pub fn of(record: &PublishRecord) -> Result<Self> {
        Self::of_outputs(&record.wire().outputs)
    }

    fn of_outputs(outputs: &[publication::File]) -> Result<Self> {
        match outputs {
            [] => Ok(Self::Emptied),
            [file] => Ok(Self::File(Box::new(file.clone()))),
            outputs => Err(rtdb_types::Anomaly::fault("rtdb.maintenance/successor-split",
                format!("A successor rewrite wrote {} files where it replaces one", outputs.len()))),
        }
    }
}

/// Whether any current file is still a fork ancestor's read under a cap at or below `at`: until none is, the fork
/// has not materialized its capped image.
pub async fn capped_files_remain(catalog: &BoundedCatalog, at: u64) -> Result<bool> {
    let Some(fold) = catalog.fold_meta()? else { return Ok(false) };
    if !fold.fork_caps().iter().any(|cap| cap.at <= at) { return Ok(false); }
    for table in catalog.tables() {
        let tries = catalog.tries(table).await?;
        if tries.capped_at().iter().any(|capped_at| capped_at.0 <= at) { return Ok(true); }
    }
    Ok(false)
}

/// Every level-0 file rolls up with the table's root level-1 file into a new level-1 file; four current files of one
/// partition at one level split into the next level under that partition.
/// Files are taken in name order, which is the order their producer wrote them.
/// A file admitted before the table's latest erase is tainted: without `mask` no job takes it. With it, a job that
/// takes one applies the mask and witnesses the erase, and a tainted file above level 0 that no other job takes is
/// rewritten alone at its own level and partition under the next epoch of its trie key, at most
/// [`ERASURE_REWRITES_PER_PLAN`] of them.
/// A file `fold` caps as a fork ancestor's is read under its cap by whichever job takes it, and one above level 0 that
/// no other job takes is rewritten alone the same way, at most [`FORK_CAP_REWRITES_PER_PLAN`] of them, so that the
/// fork's capped image materializes.
fn table_jobs(
    tries: &TableTries, base: Pos, revoked: &BTreeSet<[u8; 16]>, mask: Option<&EraseMask>, horizon: Option<Timestamp>,
    fold: Option<&FoldMeta>,
) -> Result<Vec<CompactionJob>> {
    let horizon = horizon.filter(|_| horizon_applies(tries.table()));
    let mut jobs = masked_jobs(tries, base, revoked, mask, fold)?;
    for job in &mut jobs {
        job.horizon = horizon.filter(|_| job.inputs.len() == tries.files().len());
        job.narrow_custody(tries.revocations().iter().map(|revocation| *revocation.group()));
    }
    Ok(jobs)
}

/// Positioned history, owned event data and world topology keep every version: their reads do not resolve by system
/// time alone.
fn horizon_applies(table: &TableRef) -> bool {
    !TableRef::owned_schema(&table.schema) && !table.is_owned_event_data() && !table.is_owned_world_topology()
}

fn masked_jobs(
    tries: &TableTries, base: Pos, revoked: &BTreeSet<[u8; 16]>, mask: Option<&EraseMask>, fold: Option<&FoldMeta>,
) -> Result<Vec<CompactionJob>> {
    let tainted: BTreeSet<ObjectName> = tries.files().iter().zip(tries.tainted())
        .filter(|(_, tainted)| *tainted).map(|(meta, _)| meta.object.name).collect();
    let mut jobs = merge_jobs(tries, base, revoked, mask.is_some(), fold)?;
    jobs.extend(cap_rewrites(tries, base, revoked, &jobs, &tainted, fold)?);
    jobs.extend(revocation_rewrites(tries, base, revoked, &jobs, &tainted, fold)?);
    let Some(mask) = mask else { return Ok(jobs) };
    for job in &mut jobs {
        if job.names().any(|name| tainted.contains(&name)) { job.erasure = Some(mask.clone()); }
    }
    let taken: BTreeSet<ObjectName> = jobs.iter().flat_map(CompactionJob::names).collect();
    let alone = tries.files().iter().zip(tries.descriptors()).zip(tries.admitted().iter().zip(tries.capped_at()))
        .filter(|((meta, _), _)| tainted.contains(&meta.object.name) && meta.level >= 1 && !taken.contains(&meta.object.name))
        .take(ERASURE_REWRITES_PER_PLAN);
    for ((meta, descriptor), (admitted, capped_at)) in alone {
        let input = CompactionInput::from_descriptor(meta, descriptor, (*admitted, *capped_at), fold)?;
        let output = input.trie.key.clone().with_epoch(input.trie.key.epoch().saturating_add(1));
        jobs.push(CompactionJob {
            table: tries.table().clone(), base, part: meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
            inputs: vec![input], revoked_custody: revoked.clone(), filtered_custody: BTreeSet::new(), erasure: Some(mask.clone()), horizon: None, scoped_erases: Vec::new(),
        });
    }
    Ok(jobs)
}

/// The most tainted files of one table that erasure rewrites take alone per plan, which paces an erasure's rewrite.
pub const ERASURE_REWRITES_PER_PLAN: usize = 16;

/// The most capped files of one table that fork-cap rewrites take alone per plan.
pub const FORK_CAP_REWRITES_PER_PLAN: usize = 16;

/// The capped files above level 0 that no job in `jobs` takes, each rewritten alone under its cap at its own level and
/// partition under the next epoch of its trie key. A tainted file waits for the erasure rewrite, which applies the cap
/// too.
fn cap_rewrites(
    tries: &TableTries, base: Pos, revoked: &BTreeSet<[u8; 16]>, jobs: &[CompactionJob], tainted: &BTreeSet<ObjectName>,
    fold: Option<&FoldMeta>,
) -> Result<Vec<CompactionJob>> {
    let Some(fold) = fold.filter(|fold| !fold.fork_caps().is_empty()) else { return Ok(Vec::new()) };
    let taken: BTreeSet<ObjectName> = jobs.iter().flat_map(CompactionJob::names).collect();
    tries.files().iter().zip(tries.descriptors()).zip(tries.admitted().iter().zip(tries.capped_at()))
        .filter(|((meta, _), (_, capped_at))| {
            meta.level >= 1 && !taken.contains(&meta.object.name) && fold.inherited_cap(**capped_at).is_some()
                && !tainted.contains(&meta.object.name)
        })
        .take(FORK_CAP_REWRITES_PER_PLAN)
        .map(|((meta, descriptor), (admitted, capped_at))| {
            let input = CompactionInput::from_descriptor(meta, descriptor, (*admitted, *capped_at), Some(fold))?;
            let output = input.trie.key.clone().with_epoch(input.trie.key.epoch().saturating_add(1));
            Ok(CompactionJob {
                table: tries.table().clone(), base, part: meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
                inputs: vec![input], revoked_custody: revoked.clone(), filtered_custody: BTreeSet::new(), erasure: None, horizon: None, scoped_erases: Vec::new(),
            })
        })
        .collect()
}

/// The files above level 0 a custody revocation taints that no job in `jobs` takes, each rewritten alone at its own
/// level and partition under the next epoch of its trie key, so that its output writes the revoked group's versions as
/// deletes; at most [`ERASURE_REWRITES_PER_PLAN`] of them. A file an erase taints waits for the erasure rewrite, which
/// masks the revoked groups too.
fn revocation_rewrites(
    tries: &TableTries, base: Pos, revoked: &BTreeSet<[u8; 16]>, jobs: &[CompactionJob], tainted: &BTreeSet<ObjectName>,
    fold: Option<&FoldMeta>,
) -> Result<Vec<CompactionJob>> {
    let taken: BTreeSet<ObjectName> = jobs.iter().flat_map(CompactionJob::names).collect();
    tries.files().iter().zip(tries.descriptors()).zip(tries.admitted().iter().zip(tries.capped_at())).zip(tries.revoked())
        .filter(|(((meta, _), _), revoked)| {
            **revoked && meta.level >= 1 && !taken.contains(&meta.object.name) && !tainted.contains(&meta.object.name)
        })
        .take(ERASURE_REWRITES_PER_PLAN)
        .map(|(((meta, descriptor), (admitted, capped_at)), _)| {
            let input = CompactionInput::from_descriptor(meta, descriptor, (*admitted, *capped_at), fold)?;
            let output = input.trie.key.clone().with_epoch(input.trie.key.epoch().saturating_add(1));
            Ok(CompactionJob {
                table: tries.table().clone(), base, part: meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
                inputs: vec![input], revoked_custody: revoked.clone(), filtered_custody: BTreeSet::new(), erasure: None, horizon: None, scoped_erases: Vec::new(),
            })
        })
        .collect()
}

fn oldest_tainted(tries: &TableTries) -> Option<Pos> {
    tries.admitted().iter().zip(tries.tainted()).filter(|(_, tainted)| *tainted).map(|(admitted, _)| *admitted).min()
}

fn merge_jobs(tries: &TableTries, base: Pos, revoked: &BTreeSet<[u8; 16]>, masked: bool, fold: Option<&FoldMeta>) -> Result<Vec<CompactionJob>> {
    let table = tries.table();
    let mut files = tries.files().iter().zip(tries.descriptors()).zip(tries.admitted().iter().zip(tries.capped_at())).zip(tries.tainted())
        .filter(|(_, tainted)| masked || !*tainted)
        .map(|(((meta, descriptor), (admitted, capped_at)), _)| CompactionInput::from_descriptor(meta, descriptor, (*admitted, *capped_at), fold))
        .collect::<Result<Vec<_>>>()?;
    files.sort_by_key(|file| file.meta.object.name);
    let mut jobs = Vec::new();
    let l0: Vec<CompactionInput> = files.iter().filter(|file| file.meta.class == FileClass::L0).cloned().collect();
    if !l0.is_empty() {
        let inputs = files.iter().filter(|file| file.meta.class == FileClass::Current && file.meta.level == 1 && file.meta.part.is_empty())
            .cloned().chain(l0).collect();
        let recency_mode = if table.stores_expiring_transaction_metadata() { RecencyMode::Preserve } else { RecencyMode::Partition };
        let inputs: Vec<CompactionInput> = inputs;
        let output = TrieKey::compacted(1, None, Vec::new(), inputs.iter().map(|input| &input.trie.key))?;
        jobs.push(CompactionJob {
            table: table.clone(), base, inputs, part: Vec::new(), output, recency_mode, revoked_custody: revoked.clone(), filtered_custody: BTreeSet::new(), erasure: None,
            horizon: None, scoped_erases: Vec::new(),
        });
        return Ok(jobs);
    }
    let mut groups: BTreeMap<(u32, Vec<u8>), Vec<&CompactionInput>> = BTreeMap::new();
    for file in files.iter().filter(|file| file.meta.class == FileClass::Current && file.meta.level >= 1) {
        groups.entry((file.meta.level, file.meta.part.clone())).or_default().push(file);
    }
    for ((level, part), group) in groups {
        if group.len() < 4 { continue; }
        let next = level.checked_add(1).ok_or_else(|| crate::invalid("Compaction level overflow"))?;
        let inputs: Vec<CompactionInput> = group.into_iter().take(4).cloned().collect();
        let output = TrieKey::compacted(i64::from(next), None, part.clone(), inputs.iter().map(|input| &input.trie.key))?;
        jobs.push(CompactionJob {
            table: table.clone(), base, inputs, part, output, recency_mode: RecencyMode::Preserve, revoked_custody: revoked.clone(), filtered_custody: BTreeSet::new(),
            erasure: None, horizon: None, scoped_erases: Vec::new(),
        });
    }
    Ok(jobs)
}

#[cfg(test)]
pub(crate) mod tests {
    use rtdb_types::kernel::{DatabaseId, ObjectRef};

    use super::*;

    /// A level-1 file admitted at position 1.
    pub(crate) fn input(seq: u64, class: FileClass, cap: Option<Timestamp>) -> CompactionInput {
        let name = ObjectName { database_id: DatabaseId([1; 32]), seq };
        let metadata = ObjectName { database_id: DatabaseId([2; 32]), seq };
        CompactionInput {
            meta: FileMeta { object: ObjectRef { name, digest: [0; 32] }, level: 1, part: Vec::new(), class },
            admitted: Pos(1),
            trie: CatalogTrie::notification(TrieKey::l0(Pos(seq)).unwrap(), 0, None).unwrap(),
            edges: [Edge { name: Name::Obj(name), digest: [0; 32] }, Edge { name: Name::Obj(metadata), digest: [0; 32] }],
            cap,
            data_digest: [0; 32],
            custody: CustodyIndex::any(),
        }
    }

    fn job(table: &str, inputs: Vec<CompactionInput>, erasure: Option<EraseMask>, horizon: Option<Timestamp>) -> CompactionJob {
        let table = TableRef::new("public", table);
        CompactionJob {
            output: TrieKey::l0(Pos(99)).unwrap(), table, base: Pos(1), inputs, part: Vec::new(), recency_mode: RecencyMode::Preserve,
            revoked_custody: BTreeSet::new(), filtered_custody: BTreeSet::new(), erasure, horizon, scoped_erases: Vec::new(),
        }
    }

    #[test]
    fn a_job_masks_only_the_revoked_custody_groups_its_inputs_may_hold() {
        let indexed = |seq, custody| CompactionInput { custody, ..input(seq, FileClass::Current, None) };
        let revoked: BTreeSet<[u8; 16]> = [[5; 16], [6; 16]].into();
        let mut narrowed = CompactionJob {
            revoked_custody: revoked.clone(),
            ..job("docs", vec![indexed(1, CustodyIndex::of([[5; 16]])), indexed(2, CustodyIndex::none())], None, None)
        };
        narrowed.narrow_custody([[6; 16], [5; 16]].into_iter());
        assert_eq!(narrowed.revoked_custody, BTreeSet::from([[5; 16]]));
        assert_eq!(narrowed.filtered_custody, BTreeSet::from([[5; 16]]), "only a masked group's revocation is filtered");
        let mut unindexed = CompactionJob {
            revoked_custody: revoked.clone(),
            ..job("docs", vec![indexed(1, CustodyIndex::none()), indexed(2, CustodyIndex::any())], None, None)
        };
        unindexed.narrow_custody(std::iter::empty());
        assert_eq!(unindexed.revoked_custody, revoked, "an input that may hold any group keeps every revoked group masked");
        assert!(unindexed.filtered_custody.is_empty(), "a group no outstanding revocation names is masked but not filtered");
    }

    #[test]
    fn a_job_filters_only_the_newest_outstanding_revocations_past_the_bound() {
        let bound = rtdb_format::CUSTODY_INDEX_GROUPS;
        let groups: Vec<[u8; 16]> = (0..=bound as u8).map(|group| [group; 16]).collect();
        let mut wide = CompactionJob { revoked_custody: groups.iter().copied().collect(), ..job("docs", vec![input(1, FileClass::Current, None)], None, None) };
        wide.narrow_custody(groups.iter().copied());
        assert_eq!(wide.filtered_custody.len(), bound);
        assert!(!wide.filtered_custody.contains(&groups[0]), "the oldest revocation past the bound is left tainted");
        assert!(wide.filtered_custody.contains(&groups[bound]));
    }

    #[test]
    fn an_indexed_tables_cap_rewrites_are_planned_after_erasures_and_before_compaction_and_an_unindexed_tables_last() {
        let mask = EraseMask::new(Pos(1), TableRef::new("public", "plain"), Vec::new(), Arc::new(NoErasures));
        let capped = Some(Timestamp(5));
        let mut jobs = vec![
            job("plain", vec![input(1, FileClass::Current, capped)], None, None),
            job("plain", (2..6).map(|seq| input(seq, FileClass::Current, None)).collect(), None, None),
            job("plain", vec![input(6, FileClass::Historical, None)], None, Some(Timestamp(9))),
            job("indexed", vec![input(7, FileClass::Historical, capped)], None, Some(Timestamp(9))),
            job("plain", vec![input(8, FileClass::Current, None)], Some(mask), None),
        ];
        let indexed = BTreeSet::from([TableRef::new("public", "indexed")]);
        jobs.sort_by_key(|job| job.rank(indexed.contains(&job.table)));
        let ranks: Vec<_> = jobs.iter().map(|job| (job.rank(indexed.contains(&job.table)), job.inputs[0].meta.object.name.seq)).collect();
        assert_eq!(ranks, [
            (JobRank::Erasure, 8), (JobRank::RestoreIndexes, 7), (JobRank::Compaction, 2), (JobRank::Horizon, 6), (JobRank::Materialize, 1),
        ], "a capped historical file under the horizon still ranks as its table's cap rewrite");
    }

    #[test]
    fn an_ordered_index_only_tables_cap_rewrite_ranks_before_compaction() {
        use rtdb_index::fold_meta::{BranchTable, FoldMetaEffect, IndexDefinition};
        let (ordered, plain) = (TableRef::new("public", "ordered"), TableRef::new("public", "plain"));
        let index = IndexDefinition { name: "by_v".into(), column: "v".into(), additional_columns: Vec::new() };
        let definition = BranchTable { indexes: BTreeMap::from([(index.name.clone(), index)]), ..BranchTable::default() };
        let meta = FoldMeta::new([1; 16]).apply(FoldMetaEffect::Define { table: ordered.clone(), definition }).unwrap()
            .apply(FoldMetaEffect::Define { table: plain.clone(), definition: BranchTable::default() }).unwrap();
        assert!(meta.declares_accelerators(&ordered) && !meta.declares_accelerators(&plain));
        let rewrite = job("ordered", vec![input(1, FileClass::Current, Some(Timestamp(5)))], None, None);
        let compaction = job("plain", (2..6).map(|seq| input(seq, FileClass::Current, None)).collect(), None, None);
        let (rewrite, compaction) = (rewrite.rank(meta.declares_accelerators(&ordered)), compaction.rank(meta.declares_accelerators(&plain)));
        assert_eq!((rewrite, compaction), (JobRank::RestoreIndexes, JobRank::Compaction));
        assert!(rewrite < compaction);
    }
}

#[cfg(test)]
mod successor_tests {
    use super::*;

    #[test]
    fn a_successor_record_with_two_outputs_is_refused() {
        let file = publication::File::default();
        assert_eq!(Replacement::of_outputs(&[file.clone(), file]).err().map(|error| error.code), Some("rtdb.maintenance/successor-split".into()));
    }
}

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};
use rtdb_format::{keys::TrieKey, log::proto::publication};
use rtdb_index::{CatalogTrie, catalog::{BoundedCatalog, TableTries}, fold_meta::FoldMeta};
use rtdb_storage::{ExpectedObject, reclaim::kernel::{Edge, Name}};
use rtdb_trie::{FileClass, FileMeta};
use rtdb_types::{Result, TableRef, Timestamp, kernel::{ObjectName, Pos}};

use crate::erase_mask::{EraseMask, ErasedSource, NoErasures};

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
    /// For a file of a fork ancestor's, read under the fork's cap: the system time above which its events are dropped
    /// as they are read, before any other merge rule.
    cap: Option<Timestamp>,
}

impl CompactionInput {
    fn from_descriptor(meta: &FileMeta, descriptor: &publication::File, admitted: Pos, fold: Option<&FoldMeta>) -> Result<Self> {
        let metadata = descriptor.metadata.as_ref()
            .ok_or_else(|| crate::invalid("A compaction input must name its metadata object"))?;
        let metadata_name: ObjectName = metadata.name.clone()
            .ok_or_else(|| crate::invalid("A compaction input's metadata has no object name"))?
            .try_into()?;
        let digest = metadata.sha256.as_deref().and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| crate::invalid("A compaction input's metadata has no complete digest"))?;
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
            cap: fold.and_then(|fold| fold.inherited_cap(admitted)),
        })
    }

    pub fn trie(&self) -> &CatalogTrie {
        &self.trie
    }

    /// What the catalog records of the data file's stored bytes: its digest and length.
    pub fn data_object(&self) -> ExpectedObject {
        ExpectedObject { sha256: self.edges[0].digest, length: u64::try_from(self.trie.data_file_size).ok() }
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
    pub table: TableRef,
    /// The catalog position the job was planned at: its `Publish` is refused if an ERASE has since landed.
    pub base: Pos,
    pub inputs: Vec<CompactionInput>,
    pub part: Vec<u8>,
    pub output: TrieKey,
    pub recency_mode: RecencyMode,
    /// The custody groups an ancestor created that the database has revoked, whose versions the merge writes as
    /// deletes, so that its own files stop holding what the ancestor still may.
    pub revoked_custody: BTreeSet<[u8; 16]>,
    /// For a job that consumes a file admitted before the table's latest erase: the erases its merge applies to such
    /// files, which its publication witnesses.
    pub erasure: Option<EraseMask>,
    /// The compaction horizon the planner passed in: the merge drops every version whose successor's system time is at
    /// or before it, and the publication records it.
    pub horizon: Option<Timestamp>,
}

impl CompactionJob {
    pub fn key(&self) -> (TableRef, TrieKey) { (self.table.clone(), self.output.clone()) }
    /// Whether this job only removes one historical file the horizon expired: the lowest priority of all.
    pub fn is_horizon_rewrite(&self) -> bool {
        self.horizon.is_some() && self.erasure.is_none() && self.inputs.len() == 1
            && self.inputs[0].meta.class == FileClass::Historical
    }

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

/// Plans over the bounded catalog, loading one table's leaf pages at a time; tainted files wait for a planner with an
/// erase source.
pub async fn available_jobs(catalog: &BoundedCatalog) -> Result<Vec<CompactionJob>> {
    available_jobs_erasing(catalog, &(Arc::new(NoErasures) as Arc<dyn ErasedSource>), None).await
}

/// [`available_jobs`], with each table's tainted files planned under the mask `erasures` reads, erasure rewrites first
/// and horizon rewrites last, and every job dropping what `horizon` makes unreachable.
pub async fn available_jobs_erasing(catalog: &BoundedCatalog, erasures: &Arc<dyn ErasedSource>, horizon: Option<Timestamp>)
    -> Result<Vec<CompactionJob>>
{
    let base = catalog.at();
    let meta = catalog.fold_meta()?;
    let revoked: BTreeSet<[u8; 16]> = meta.as_ref().map(|meta| meta.revoked_inherited_custody().collect()).unwrap_or_default();
    let revocations: BTreeSet<Pos> = meta.as_ref().map(|meta| meta.inherited_revocations().map(|(_, at)| at).collect()).unwrap_or_default();
    let mut jobs = Vec::new();
    for table in catalog.tables() {
        let tries = catalog.tries(table).await?;
        let mask = match (tries.last_erase(), oldest_tainted(&tries)) {
            (Some(witness), Some(since)) => match erasures.erases(table, since, witness).await? {
                Some(erases) => EraseMask::from_window(since, witness, table.clone(), erases, Arc::clone(erasures), &revocations)?,
                None => None,
            },
            _ => None,
        };
        jobs.extend(table_jobs(&tries, base, &revoked, mask.as_ref(), horizon, meta.as_ref())?);
    }
    jobs.sort_by_key(|job| (job.erasure.is_none(), job.is_horizon_rewrite()));
    Ok(jobs)
}

/// Whether any current file is still a fork ancestor's read under a cap at or below `at`: until none is, the fork
/// has not materialized its capped image.
pub async fn capped_files_remain(catalog: &BoundedCatalog, at: u64) -> Result<bool> {
    let Some(fold) = catalog.fold_meta()? else { return Ok(false) };
    if !fold.fork_caps().iter().any(|cap| cap.at <= at) { return Ok(false); }
    for table in catalog.tables() {
        let tries = catalog.tries(table).await?;
        if tries.admitted().iter().any(|admitted| admitted.0 <= at) { return Ok(true); }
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
/// Under a `horizon`, every job drops what it makes unreachable, and an untainted historical file whose whole recency
/// partition ends at or before it, which no other job takes, is rewritten alone to nothing, at most
/// [`HORIZON_REWRITES_PER_PLAN`] of them.
/// A file `fold` caps as a fork ancestor's is read under its cap by whichever job takes it, and one above level 0 that
/// no other job takes is rewritten alone the same way, at most [`FORK_CAP_REWRITES_PER_PLAN`] of them, so that the
/// fork's capped image materializes.
pub fn table_jobs(
    tries: &TableTries, base: Pos, revoked: &BTreeSet<[u8; 16]>, mask: Option<&EraseMask>, horizon: Option<Timestamp>,
    fold: Option<&FoldMeta>,
) -> Result<Vec<CompactionJob>> {
    let horizon = horizon.filter(|_| horizon_applies(tries.table()));
    let mut jobs = masked_jobs(tries, base, revoked, mask, fold)?;
    for job in &mut jobs {
        job.horizon = horizon;
    }
    let Some(horizon) = horizon else { return Ok(jobs) };
    let taken: BTreeSet<ObjectName> = jobs.iter().flat_map(CompactionJob::names).collect();
    let expired = tries.files().iter().zip(tries.descriptors()).zip(tries.admitted()).zip(tries.tainted())
        .filter(|(((meta, _), _), tainted)| !*tainted && meta.class == FileClass::Historical && !taken.contains(&meta.object.name));
    let mut rewrites = 0;
    for (((meta, descriptor), admitted), _) in expired {
        if rewrites == HORIZON_REWRITES_PER_PLAN { break; }
        let input = CompactionInput::from_descriptor(meta, descriptor, *admitted, fold)?;
        let ceiling = input.trie.key.recency().and_then(crate::merge::partition_ceiling);
        if ceiling.is_none_or(|ceiling| ceiling > horizon) { continue; }
        let output = input.trie.key.clone().with_epoch(input.trie.key.epoch().saturating_add(1));
        jobs.push(CompactionJob {
            table: tries.table().clone(), base, part: meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
            inputs: vec![input], revoked_custody: revoked.clone(), erasure: None, horizon: Some(horizon),
        });
        rewrites += 1;
    }
    Ok(jobs)
}

/// The most expired historical files of one table that horizon rewrites take alone per plan.
pub const HORIZON_REWRITES_PER_PLAN: usize = 16;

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
    jobs.extend(cap_rewrites(tries, base, revoked, &jobs, &tainted, mask.is_some(), fold)?);
    let Some(mask) = mask else { return Ok(jobs) };
    for job in &mut jobs {
        if job.names().any(|name| tainted.contains(&name)) { job.erasure = Some(mask.clone()); }
    }
    let taken: BTreeSet<ObjectName> = jobs.iter().flat_map(CompactionJob::names).collect();
    let alone = tries.files().iter().zip(tries.descriptors()).zip(tries.admitted())
        .filter(|((meta, _), _)| tainted.contains(&meta.object.name) && meta.level >= 1 && !taken.contains(&meta.object.name))
        .take(ERASURE_REWRITES_PER_PLAN);
    for ((meta, descriptor), admitted) in alone {
        let input = CompactionInput::from_descriptor(meta, descriptor, *admitted, fold)?;
        let output = input.trie.key.clone().with_epoch(input.trie.key.epoch().saturating_add(1));
        jobs.push(CompactionJob {
            table: tries.table().clone(), base, part: meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
            inputs: vec![input], revoked_custody: revoked.clone(), erasure: Some(mask.clone()), horizon: None,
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
    masked: bool, fold: Option<&FoldMeta>,
) -> Result<Vec<CompactionJob>> {
    let Some(fold) = fold.filter(|fold| !fold.fork_caps().is_empty()) else { return Ok(Vec::new()) };
    let taken: BTreeSet<ObjectName> = jobs.iter().flat_map(CompactionJob::names).collect();
    tries.files().iter().zip(tries.descriptors()).zip(tries.admitted())
        .filter(|((meta, _), admitted)| {
            meta.level >= 1 && !taken.contains(&meta.object.name) && fold.inherited_cap(**admitted).is_some()
                && !(masked && tainted.contains(&meta.object.name))
        })
        .take(FORK_CAP_REWRITES_PER_PLAN)
        .map(|((meta, descriptor), admitted)| {
            let input = CompactionInput::from_descriptor(meta, descriptor, *admitted, Some(fold))?;
            let output = input.trie.key.clone().with_epoch(input.trie.key.epoch().saturating_add(1));
            Ok(CompactionJob {
                table: tries.table().clone(), base, part: meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
                inputs: vec![input], revoked_custody: revoked.clone(), erasure: None, horizon: None,
            })
        })
        .collect()
}

fn oldest_tainted(tries: &TableTries) -> Option<Pos> {
    tries.admitted().iter().zip(tries.tainted()).filter(|(_, tainted)| *tainted).map(|(admitted, _)| *admitted).min()
}

fn merge_jobs(tries: &TableTries, base: Pos, revoked: &BTreeSet<[u8; 16]>, masked: bool, fold: Option<&FoldMeta>) -> Result<Vec<CompactionJob>> {
    let table = tries.table();
    let mut files = tries.files().iter().zip(tries.descriptors()).zip(tries.admitted()).zip(tries.tainted())
        .filter(|(_, tainted)| masked || !*tainted)
        .map(|(((meta, descriptor), admitted), _)| CompactionInput::from_descriptor(meta, descriptor, *admitted, fold))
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
            table: table.clone(), base, inputs, part: Vec::new(), output, recency_mode, revoked_custody: revoked.clone(), erasure: None,
            horizon: None,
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
            table: table.clone(), base, inputs, part, output, recency_mode: RecencyMode::Preserve, revoked_custody: revoked.clone(),
            erasure: None, horizon: None,
        });
    }
    Ok(jobs)
}

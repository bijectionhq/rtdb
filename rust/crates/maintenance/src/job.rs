use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};
use rtdb_format::{keys::TrieKey, log::proto::publication};
use rtdb_index::{CatalogTrie, catalog::{BoundedCatalog, TableTries}};
use rtdb_storage::reclaim::kernel::{Edge, Name};
use rtdb_trie::{FileClass, FileMeta};
use rtdb_types::{Iid, Result, TableRef, kernel::{ObjectName, Pos}};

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
}

impl CompactionInput {
    fn from_descriptor(meta: &FileMeta, descriptor: &publication::File, admitted: Pos) -> Result<Self> {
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
        })
    }

    pub fn trie(&self) -> &CatalogTrie {
        &self.trie
    }

    pub fn admitted(&self) -> Pos {
        self.admitted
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
}

/// The subjects each erase of one table removed, from the first erase after the oldest tainted input through the
/// table's latest erase, the witness.
#[derive(Clone, Debug, PartialEq)]
pub struct EraseMask {
    witness: Pos,
    erases: Arc<Vec<(Pos, BTreeSet<Iid>)>>,
}

impl EraseMask {
    pub fn new(witness: Pos, erases: Vec<(Pos, BTreeSet<Iid>)>) -> Self {
        Self { witness, erases: Arc::new(erases) }
    }

    pub fn witness(&self) -> Pos { self.witness }

    /// Whether an erase after a file admitted at `admitted` removed `iid`, so that the file's events of it are dropped.
    /// An erase is entity-wide, and every event of such a file predates it.
    pub fn masks(&self, admitted: Pos, iid: Iid) -> bool {
        self.erases.iter().any(|(at, iids)| *at > admitted && iids.contains(&iid))
    }
}

/// The ordered erase source: the subjects of `table` each erase in `(since, through]` removed, by erase position.
/// `None` when they cannot all be read within the bound, and the table's tainted files then wait.
#[async_trait::async_trait]
pub trait ErasedSource: Send + Sync {
    async fn erased(&self, table: &TableRef, since: Pos, through: Pos) -> Result<Option<Vec<(Pos, BTreeSet<Iid>)>>>;
}

/// A source with no erases to offer: tainted files are left to a planner that has one.
pub struct NoErasures;

#[async_trait::async_trait]
impl ErasedSource for NoErasures {
    async fn erased(&self, _: &TableRef, _: Pos, _: Pos) -> Result<Option<Vec<(Pos, BTreeSet<Iid>)>>> { Ok(None) }
}

impl CompactionJob {
    pub fn key(&self) -> (TableRef, TrieKey) { (self.table.clone(), self.output.clone()) }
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
    available_jobs_erasing(catalog, &NoErasures).await
}

/// [`available_jobs`], with each table's tainted files planned under the mask `erasures` reads, erasure rewrites first.
pub async fn available_jobs_erasing(catalog: &BoundedCatalog, erasures: &dyn ErasedSource) -> Result<Vec<CompactionJob>> {
    let base = catalog.at();
    let revoked: BTreeSet<[u8; 16]> = catalog.fold_meta()?.map(|meta| meta.revoked_inherited_custody().collect()).unwrap_or_default();
    let mut jobs = Vec::new();
    for table in catalog.tables() {
        let tries = catalog.tries(table).await?;
        let mask = match (tries.last_erase(), oldest_tainted(&tries)) {
            (Some(witness), Some(since)) => erasures.erased(table, since, witness).await?.map(|erases| EraseMask::new(witness, erases)),
            _ => None,
        };
        jobs.extend(table_jobs(&tries, base, &revoked, mask.as_ref())?);
    }
    jobs.sort_by_key(|job| job.erasure.is_none());
    Ok(jobs)
}

/// Every level-0 file rolls up with the table's root level-1 file into a new level-1 file; four current files of one
/// partition at one level split into the next level under that partition.
/// Files are taken in name order, which is the order their producer wrote them.
/// A file admitted before the table's latest erase is tainted: without `mask` no job takes it. With it, a job that
/// takes one applies the mask and witnesses the erase, and a tainted file above level 0 that no other job takes is
/// rewritten alone at its own level and partition under the next epoch of its trie key, at most
/// [`ERASURE_REWRITES_PER_PLAN`] of them.
pub fn table_jobs(tries: &TableTries, base: Pos, revoked: &BTreeSet<[u8; 16]>, mask: Option<&EraseMask>) -> Result<Vec<CompactionJob>> {
    let tainted: BTreeSet<ObjectName> = tries.files().iter().zip(tries.tainted())
        .filter(|(_, tainted)| *tainted).map(|(meta, _)| meta.object.name).collect();
    let mut jobs = merge_jobs(tries, base, revoked, mask.is_some())?;
    let Some(mask) = mask else { return Ok(jobs) };
    for job in &mut jobs {
        if job.names().any(|name| tainted.contains(&name)) { job.erasure = Some(mask.clone()); }
    }
    let taken: BTreeSet<ObjectName> = jobs.iter().flat_map(CompactionJob::names).collect();
    let alone = tries.files().iter().zip(tries.descriptors()).zip(tries.admitted())
        .filter(|((meta, _), _)| tainted.contains(&meta.object.name) && meta.level >= 1 && !taken.contains(&meta.object.name))
        .take(ERASURE_REWRITES_PER_PLAN);
    for ((meta, descriptor), admitted) in alone {
        let input = CompactionInput::from_descriptor(meta, descriptor, *admitted)?;
        let output = input.trie.key.clone().with_epoch(input.trie.key.epoch().saturating_add(1));
        jobs.push(CompactionJob {
            table: tries.table().clone(), base, part: meta.part.clone(), output, recency_mode: RecencyMode::Preserve,
            inputs: vec![input], revoked_custody: revoked.clone(), erasure: Some(mask.clone()),
        });
    }
    Ok(jobs)
}

/// The most tainted files of one table that erasure rewrites take alone per plan, which paces an erasure's rewrite.
pub const ERASURE_REWRITES_PER_PLAN: usize = 16;

fn oldest_tainted(tries: &TableTries) -> Option<Pos> {
    tries.admitted().iter().zip(tries.tainted()).filter(|(_, tainted)| *tainted).map(|(admitted, _)| *admitted).min()
}

fn merge_jobs(tries: &TableTries, base: Pos, revoked: &BTreeSet<[u8; 16]>, masked: bool) -> Result<Vec<CompactionJob>> {
    let table = tries.table();
    let mut files = tries.files().iter().zip(tries.descriptors()).zip(tries.admitted()).zip(tries.tainted())
        .filter(|(_, tainted)| masked || !*tainted)
        .map(|(((meta, descriptor), admitted), _)| CompactionInput::from_descriptor(meta, descriptor, *admitted))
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
            erasure: None,
        });
    }
    Ok(jobs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mask_drops_a_subject_only_from_files_admitted_before_the_erase_that_removed_it() {
        let mask = EraseMask::new(Pos(9), vec![(Pos(5), [Iid([1; 16])].into()), (Pos(9), [Iid([2; 16])].into())]);
        assert!(mask.masks(Pos(4), Iid([1; 16])));
        assert!(!mask.masks(Pos(6), Iid([1; 16])), "a file admitted after the erase may hold the subject written again");
        assert!(mask.masks(Pos(6), Iid([2; 16])));
        assert!(!mask.masks(Pos(4), Iid([3; 16])));
        assert_eq!(mask.witness(), Pos(9));
    }
}

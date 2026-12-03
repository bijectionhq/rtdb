use std::collections::BTreeMap;
use rtdb_format::{keys::TrieKey, log::proto::publication};
use rtdb_index::{CatalogTrie, catalog::{BoundedCatalog, TableTries}};
use rtdb_storage::reclaim::kernel::{Edge, Name};
use rtdb_trie::{FileClass, FileMeta};
use rtdb_types::{Result, TableRef, kernel::{ObjectName, Pos}};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecencyMode { Partition, Preserve }

/// One live file a job merges: the catalog's view of it, and the entry its objects are read through.
#[derive(Clone, Debug, PartialEq)]
pub struct CompactionInput {
    meta: FileMeta,
    trie: CatalogTrie,
    edges: [Edge; 2],
}

impl CompactionInput {
    fn from_descriptor(meta: &FileMeta, descriptor: &publication::File) -> Result<Self> {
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

/// Plans over the bounded catalog, loading one table's leaf pages at a time.
pub async fn available_jobs(catalog: &BoundedCatalog) -> Result<Vec<CompactionJob>> {
    let base = catalog.at();
    let mut jobs = Vec::new();
    for table in catalog.tables() {
        let tries = catalog.tries(table).await?;
        jobs.extend(table_jobs(&tries, base)?);
    }
    Ok(jobs)
}

/// The most files of one table that taint rewrites take per plan, which paces an erasure's rewrite.
pub const TAINT_REWRITES_PER_PLAN: usize = 16;

/// Every level-0 file rolls up with the table's root level-1 file into a new level-1 file; four current files of one
/// partition at one level split into the next level under that partition.
/// Files are taken in name order, which is the order their producer wrote them.
/// A file above level 0 that may hold rows the table's last erase removed, and that no other job takes, is rewritten
/// alone at its own level and partition, under the next epoch of its trie key: the merge drops the erased rows rather
/// than copying them (DEC-E8).
pub fn table_jobs(tries: &TableTries, base: Pos) -> Result<Vec<CompactionJob>> {
    let mut jobs = merge_jobs(tries, base)?;
    let taken: std::collections::BTreeSet<ObjectName> = jobs.iter().flat_map(CompactionJob::names).collect();
    let tainted = tries.files().iter().zip(tries.descriptors()).zip(tries.tainted())
        .filter(|((meta, _), tainted)| *tainted && meta.level >= 1 && !taken.contains(&meta.object.name))
        .take(TAINT_REWRITES_PER_PLAN);
    for ((meta, descriptor), _) in tainted {
        let input = CompactionInput::from_descriptor(meta, descriptor)?;
        let output = input.trie.key.clone().with_epoch(input.trie.key.epoch().saturating_add(1));
        jobs.push(CompactionJob {
            table: tries.table().clone(), base, part: meta.part.clone(), output, recency_mode: RecencyMode::Preserve, inputs: vec![input],
        });
    }
    Ok(jobs)
}

fn merge_jobs(tries: &TableTries, base: Pos) -> Result<Vec<CompactionJob>> {
    let table = tries.table();
    let mut files = tries.files().iter().zip(tries.descriptors())
        .map(|(meta, descriptor)| CompactionInput::from_descriptor(meta, descriptor))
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
        jobs.push(CompactionJob { table: table.clone(), base, inputs, part: Vec::new(), output, recency_mode });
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
        jobs.push(CompactionJob { table: table.clone(), base, inputs, part, output, recency_mode: RecencyMode::Preserve });
    }
    Ok(jobs)
}

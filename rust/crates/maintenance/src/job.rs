use std::collections::BTreeMap;
use rtdb_format::keys::TrieKey;
use rtdb_index::{CatalogTrie, catalog::{BoundedCatalog, TableTries}};
use rtdb_trie::metadata::{FileClass, FileMeta};
use rtdb_types::{BlockIndex, Result, TableRef, kernel::{ObjectName, Pos}};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecencyMode { Partition, Preserve }

/// One live file a job merges: the catalog's view of it, and the entry its objects are read through.
#[derive(Clone, Debug, PartialEq)]
pub struct CompactionInput {
    pub meta: FileMeta,
    pub trie: CatalogTrie,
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

/// Every level-0 file rolls up with the table's root level-1 file into a new level-1 file; four current files of one
/// partition at one level split into the next level under that partition.
/// Files are taken in name order, which is the order their producer wrote them.
pub fn table_jobs(tries: &TableTries, base: Pos) -> Result<Vec<CompactionJob>> {
    let table = tries.table();
    let block = BlockIndex(i64::try_from(base.0).map_err(|_| crate::invalid("The catalog position exceeds a trie key"))?);
    let mut files = tries.files().iter().zip(tries.descriptors())
        .map(|(meta, descriptor)| Ok(CompactionInput { meta: meta.clone(), trie: CatalogTrie::published(descriptor)? }))
        .collect::<Result<Vec<_>>>()?;
    files.sort_by_key(|file| file.meta.object.name);
    let mut jobs = Vec::new();
    let l0: Vec<CompactionInput> = files.iter().filter(|file| file.meta.class == FileClass::L0).cloned().collect();
    if !l0.is_empty() {
        let inputs = files.iter().filter(|file| file.meta.class == FileClass::Current && file.meta.level == 1 && file.meta.part.is_empty())
            .cloned().chain(l0).collect();
        let recency_mode = if table.stores_expiring_transaction_metadata() { RecencyMode::Preserve } else { RecencyMode::Partition };
        jobs.push(CompactionJob { table: table.clone(), base, inputs, part: Vec::new(), output: TrieKey::new(1, None, Vec::new(), block)?, recency_mode });
        return Ok(jobs);
    }
    let mut groups: BTreeMap<(u32, Vec<u8>), Vec<&CompactionInput>> = BTreeMap::new();
    for file in files.iter().filter(|file| file.meta.class == FileClass::Current && file.meta.level >= 1) {
        groups.entry((file.meta.level, file.meta.part.clone())).or_default().push(file);
    }
    for ((level, part), group) in groups {
        if group.len() < 4 { continue; }
        let next = level.checked_add(1).ok_or_else(|| crate::invalid("Compaction level overflow"))?;
        jobs.push(CompactionJob { table: table.clone(), base, inputs: group.into_iter().take(4).cloned().collect(), part: part.clone(),
            output: TrieKey::new(i64::from(next), None, part, block)?, recency_mode: RecencyMode::Preserve });
    }
    Ok(jobs)
}

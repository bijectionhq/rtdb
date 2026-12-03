use std::collections::BTreeMap;
use rtdb_format::keys::TrieKey;
use rtdb_index::catalog::{BoundedCatalog, TableTries};
use rtdb_trie::metadata::{FileClass, FileMeta};
use rtdb_types::{BlockIndex, Result, TableRef, kernel::{ObjectName, Pos}};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecencyMode { Partition, Preserve }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionJob {
    pub table: TableRef,
    /// The catalog position the job was planned at: its `Publish` is refused if an ERASE has since landed.
    pub base: Pos,
    pub inputs: Vec<FileMeta>,
    pub part: Vec<u8>,
    pub output: TrieKey,
    pub recency_mode: RecencyMode,
}

impl CompactionJob {
    pub fn key(&self) -> (TableRef, TrieKey) { (self.table.clone(), self.output.clone()) }
    /// The names the job's `Publish` retires.
    pub fn names(&self) -> impl Iterator<Item = ObjectName> + '_ { self.inputs.iter().map(|input| input.object.name) }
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
    let mut files: Vec<&FileMeta> = tries.files().iter().collect();
    files.sort_by_key(|file| file.object.name);
    let mut jobs = Vec::new();
    let l0: Vec<FileMeta> = files.iter().filter(|file| file.class == FileClass::L0).map(|file| (*file).clone()).collect();
    if !l0.is_empty() {
        let inputs = files.iter().filter(|file| file.class == FileClass::Current && file.level == 1 && file.part.is_empty())
            .map(|file| (*file).clone()).chain(l0).collect();
        let recency_mode = if table.stores_expiring_transaction_metadata() { RecencyMode::Preserve } else { RecencyMode::Partition };
        jobs.push(CompactionJob { table: table.clone(), base, inputs, part: Vec::new(), output: TrieKey::new(1, None, Vec::new(), block)?, recency_mode });
        return Ok(jobs);
    }
    let mut groups: BTreeMap<(u32, Vec<u8>), Vec<&FileMeta>> = BTreeMap::new();
    for file in files.iter().filter(|file| file.class == FileClass::Current && file.level >= 1) {
        groups.entry((file.level, file.part.clone())).or_default().push(file);
    }
    for ((level, part), group) in groups {
        if group.len() < 4 { continue; }
        let next = level.checked_add(1).ok_or_else(|| crate::invalid("Compaction level overflow"))?;
        jobs.push(CompactionJob { table: table.clone(), base, inputs: group.into_iter().take(4).cloned().collect(), part: part.clone(),
            output: TrieKey::new(i64::from(next), None, part, block)?, recency_mode: RecencyMode::Preserve });
    }
    Ok(jobs)
}

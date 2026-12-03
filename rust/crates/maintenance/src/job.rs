use std::collections::BTreeMap;
use rtdb_format::keys::TrieKey;
use rtdb_index::{CatalogTrie, Shard, TableTries, catalog::BoundedCatalog};
use rtdb_types::{Result, TableRef, kernel::{ObjectName, Pos}};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecencyMode { Partition, Preserve }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionJob {
    pub table: TableRef,
    /// The catalog position the job was planned at: its `Publish` is refused if an ERASE has since landed.
    pub base: Pos,
    pub inputs: Vec<TrieKey>,
    /// The inputs' object names, in the order of `inputs`, as the `Publish` retires them.
    pub names: Vec<ObjectName>,
    pub part: Vec<u8>,
    pub output: TrieKey,
    pub recency_mode: RecencyMode,
}

impl CompactionJob {
    pub fn key(&self) -> (TableRef, TrieKey) { (self.table.clone(), self.output.clone()) }
}

/// Plans over the bounded catalog, loading one table's leaf pages at a time.
pub async fn available_jobs(catalog: &BoundedCatalog) -> Result<Vec<CompactionJob>> {
    let base = catalog.position();
    let mut jobs = Vec::new();
    for table in catalog.tables() {
        let tries = catalog.tries(table).await?;
        jobs.extend(table_jobs(table, &tries, base)?);
    }
    Ok(jobs)
}

fn table_jobs(table: &TableRef, catalog: &TableTries, base: Pos) -> Result<Vec<CompactionJob>> {
    let mut jobs = Vec::new();
    let target = catalog.file_size_target();
    let epoch = catalog.naming_epoch();
    let name = |key: &TrieKey| catalog.name_of(key).ok_or_else(|| crate::invalid("A live trie has no object name"));
    let names = |keys: &[TrieKey]| keys.iter().map(name).collect::<Result<Vec<_>>>();
    {
        let current = catalog.current_tries();
        if table.stores_expiring_transaction_metadata() {
            // Include older receipt puts even when the erase arrived long after their first compaction.
            if let Some(block) = current.iter().filter(|trie| trie.key.level() == 0)
                .map(|trie| trie.key.block_index()).min()
            {
                let inputs = current.iter().filter(|trie| trie.key.block_index() <= block)
                    .map(|trie| trie.key.clone()).collect();
                jobs.push(CompactionJob { table: table.clone(), base, names: names(&inputs)?, inputs, part: Vec::new(),
                    output: TrieKey::new(1, None, Vec::new(), block)?.with_epoch(epoch), recency_mode: RecencyMode::Preserve });
            }
            return Ok(jobs);
        }
        let mut shards: BTreeMap<Shard, Vec<&CatalogTrie>> = BTreeMap::new();
        for trie in current { shards.entry(Shard::of(&trie.key)).or_default().push(trie); }
        for tries in shards.values_mut() { tries.sort_by_key(|trie| trie.key.block_index()); }
        let root = |level, recency| Shard { level, recency, part: Vec::new() };
        if let Some(l0) = shards.get(&root(0, None)).and_then(|tries| tries.first()) {
            let mut inputs = Vec::new();
            if let Some(partial) = shards.get(&root(1, None)).and_then(|tries| tries.last()).filter(|trie| trie.data_file_size < target) {
                inputs.push(partial.key.clone());
            }
            inputs.push(l0.key.clone());
            jobs.push(CompactionJob { table: table.clone(), base, names: names(&inputs)?, inputs, part: Vec::new(),
                output: TrieKey::new(1, None, Vec::new(), l0.key.block_index())?.with_epoch(epoch), recency_mode: RecencyMode::Partition });
        }
        for (shard, l1h) in &shards {
            if shard.level != 1 || shard.recency.is_none() { continue; }
            let partial = shards.get(&root(2, shard.recency)).and_then(|tries| tries.last()).filter(|trie| trie.data_file_size < target);
            let mut inputs: Vec<&CatalogTrie> = partial.into_iter().copied().collect();
            let mut size = inputs.iter().map(|trie| trie.data_file_size).sum::<i64>();
            for trie in l1h {
                inputs.push(trie);
                size = size.checked_add(trie.data_file_size).ok_or_else(|| crate::invalid("Compaction input size overflow"))?;
                if inputs.len() == 4 || size >= target {
                    let keys: Vec<TrieKey> = inputs.iter().map(|trie| trie.key.clone()).collect();
                    jobs.push(CompactionJob { table: table.clone(), base, names: names(&keys)?, inputs: keys, part: Vec::new(),
                        output: TrieKey::new(2, shard.recency, Vec::new(), trie.key.block_index())?.with_epoch(epoch), recency_mode: RecencyMode::Preserve });
                    break;
                }
            }
        }
        for (shard, tries) in &shards {
            if shard.level == 0 || (shard.level == 1 && shard.recency.is_some()) { continue; }
            let candidates: Vec<_> = tries.iter().copied().filter(|trie| {
                !(shard.level == 1 || (shard.level == 2 && shard.recency.is_some())) || trie.data_file_size >= target
            }).collect();
            if candidates.len() < 4 { continue; }
            let next_level = shard.level.checked_add(1).ok_or_else(|| crate::invalid("Compaction level overflow"))?;
            for bucket in 0..4 {
                let mut part = shard.part.clone();
                part.push(bucket);
                let output_shard = Shard { level: next_level, recency: shard.recency, part: part.clone() };
                let floor = catalog.max_block_index(&output_shard);
                let inputs: Vec<_> = candidates.iter().copied().filter(|trie| trie.key.block_index() > floor).take(4).collect();
                if inputs.len() == 4 {
                    let keys: Vec<TrieKey> = inputs.iter().map(|trie| trie.key.clone()).collect();
                    jobs.push(CompactionJob { table: table.clone(), base, names: names(&keys)?, inputs: keys,
                        output: TrieKey::new(next_level, shard.recency, part.clone(), inputs[3].key.block_index())?.with_epoch(epoch),
                        part, recency_mode: RecencyMode::Preserve });
                }
            }
        }
    }
    Ok(jobs)
}

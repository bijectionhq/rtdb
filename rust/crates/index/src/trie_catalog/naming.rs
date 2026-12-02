use std::sync::Arc;

use rtdb_types::{BlockIndex, Result, Timestamp};

use super::{TrieCatalog, TrieState, invalid};

#[path = "../replayed_reset_epochs.rs"]
mod reset_epochs;

impl TrieCatalog {
    /// The epoch compaction outputs planned from this catalog are named in.
    pub fn naming_epoch(&self) -> u64 {
        self.naming_epoch
    }
    pub fn with_naming_epoch(self, naming_epoch: u64) -> Self {
        Self {
            naming_epoch,
            ..self
        }
    }

    /// Selects new physical names for the recovered compacted pairs and keeps the original L0 identities needed by ordered replay.
    pub fn reset_from_primary(
        &self,
        mut primary: Self,
        block: BlockIndex,
        as_of: Timestamp,
    ) -> Result<(Self, u64)> {
        let files_epoch = reset_epochs::recovery_file_epoch(block.0)
            .ok_or_else(|| invalid("Recovery file epoch exhausted"))?;
        primary.naming_epoch = reset_epochs::next_compaction_epoch(self.naming_epoch)
            .ok_or_else(|| invalid("Naming epoch exhausted"))?;
        let table_names: Vec<_> = primary.tables.keys().cloned().collect();
        for table in table_names {
            let table = Arc::make_mut(&mut primary.tables[&table]);
            for (shard, value) in &mut table.shards {
                let blocks: Vec<_> = value.tries.keys().copied().collect();
                for block in blocks {
                    let trie = &mut value.tries[&block];
                    if matches!(trie.state, TrieState::Garbage { .. }) {
                        return Err(invalid("Primary recovery contains a garbage trie"));
                    }
                    if shard.level > 0 {
                        trie.key = trie.key.clone().with_epoch(files_epoch);
                        trie.published_files = None;
                    }
                    trie.artefacts.clear();
                }
            }
        }
        for (table, old) in &self.tables {
            let table = primary.table_or_default(table.clone());
            table.search = Arc::clone(&old.search);
            if let Some(retired) = old.retired {
                table.retire(retired);
            }
            table.directory = Arc::clone(&old.directory);
            for (shard, old) in old.shards.iter().filter(|(shard, _)| shard.level == 0) {
                let new = table.shards.entry(shard.clone()).or_default();
                new.max_block_index = new.max_block_index.max(old.max_block_index);
                for (block, previous) in &old.tries {
                    new.tries.entry(*block).or_insert_with(|| {
                        let mut source = previous.clone();
                        source.garbage(as_of);
                        source
                    });
                }
            }
        }
        Ok((primary, files_epoch))
    }
}

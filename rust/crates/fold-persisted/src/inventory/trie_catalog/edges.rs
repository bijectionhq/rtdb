use rtdb_value::{id::TableRef, timestamp::Timestamp};

use super::{CatalogTrie, TrieCatalog, TrieState};

impl TrieCatalog {
    pub fn garbage_tries(&self, table: &TableRef, as_of: Timestamp) -> Vec<&CatalogTrie> {
        self.all_tries(table)
            .into_iter()
            .filter(|trie| {
                trie.key.level() != 0
                    && matches!(trie.state, TrieState::Garbage { as_of: time } if time <= as_of)
            })
            .collect()
    }
}

use rtdb_types::{Anomaly, TableRef};
use std::time::Duration;

pub trait CollectionObserver: Send + Sync {
    fn table_failed(&self, table: Option<&TableRef>, error: &Anomaly);
    /// The time taken to delete one collected object, as XTDB's `xtdb.gc.tries.delete.timer`.
    fn trie_deleted(&self, _elapsed: Duration) {}
}

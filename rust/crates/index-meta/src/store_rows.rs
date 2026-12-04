use rtdb_format::data::StoredEvent;
use rtdb_types::{EntityId, Iid, Result, TableIids, TableRef};

#[path = "../../fold/src/store_rows/effect_key.rs"]
mod effect_key;

pub use effect_key::{STORE_RELATION, STORE_SCHEMA};

pub fn store_table() -> TableRef { TableRef::new(STORE_SCHEMA, STORE_RELATION) }

/// The store's key index: one `_id`-keyed nomination each time a key becomes live, much smaller than the key's row in
/// [`store_table`].
/// A nomination is stored under its key's keyed iid, so key order lives only inside the index's sealed pages: a range
/// read visits every nomination, keeps the keys of its range in key order and point-reads each from [`store_table`].
pub fn store_keys_table() -> TableRef { TableRef::new(STORE_SCHEMA, "keys") }

/// A key's iid in [`store_keys_table`]: the keyed iid of its row in [`store_table`], under `iids`, that table's, so an
/// erase of the row names its nomination by the same iid. It reveals neither the key's bytes nor its place in key order.
/// It is not the iid the nomination's own `_id` derives, which the captured read refuses to give.
pub fn store_key_iid(iids: &TableIids, key: &[u8]) -> Iid { iids.of(&EntityId::Binary(key.to_vec())) }

pub fn store_key<'a>(table: &TableRef, id: &'a EntityId) -> Option<&'a [u8]> {
    let key = match id {
        EntityId::Binary(key) => Some(key.as_slice()),
        _ => None,
    };
    effect_key::select(&table.schema, &table.table, key)
}

/// The rows a store request reads, prefetched before it is resolved.
pub trait StoreReads {
    /// Every event of the entity `iid` in `table`, newest first.
    fn point(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]>;
    /// Every key in `[lo, hi)` of `table` with its events newest first, ascending by key; an empty `hi` is unbounded.
    fn range(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]>;
}

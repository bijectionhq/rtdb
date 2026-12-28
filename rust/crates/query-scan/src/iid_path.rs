use rtdb_catalog::CatalogTrie;
use rtdb_format::{metadata::iid_path::path_range, page_ids::within_both};
use rtdb_storage_encoding::id::Iid;
use rtdb_value::error::Result;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod iid_path_step;

/// The `iid`s a file may hold: its partition's range, narrowed to the prefixes its summary records.
pub fn file_iid_range(trie: &CatalogTrie) -> Result<(Iid, Iid)> {
    let partition = path_range(trie.key.part())?;
    let recorded = iid_path_step::recorded_or(trie.iids.map(|prefixes| prefixes.bounds()), partition);
    Ok(within_both(partition, recorded))
}

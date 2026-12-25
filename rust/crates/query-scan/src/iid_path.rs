use rtdb_catalog::CatalogTrie;
use rtdb_format::{metadata::iid_path::path_range, page_ids::within_both};
use rtdb_value::{id::Iid, error::Result};

/// The `iid`s a file may hold: its partition's range, narrowed to the prefixes its summary records.
pub fn file_iid_range(trie: &CatalogTrie) -> Result<(Iid, Iid)> {
    let partition = path_range(trie.key.part())?;
    Ok(match trie.iids {
        Some(prefixes) => within_both(partition, prefixes.bounds()),
        None => partition,
    })
}

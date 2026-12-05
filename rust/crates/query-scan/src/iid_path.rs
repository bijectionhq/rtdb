use rtdb_fold_persisted::inventory::CatalogTrie;
use rtdb_format::metadata::iid_path::path_range;
use rtdb_value::{id::Iid, error::Result};

/// The `iid`s a file may hold: its partition's range, narrowed to the prefixes its summary records.
pub fn file_iid_range(trie: &CatalogTrie) -> Result<(Iid, Iid)> {
    let (lower, upper) = path_range(trie.key.part())?;
    let Some(prefixes) = trie.iids else { return Ok((lower, upper)) };
    let (first, last) = prefixes.bounds();
    Ok((lower.max(first), upper.min(last)))
}

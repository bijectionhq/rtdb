use rtdb_fold::inventory::CatalogTrie;
use rtdb_types::{Anomaly, Iid, Result};

use crate::source::invalid;

fn invalid_iid_path() -> Anomaly { invalid("iid-path", "Trie path exceeds 64 base-four buckets") }
/// The `iid`s a file may hold: its partition's range, narrowed to the prefixes its summary records.
pub fn file_iid_range(trie: &CatalogTrie) -> Result<(Iid, Iid)> {
    let (lower, upper) = path_range(trie.key.part())?;
    let Some(prefixes) = trie.iids else { return Ok((lower, upper)) };
    let (first, last) = prefixes.bounds();
    Ok((lower.max(first), upper.min(last)))
}

pub fn path_range(path: &[u8]) -> Result<(Iid, Iid)> {
    if path.len() > MAX_IID_DEPTH || path.iter().any(|bucket| *bucket > 3) { return Err(invalid_iid_path()); }
    let mut lower = [0u8; 16];
    let mut upper = [u8::MAX; 16];
    for (depth, bucket) in path.iter().enumerate() {
        let shift = 6 - 2 * (depth % 4);
        lower[depth / 4] |= bucket << shift;
        upper[depth / 4] = (upper[depth / 4] & !(3 << shift)) | (bucket << shift);
    }
    Ok((Iid(lower), Iid(upper)))
}
pub const MAX_IID_DEPTH: usize = 64;

pub fn path_contains(part: &[u8], iid: Iid) -> bool {
    part.iter().enumerate().all(|(depth, digit)| (iid.0[depth / 4] >> (6 - 2 * (depth % 4))) & 3 == *digit)
}

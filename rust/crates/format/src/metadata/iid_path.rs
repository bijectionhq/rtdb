use rtdb_value::{error::{Anomaly, Result}, id::Iid};

pub fn path_range(path: &[u8]) -> Result<(Iid, Iid)> {
    if path.len() > MAX_IID_DEPTH || path.iter().any(|bucket| *bucket > 3) {
        return Err(Anomaly::from_code(crate::errors::IID_PATH, "Trie path exceeds 64 base-four buckets"));
    }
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

use rtdb_storage_encoding::id::Iid;
use rtdb_value::error::{Anomaly, Result};

use crate::iid_bounds;

pub const MAX_IID_DEPTH: usize = 64;

/// The least and the greatest `iid` whose digits begin with `path`.
pub fn path_range(path: &[u8]) -> Result<(Iid, Iid)> {
    iid_bounds::path_bounds(path).map(|(lower, upper)| (Iid(lower), Iid(upper)))
        .ok_or_else(path_too_long)
}

pub fn path_too_long() -> Anomaly { Anomaly::from_code(crate::errors::IID_PATH, "Trie path exceeds 64 base-four buckets") }

/// Whether the digits of `iid` begin with `part`.
pub fn path_contains(part: &[u8], iid: Iid) -> bool { iid_bounds::in_path(&iid.0, part) }

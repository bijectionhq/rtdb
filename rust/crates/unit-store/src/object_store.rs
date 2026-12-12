use std::ops::Range;

use rtdb_blob::{error::Error, error::Result, key::ObjectKey, read_reservation::ReadReservation};

/// What a unit write stored: the SHA-256 digest of the bytes stored, the plaintext length readers address, and the
/// publication keyring object those bytes are sealed as, which is `None` for a store that does not seal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredUnit {
    pub sha256: [u8; 32],
    pub length: u64,
    pub sealed: Option<SealedPages>,
}

/// The keyring object a unit is sealed as, and its page count: page `p` is that object's leaf `p`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SealedPages {
    pub seal: rtdb_keys::names::UnitSeal,
    pub pages: u32,
}

/// One range of a unit scan, with the reservation its bytes are read under.
/// The range's sealed chunks authenticate it as they open; a reader of a published page checks the page's plaintext
/// against its page directory digest itself (`rtdb_format::page_directory::PageDirectory::verify`).
pub struct ScanRange {
    pub range: Range<u64>,
    pub reservation: ReadReservation,
}

/// The ranges of one unit a scan reads, in order.
pub struct ScanRead {
    pub key: ObjectKey,
    pub length: u64,
    pub ranges: Vec<ScanRange>,
    /// A scan can fall back to individual reads when its budget cannot hold a sealed window.
    pub scratch: std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
}

pub fn checked_range(key: &ObjectKey, range: Range<u64>, length: u64) -> Result<Range<usize>> {
    if range.start > range.end || range.end > length || range.end > usize::MAX as u64 {
        return Err(Error::InvalidRange {
            key: key.to_string(), start: range.start, end: range.end, length,
        });
    }
    Ok(range.start as usize..range.end as usize)
}

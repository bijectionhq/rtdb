use std::path::Path;

use rtdb_format::trie::proto::ArtefactRecord;
use rtdb_budget::kernel::Digest;

/// A derived file its builder has written to local disk, with the digest and length of those bytes.
pub struct StagedDerived<'a> {
    pub file: &'a Path,
    pub sha256: Digest,
    pub length: u64,
    pub record: ArtefactRecord,
}

use rtdb_format::trie::proto::ArtefactRecord;
use rtdb_scratch::ScratchFile;

/// A derived file its builder has written to sealed scratch storage.
pub struct StagedDerived {
    pub file: ScratchFile,
    pub record: ArtefactRecord,
}

use std::path::Path;

use rtdb_format::log::proto::ArtefactRecord;
use rtdb_types::{Anomaly, Result, kernel::Digest};
use sha2::{Digest as _, Sha256};

pub fn staged_file_sha256(path: &Path) -> Result<Digest> {
    let invalid_descriptor = |error: std::io::Error| Anomaly::fault("rtdb.format/publication-descriptor", error.to_string());
    let mut file = std::fs::File::open(path).map_err(invalid_descriptor)?;
    staged_reader_sha256(&mut file)
}

pub fn staged_reader_sha256(reader: &mut dyn std::io::Read) -> Result<Digest> {
    let invalid_descriptor = |error: std::io::Error| Anomaly::fault("rtdb.format/publication-descriptor", error.to_string());
    let mut hasher = Sha256::new();
    std::io::copy(reader, &mut hasher).map_err(invalid_descriptor)?;
    Ok(hasher.finalize().into())
}

/// A derived file its builder has written to local disk, with the digest and length of those bytes.
pub struct StagedDerived<'a> {
    pub file: &'a Path,
    pub sha256: Digest,
    pub length: u64,
    pub record: ArtefactRecord,
}

impl<'a> StagedDerived<'a> {
    pub fn inspect(file: &'a Path, record: ArtefactRecord, length_error: impl FnOnce(std::io::Error) -> Anomaly) -> Result<Self> {
        let sha256 = staged_file_sha256(file)?;
        let length = file.metadata().map_err(length_error)?.len();
        Ok(Self { file, sha256, length, record })
    }
}

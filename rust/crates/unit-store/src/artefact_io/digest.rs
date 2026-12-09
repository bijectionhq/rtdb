use std::path::Path;

use {rtdb_value::error::{Anomaly, Result}, rtdb_budget::kernel::Digest};
use sha2::{Digest as _, Sha256};

pub fn staged_file_sha256(path: &Path) -> Result<Digest> {
    let invalid_descriptor = |error: std::io::Error| Anomaly::from_code(crate::errors::PUBLICATION_DESCRIPTOR, error.to_string());
    let mut file = std::fs::File::open(path).map_err(invalid_descriptor)?;
    staged_reader_sha256(&mut file)
}

pub fn staged_reader_sha256(reader: &mut dyn std::io::Read) -> Result<Digest> {
    let invalid_descriptor = |error: std::io::Error| Anomaly::from_code(crate::errors::PUBLICATION_DESCRIPTOR, error.to_string());
    let mut hasher = Sha256::new();
    std::io::copy(reader, &mut hasher).map_err(invalid_descriptor)?;
    Ok(hasher.finalize().into())
}

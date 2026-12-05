//! The raw write of a unit's bytes, stored as given at the unit's name: what a leaf store's `put_unit` and
//! `put_unit_file` do. No crate above storage names it in production code (`tools/crate-graph/sealed.py`), so from above
//! storage a sealed family reaches a provider only through a sealing store's `put_unit`.

use std::path::Path;

use bytes::Bytes;

use rtdb_store::{file_sha256, sha256};
use rtdb_store::error::{Error, Result};
use crate::{ObjectStore, StoredUnit};
use crate::unit_name::UnitName;

pub async fn put<S: ObjectStore + ?Sized>(store: &S, name: &UnitName, bytes: Bytes) -> Result<StoredUnit> {
    let stored = StoredUnit { sha256: sha256(&bytes), length: bytes.len() as u64, sealed: None };
    store.put(name.key(), bytes).await?;
    Ok(stored)
}

pub async fn put_file<S: ObjectStore + ?Sized>(store: &S, name: &UnitName, source: &Path) -> Result<StoredUnit> {
    let path = source.to_path_buf();
    let (sha256, length) = tokio::task::spawn_blocking(move || file_sha256(&path)).await
        .map_err(|error| Error::Task(error.to_string()))??;
    store.put_file(name.key(), source).await?;
    Ok(StoredUnit { sha256, length, sealed: None })
}

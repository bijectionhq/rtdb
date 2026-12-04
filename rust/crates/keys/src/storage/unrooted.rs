//! The objects a database's log may name beyond its newest root (SPEC r4 Q12): a writer records a publication's
//! objects here, with the position its `Publish` lands at, before it appends the record.
//!
//! A writer epoch fenced right after the append leaves the objects named only by the log until a successor folds the record
//! and roots it, however long the database stays cold. Collection keeps them until a root of the database reaches that
//! position: such a root names them, or a later publication has retired them, and a retired file never reappears.
//! If the append never landed, the root proves nothing names them.

use crate::storage::sealing::Register;
use rtdb_types::store::ObjectKey;
use crate::storage::ObjectStore;
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::storage::versioned::{Versioned, framed, unframed};

/// The manifest format; a node refuses a manifest of another (L8).
const FORMAT: u8 = 1;

/// One publication's objects and the position its record takes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unrooted {
    pub at: u64,
    pub objects: Vec<String>,
}

fn manifest(database: Uuid) -> Versioned {
    Versioned::new(Register::Unrooted, database.simple().to_string())
}

/// The object prefix `database`'s unrooted publications live under, which its disposal sweeps.
pub fn manifest_prefix(database: Uuid) -> String {
    format!("{}/{}", Register::Unrooted.root(), database.simple())
}

fn malformed() -> Anomaly { Anomaly::fault("rtdb/unrooted-manifest", "An unrooted-publication manifest is malformed") }

fn decode(bytes: Option<&bytes::Bytes>) -> Result<Vec<Unrooted>> {
    let Some(bytes) = bytes else { return Ok(Vec::new()) };
    let body = unframed(bytes, FORMAT, "rtdb/unrooted-manifest-format", "An unrooted-publication manifest")?;
    serde_json::from_slice(body).map_err(|_| malformed())
}

async fn edit(store: &dyn ObjectStore, database: Uuid, change: impl Fn(&mut Vec<Unrooted>) -> bool) -> Result<()> {
    let manifest = manifest(database);
    loop {
        let observed = manifest.read(store).await?;
        let mut entries = decode(observed.bytes.as_ref())?;
        if !change(&mut entries) { return Ok(()); }
        let bytes = framed(FORMAT, &serde_json::to_vec(&entries).map_err(|_| malformed())?);
        if manifest.swap(store, &observed, bytes).await? { return Ok(()); }
    }
}

/// Records `objects` as named by a `Publish` at `at`, before it is appended.
pub async fn record(store: &dyn ObjectStore, database: Uuid, at: u64, objects: &[ObjectKey]) -> Result<()> {
    if objects.is_empty() { return Ok(()); }
    let entry = Unrooted { at, objects: objects.iter().map(|key| key.as_str().to_owned()).collect() };
    edit(store, database, |entries| {
        if entries.contains(&entry) { return false; }
        entries.push(entry.clone());
        true
    }).await
}

/// Drops every entry a root of `database` through `through` reaches.
pub async fn settle(store: &dyn ObjectStore, database: Uuid, through: u64) -> Result<()> {
    edit(store, database, |entries| {
        let before = entries.len();
        entries.retain(|entry| entry.at > through);
        entries.len() != before
    }).await
}

/// `database`'s unrooted publications.
pub async fn entries(store: &dyn ObjectStore, database: Uuid) -> Result<Vec<Unrooted>> {
    decode(manifest(database).read(store).await?.bytes.as_ref())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::storage::memory_store::MemoryStore;
    use rtdb_types::AnomalyCategory;

    use super::*;

    #[tokio::test]
    async fn an_unrooted_manifest_of_an_unknown_format_is_refused() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (known, unknown) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let object = ObjectKey::new("data/one").unwrap();
        record(store.as_ref(), known, 7, std::slice::from_ref(&object)).await.unwrap();
        assert_eq!(entries(store.as_ref(), known).await.unwrap(), vec![Unrooted { at: 7, objects: vec!["data/one".to_owned()] }]);

        let other = manifest(unknown);
        let observed = other.read(store.as_ref()).await.unwrap();
        assert!(other.swap(store.as_ref(), &observed, framed(FORMAT + 1, b"[]")).await.unwrap());
        let refused = entries(store.as_ref(), unknown).await.unwrap_err();
        assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Unsupported, "rtdb/unrooted-manifest-format"));
    }
}

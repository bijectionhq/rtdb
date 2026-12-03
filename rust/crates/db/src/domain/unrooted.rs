//! The objects a database's log may name beyond its newest root (SPEC r4 Q12): a holder records a publication's
//! objects here, with the position its `Publish` lands at, before it appends the record.
//!
//! A tenure fenced right after the append leaves the objects named only by the log until a successor folds the record
//! and roots it, however long the database stays cold. Collection keeps them until a root of the database reaches that
//! position: such a root names them, or a later publication has retired them, and a retired file never reappears.
//! If the append never landed, the root proves nothing names them.

use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::versioned::Versioned;

const UNROOTED: &str = "unrooted";

/// One publication's objects and the position its record takes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Unrooted {
    pub(crate) at: u64,
    pub(crate) objects: Vec<String>,
}

fn manifest(database: Uuid) -> Versioned {
    Versioned::new(manifest_prefix(database))
}

/// The object prefix `database`'s unrooted publications live under, which its disposal sweeps.
pub(crate) fn manifest_prefix(database: Uuid) -> String {
    format!("{UNROOTED}/{}", database.simple())
}

fn malformed() -> Anomaly { Anomaly::fault("rtdb/unrooted-manifest", "An unrooted-publication manifest is malformed") }

fn decode(bytes: Option<&bytes::Bytes>) -> Result<Vec<Unrooted>> {
    bytes.map_or_else(|| Ok(Vec::new()), |bytes| serde_json::from_slice(bytes).map_err(|_| malformed()))
}

async fn edit(store: &dyn ObjectStore, database: Uuid, change: impl Fn(&mut Vec<Unrooted>) -> bool) -> Result<()> {
    let manifest = manifest(database);
    loop {
        let observed = manifest.read(store).await?;
        let mut entries = decode(observed.bytes.as_ref())?;
        if !change(&mut entries) { return Ok(()); }
        let bytes = serde_json::to_vec(&entries).map_err(|_| malformed())?;
        if manifest.swap(store, &observed, bytes.into()).await? { return Ok(()); }
    }
}

/// Records `objects` as named by a `Publish` at `at`, before it is appended.
pub(crate) async fn record(store: &dyn ObjectStore, database: Uuid, at: u64, objects: &[ObjectKey]) -> Result<()> {
    if objects.is_empty() { return Ok(()); }
    let entry = Unrooted { at, objects: objects.iter().map(|key| key.as_str().to_owned()).collect() };
    edit(store, database, |entries| {
        if entries.contains(&entry) { return false; }
        entries.push(entry.clone());
        true
    }).await
}

/// Drops every entry a root of `database` through `through` reaches.
pub(crate) async fn settle(store: &dyn ObjectStore, database: Uuid, through: u64) -> Result<()> {
    edit(store, database, |entries| {
        let before = entries.len();
        entries.retain(|entry| entry.at > through);
        entries.len() != before
    }).await
}

/// Every database with unrooted publications, with them.
pub(crate) async fn all(store: &dyn ObjectStore) -> Result<Vec<(Uuid, Vec<Unrooted>)>> {
    let mut databases = std::collections::BTreeSet::new();
    for object in store.list(Some(&ObjectKey::new(UNROOTED)?)).await? {
        if let Some(database) = object.key.as_str().split('/').nth(1).and_then(|database| Uuid::try_parse(database).ok()) {
            databases.insert(database);
        }
    }
    let mut all = Vec::new();
    for database in databases {
        all.push((database, decode(manifest(database).read(store).await?.bytes.as_ref())?));
    }
    Ok(all)
}

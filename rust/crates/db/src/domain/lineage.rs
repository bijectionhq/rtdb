//! A database's lineage manifest: one fork edge per child name, written by compare-and-swap before the fork reads the
//! root the child starts from (IDEAL §7 step 1).
//!
//! A root a fork reads after a collection pass computed its deletions is current after that computation, so it reaches
//! nothing the pass found unreachable (gc.allium: CollectionPass, T4).

use std::collections::BTreeMap;

use rtdb_store::ObjectStore;
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;

use super::versioned::Versioned;

const LINEAGE: &str = "lineage";

/// The edges of one parent: each child name with the time its fork opened the edge.
pub type ForkEdges = BTreeMap<String, i64>;

fn manifest(parent: Uuid) -> Versioned {
    Versioned::new(format!("{LINEAGE}/{}", parent.simple()))
}

/// The object prefix `parent`'s manifest lives under, which its disposal sweeps.
pub(crate) fn manifest_prefix(parent: Uuid) -> String {
    format!("{LINEAGE}/{}", parent.simple())
}

fn malformed() -> Anomaly { Anomaly::fault("rtdb/lineage-manifest", "A lineage manifest is malformed") }

fn decode(bytes: Option<&bytes::Bytes>) -> Result<ForkEdges> {
    bytes.map_or_else(|| Ok(ForkEdges::new()), |bytes| serde_json::from_slice(bytes).map_err(|_| malformed()))
}

/// Opens the edge from `parent` to `child`; a repeat keeps the first opening's time.
pub(crate) async fn open_edge(store: &dyn ObjectStore, parent: Uuid, child: &str, now: i64) -> Result<()> {
    edit(store, parent, |edges| {
        if edges.contains_key(child) { return false; }
        edges.insert(child.to_owned(), now);
        true
    }).await
}

/// Closes the edge from `parent` to `child`, once the child's own pin or its abort has settled the fork.
pub(crate) async fn close_edge(store: &dyn ObjectStore, parent: Uuid, child: &str) -> Result<()> {
    edit(store, parent, |edges| edges.remove(child).is_some()).await
}

async fn edit(store: &dyn ObjectStore, parent: Uuid, change: impl Fn(&mut ForkEdges) -> bool) -> Result<()> {
    let manifest = manifest(parent);
    loop {
        let observed = manifest.read(store).await?;
        let mut edges = decode(observed.bytes.as_ref())?;
        if !change(&mut edges) { return Ok(()); }
        let bytes = serde_json::to_vec(&edges).map_err(|_| malformed())?;
        if manifest.swap(store, &observed, bytes.into()).await? { return Ok(()); }
    }
}

/// The open edges of `parent`.
#[cfg(test)]
pub(crate) async fn edges(store: &dyn ObjectStore, parent: Uuid) -> Result<ForkEdges> {
    decode(manifest(parent).read(store).await?.bytes.as_ref())
}

//! A database's lineage manifest: one fork edge per child name, written by compare-and-swap before the fork reads the
//! root the child starts from (IDEAL §7 step 1), which a second compare-and-swap records on the edge (SPEC r4 Q13).
//!
//! Collection walks every root an edge names until the edge closes: the parent's newest root when the edge opened,
//! which covers the fork while it is pending, and each root the fork has read since (gc.allium: ForkEdge, T4).

use std::collections::BTreeMap;

use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::versioned::Versioned;

const LINEAGE: &str = "lineage";

/// One fork edge: when the fork opened it, the parent's newest root then, and the roots the fork has read since, each
/// as its position and top-page digest. No root read yet is a pending edge.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkEdge {
    pub opened: i64,
    pub newest: Option<(u64, [u8; 32])>,
    pub roots: Vec<(u64, [u8; 32])>,
}

impl ForkEdge {
    /// Every root the edge pins.
    pub fn pinned(&self) -> impl Iterator<Item = &(u64, [u8; 32])> {
        self.newest.iter().chain(self.roots.iter())
    }
}

/// The edges of one parent, by child name.
pub type ForkEdges = BTreeMap<String, ForkEdge>;

fn manifest(parent: Uuid) -> Versioned {
    Versioned::new(manifest_prefix(parent))
}

/// The object prefix `parent`'s manifest lives under, which its disposal sweeps.
pub(crate) fn manifest_prefix(parent: Uuid) -> String {
    format!("{LINEAGE}/{}", parent.simple())
}

fn malformed() -> Anomaly { Anomaly::fault("rtdb/lineage-manifest", "A lineage manifest is malformed") }

fn decode(bytes: Option<&bytes::Bytes>) -> Result<ForkEdges> {
    bytes.map_or_else(|| Ok(ForkEdges::new()), |bytes| serde_json::from_slice(bytes).map_err(|_| malformed()))
}

/// Opens the edge from `parent` to `child`, pinning `newest`, the parent's newest root; a repeat keeps the first
/// opening and its roots.
pub(crate) async fn open_edge(
    store: &dyn ObjectStore, parent: Uuid, child: &str, now: i64, newest: Option<(u64, [u8; 32])>,
) -> Result<()> {
    edit(store, parent, |edges| {
        if edges.contains_key(child) { return false; }
        edges.insert(child.to_owned(), ForkEdge { opened: now, newest, roots: Vec::new() });
        true
    }).await
}

/// Records on the open edge to `child` the root its fork read. A retry that reads a newer root adds it, since an intent
/// may already name the earlier one.
pub(crate) async fn root_edge(store: &dyn ObjectStore, parent: Uuid, child: &str, at: u64, root: [u8; 32]) -> Result<()> {
    let mut missing = false;
    edit(store, parent, |edges| {
        let Some(edge) = edges.get_mut(child) else { missing = true; return false };
        if edge.roots.contains(&(at, root)) { return false; }
        edge.roots.push((at, root));
        true
    }).await?;
    if missing {
        return Err(Anomaly::fault("rtdb/fork-edge-missing", "A fork's edge closed before it recorded its root"));
    }
    Ok(())
}

/// Closes the edge from `parent` to `child`, once the child's own pin or its abort has settled the fork.
pub(crate) async fn close_edge(store: &dyn ObjectStore, parent: Uuid, child: &str) -> Result<()> {
    edit(store, parent, |edges| edges.remove(child).is_some()).await
}

async fn edit(store: &dyn ObjectStore, parent: Uuid, mut change: impl FnMut(&mut ForkEdges) -> bool) -> Result<()> {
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
pub(crate) async fn edges(store: &dyn ObjectStore, parent: Uuid) -> Result<ForkEdges> {
    decode(manifest(parent).read(store).await?.bytes.as_ref())
}

/// Every parent with a lineage manifest, with its open edges.
pub(crate) async fn all_edges(store: &dyn ObjectStore) -> Result<Vec<(Uuid, ForkEdges)>> {
    let mut parents = std::collections::BTreeSet::new();
    for object in store.list(Some(&ObjectKey::new(LINEAGE)?)).await? {
        if let Some(parent) = object.key.as_str().split('/').nth(1).and_then(|parent| Uuid::try_parse(parent).ok()) {
            parents.insert(parent);
        }
    }
    let mut all = Vec::new();
    for parent in parents {
        all.push((parent, edges(store, parent).await?));
    }
    Ok(all)
}

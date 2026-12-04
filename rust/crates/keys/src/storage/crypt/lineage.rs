//! A database's lineage manifest: the parent it was forked from, every fork child it has, and one fork edge per child
//! name, written by compare-and-swap before the fork reads the root the child starts from (IDEAL §7 step 1), which a
//! second compare-and-swap records on the edge (SPEC r4 Q13).
//!
//! Collection walks every root an edge names until the edge closes: the parent's newest root when the edge opened,
//! which covers the fork while it is pending, and each root the fork has read since (gc.allium: ForkEdge, T4).
//! A child is recorded on both sides before its birth root is written, and stays a child after its edge closes, so a
//! collection pass finds every descendant whose roots may reach a file it retires, ended ones included, by following
//! these links rather than by listing the domain.

use std::collections::{BTreeMap, BTreeSet};

use crate::storage::sealing::Register;
use crate::storage::ObjectStore;
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use rtdb_types::kernel::MAX_FORK_DEPTH;

use crate::storage::versioned::{Versioned, framed, unframed};

/// Each declared loss as `(lost, successor)`. A database may have several: a declaration Logkeeper refused leaves a
/// successor that never wakes beside the one a later declaration made.
pub type LossLinks = BTreeSet<(Uuid, Uuid)>;

/// The most fork children one database may have: a fork past it is refused, so with
/// [`MAX_FORK_DEPTH`](rtdb_types::kernel::MAX_FORK_DEPTH) it bounds the
/// lineage a collection pass reads. A pass that finds more refuses, and deletes nothing.
pub const MAX_FORK_FANOUT: usize = 256;

/// The manifest format; a node refuses a manifest of another (L8). Format 1 recorded a fork birth without its cut.
const FORMAT: u8 = 2;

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

/// How a database was born of its parent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Birth {
    /// A fork of the parent's publication at position `at`, read as of `as_of` when its cut was a time.
    Fork { at: u64, as_of: Option<i64> },
    /// The parent's declared-loss successor.
    DeclaredLoss,
}

/// The database one was born of, and how.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parent {
    pub database: Uuid,
    pub birth: Birth,
}

/// One database's manifest.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lineage {
    /// The database this one was forked from, and how.
    pub born_of: Option<Parent>,
    /// Every fork child born of this database, until its disposal has finished.
    pub children: BTreeSet<Uuid>,
    pub edges: ForkEdges,
}

impl Lineage {
    /// The database this one was forked from.
    pub fn parent(&self) -> Option<Uuid> { self.born_of.map(|parent| parent.database) }
}

fn manifest(database: Uuid) -> Versioned {
    Versioned::new(Register::Lineage, database.simple().to_string())
}

/// The object prefix `database`'s manifest lives under, which its disposal sweeps once it has no child left.
fn malformed() -> Anomaly { Anomaly::fault("rtdb/lineage-manifest", "A lineage manifest is malformed") }

fn decode(bytes: Option<&bytes::Bytes>) -> Result<Lineage> {
    let Some(bytes) = bytes else { return Ok(Lineage::default()) };
    let body = unframed(bytes, FORMAT, "rtdb/lineage-manifest-format", "A lineage manifest")?;
    serde_json::from_slice(body).map_err(|_| malformed())
}

fn encode(lineage: &Lineage) -> Result<bytes::Bytes> {
    Ok(framed(FORMAT, &serde_json::to_vec(lineage).map_err(|_| malformed())?))
}

/// The key `parent`'s manifest names its fork edge to `child` by, the one form every edge is opened, rooted and closed
/// under.
pub fn edge_key(child: Uuid) -> String { child.simple().to_string() }

/// Opens the edge from `parent` to `child`, pinning `newest`, the parent's newest root; a repeat keeps the first
/// opening and its roots.
pub async fn open_edge(
    store: &dyn ObjectStore, parent: Uuid, child: Uuid, now: i64, newest: Option<(u64, [u8; 32])>,
) -> Result<()> {
    let child = edge_key(child);
    edit(store, parent, |lineage| {
        if lineage.edges.contains_key(&child) { return false; }
        lineage.edges.insert(child.clone(), ForkEdge { opened: now, newest, roots: Vec::new() });
        true
    }).await
}

/// Records on the open edge to `child` the root its fork read. A retry that reads a newer root adds it, since an intent
/// may already name the earlier one.
pub async fn root_edge(store: &dyn ObjectStore, parent: Uuid, child: Uuid, at: u64, root: [u8; 32]) -> Result<()> {
    let child = edge_key(child);
    let mut missing = false;
    edit(store, parent, |lineage| {
        let Some(edge) = lineage.edges.get_mut(&child) else { missing = true; return false };
        if edge.roots.contains(&(at, root)) { return false; }
        edge.roots.push((at, root));
        true
    }).await?;
    if missing {
        return Err(Anomaly::fault("rtdb/fork-edge-missing", "A fork's edge closed before it recorded its root"));
    }
    Ok(())
}

/// Closes the edge from `parent` to `child`, once the child's own pin or its abort has settled the fork. A child that
/// was born stays one of `parent`'s children.
pub async fn close_edge(store: &dyn ObjectStore, parent: Uuid, child: Uuid) -> Result<()> {
    let child = edge_key(child);
    edit(store, parent, |lineage| lineage.edges.remove(&child).is_some()).await
}

/// Records `child` as `parent`'s fork child born as `birth`, the child's side first, before the child's birth root is
/// written: from then on a pass over `parent`'s lineage finds the child whether or not an edge or a pin still names it.
/// Refuses a child already recorded under another parent or birth, and a child past [`MAX_FORK_FANOUT`], which bounds
/// what a collection pass over the lineage reads.
pub async fn record_child(store: &dyn ObjectStore, parent: Uuid, child: Uuid, birth: Birth) -> Result<()> {
    let born = Parent { database: parent, birth };
    let mut other = false;
    edit(store, child, |lineage| match lineage.born_of {
        Some(recorded) if recorded == born => false,
        Some(_) => { other = true; false }
        None => { lineage.born_of = Some(born); true }
    }).await?;
    if other {
        return Err(Anomaly::fault("rtdb/fork-parent-conflict", "A fork child is already recorded under another parent"));
    }
    let mut full = false;
    edit(store, parent, |lineage| {
        full = !lineage.children.contains(&child) && lineage.children.len() >= MAX_FORK_FANOUT;
        !full && lineage.children.insert(child)
    }).await?;
    if full {
        edit(store, child, |lineage| lineage.born_of.take_if(|recorded| *recorded == born).is_some()).await?;
        return Err(Anomaly::incorrect("rtdb/fork-fanout",
            format!("A database may have at most {MAX_FORK_FANOUT} fork children")));
    }
    Ok(())
}

/// Forgets `child` as `parent`'s fork child, once the child's disposal has left nothing a descendant could reach.
pub async fn forget_child(store: &dyn ObjectStore, parent: Uuid, child: Uuid) -> Result<()> {
    edit(store, parent, |lineage| lineage.children.remove(&child)).await
}

async fn edit(store: &dyn ObjectStore, database: Uuid, mut change: impl FnMut(&mut Lineage) -> bool) -> Result<()> {
    let manifest = manifest(database);
    loop {
        let observed = manifest.read(store).await?;
        let mut lineage = decode(observed.bytes.as_ref())?;
        if !change(&mut lineage) { return Ok(()); }
        if manifest.swap(store, &observed, encode(&lineage)?).await? { return Ok(()); }
    }
}

/// What the lineage manifests record of `child`'s birth of `parent`, read from the domain store wherever either is
/// placed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChildBirth {
    /// A fork of `parent`'s publication at `at`, read as of `as_of` when its cut was a time.
    Forked { at: u64, as_of: Option<i64> },
    /// `parent`'s manifest does not list `child`, or `child` was born of it otherwise than by a fork: a declared loss's
    /// successor.
    NotForked,
    /// `parent`'s manifest lists `child`, but `child`'s own manifest, the only record of its cut, is not in this domain.
    Unrecorded,
}

/// [`ChildBirth`] of `child` from `parent`. A fork child is listed in `parent`'s manifest only after its own records
/// its birth, so a child `parent` does not list was never forked from it.
pub async fn child_birth(store: &dyn ObjectStore, parent: Uuid, child: Uuid) -> Result<ChildBirth> {
    if !lineage(store, parent).await?.children.contains(&child) { return Ok(ChildBirth::NotForked); }
    Ok(match lineage(store, child).await?.born_of {
        Some(Parent { database, birth: Birth::Fork { at, as_of } }) if database == parent => ChildBirth::Forked { at, as_of },
        Some(_) => ChildBirth::NotForked,
        None => ChildBirth::Unrecorded,
    })
}

/// `database`'s manifest: its parent, its children and its open edges.
pub async fn lineage(store: &dyn ObjectStore, database: Uuid) -> Result<Lineage> {
    decode(manifest(database).read(store).await?.bytes.as_ref())
}

pub async fn exists(store: &dyn ObjectStore, database: Uuid) -> Result<bool> {
    Ok(manifest(database).read(store).await?.bytes.is_some())
}

/// The lineage tree `database` belongs to, each member with its manifest: its ancestors to the top, then every
/// descendant of the top, ended ones included, read through the manifests' links and never by listing the domain.
/// Refuses a tree deeper than [`MAX_FORK_DEPTH`] or a member with more than [`MAX_FORK_FANOUT`] children, so one walk
/// reads a bounded number of manifests (L9).
pub async fn tree(store: &dyn ObjectStore, database: Uuid) -> Result<Vec<(Uuid, Lineage)>> {
    let mut top = database;
    for depth in 0.. {
        let Some(parent) = lineage(store, top).await?.parent() else { break };
        if depth >= MAX_FORK_DEPTH {
            return Err(Anomaly::fault("rtdb/lineage-too-deep", "A database's lineage is deeper than a fork may go"));
        }
        top = parent;
    }
    let (mut seen, mut members) = (BTreeSet::new(), Vec::new());
    let mut next = vec![(top, 0)];
    while let Some((member, depth)) = next.pop() {
        if !seen.insert(member) { continue; }
        let manifest = lineage(store, member).await?;
        if manifest.children.len() > MAX_FORK_FANOUT || (depth >= MAX_FORK_DEPTH && !manifest.children.is_empty()) {
            return Err(Anomaly::fault("rtdb/lineage-too-wide", "A database's lineage is wider or deeper than a walk reads"));
        }
        next.extend(manifest.children.iter().map(|child| (*child, depth + 1)));
        members.push((member, manifest));
    }
    Ok(members)
}

/// Every descendant of `database`, ended ones included, read through the manifests' links; bounded as [`tree`] is.
pub async fn descendants(store: &dyn ObjectStore, database: Uuid) -> Result<Vec<Uuid>> {
    let (mut seen, mut found) = (BTreeSet::new(), Vec::new());
    let mut next: Vec<(Uuid, u32)> = lineage(store, database).await?.children.iter().map(|child| (*child, 1)).collect();
    while let Some((member, depth)) = next.pop() {
        if !seen.insert(member) { continue; }
        let manifest = lineage(store, member).await?;
        if manifest.children.len() > MAX_FORK_FANOUT || (depth >= MAX_FORK_DEPTH && !manifest.children.is_empty()) {
            return Err(Anomaly::fault("rtdb/lineage-too-wide", "A database's lineage is wider or deeper than a walk reads"));
        }
        next.extend(manifest.children.iter().map(|child| (*child, depth + 1)));
        found.push(member);
    }
    Ok(found)
}

/// The open edges of `parent`.
/// The declared losses along a lineage: for each of `seeds`, and each successor found transitively, the fork children
/// its lineage manifest lists whose own manifest records them born of it as `DeclaredLoss`. Both manifests are written
/// before the successor exists and both name it, so no other object can place a database in a lineage through a loss,
/// and both stay for as long as the successor does.
/// A loss's successor is a fork of the lost database id, so the predecessor of any database in a chain is already one
/// of the chain's ancestors: seeding with a database and its ancestors finds every loss its chain crosses.
pub async fn loss_links(store: &dyn ObjectStore, seeds: impl IntoIterator<Item = Uuid>) -> Result<LossLinks> {
    let mut links = LossLinks::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut pending: Vec<Uuid> = seeds.into_iter().collect();
    while let Some(from) = pending.pop() {
        if !seen.insert(from) { continue; }
        let lost = Parent { database: from, birth: Birth::DeclaredLoss };
        for child in lineage(store, from).await?.children {
            if lineage(store, child).await?.born_of == Some(lost) {
                links.insert((from, child));
                pending.push(child);
            }
        }
    }
    Ok(links)
}

#[cfg(test)]
pub async fn edges(store: &dyn ObjectStore, parent: Uuid) -> Result<ForkEdges> {
    Ok(lineage(store, parent).await?.edges)
}

/// Removes `database`'s manifest.
pub async fn remove(store: &dyn ObjectStore, database: Uuid) -> Result<()> {
    manifest(database).remove(store).await
}


/// The lineage chain of `database` whose fold records `ancestors`: the ancestors nearest first, each followed by the
/// lost database ids whose declared successor it is and by the successors of any it lost, transitively, so that a
/// declared loss's successor and the forks taken of the lost database before the loss read each other's erases.
pub fn through_losses(database: Uuid, ancestors: Vec<Uuid>, lost: &LossLinks) -> Vec<Uuid> {
    let mut chain: Vec<Uuid> = Vec::new();
    let mut pending: Vec<Uuid> = std::iter::once(database).chain(ancestors).collect();
    pending.reverse();
    while let Some(db) = pending.pop() {
        if db != database {
            if chain.contains(&db) { continue; }
            chain.push(db);
        }
        let linked = lost.iter().filter(|(_, successor)| *successor == db).map(|(predecessor, _)| *predecessor)
            .chain(lost.iter().filter(|(predecessor, _)| *predecessor == db).map(|(_, successor)| *successor));
        for next in linked.collect::<Vec<_>>().into_iter().rev() {
            if next != database && !chain.contains(&next) { pending.push(next); }
        }
    }
    chain
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::storage::memory_store::MemoryStore;
    use rtdb_types::AnomalyCategory;

    use super::*;

    const FORK: Birth = Birth::Fork { at: 7, as_of: None };

    #[tokio::test]
    async fn a_lineage_manifest_of_an_unknown_format_is_refused() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (parent, child) = (Uuid::from_u128(1), Uuid::from_u128(2));
        record_child(store.as_ref(), parent, child, FORK).await.unwrap();
        assert_eq!(lineage(store.as_ref(), parent).await.unwrap().children, BTreeSet::from([child]));

        let other = manifest(Uuid::from_u128(3));
        let observed = other.read(store.as_ref()).await.unwrap();
        assert!(other.swap(store.as_ref(), &observed, framed(FORMAT + 1, b"{}")).await.unwrap());
        let refused = lineage(store.as_ref(), Uuid::from_u128(3)).await.unwrap_err();
        assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Unsupported, "rtdb/lineage-manifest-format"));
    }

    #[tokio::test]
    async fn a_tree_walk_from_any_member_finds_the_whole_family_and_nothing_else() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let [top, child, grandchild, sibling, stranger] = [1, 2, 3, 4, 5].map(Uuid::from_u128);
        record_child(store.as_ref(), top, child, FORK).await.unwrap();
        record_child(store.as_ref(), child, grandchild, FORK).await.unwrap();
        record_child(store.as_ref(), top, sibling, Birth::DeclaredLoss).await.unwrap();
        record_child(store.as_ref(), stranger, Uuid::from_u128(6), FORK).await.unwrap();

        let family = BTreeSet::from([top, child, grandchild, sibling]);
        for member in family.clone() {
            let walked: BTreeSet<Uuid> = tree(store.as_ref(), member).await.unwrap().into_iter().map(|(db, _)| db).collect();
            assert_eq!(walked, family, "the walk from {member} reads only its own family");
        }
    }

    #[tokio::test]
    async fn a_tree_walk_refuses_a_chain_deeper_than_a_fork_may_go() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let chain: Vec<Uuid> = (1..=MAX_FORK_DEPTH as u128 + 2).map(Uuid::from_u128).collect();
        for pair in chain.windows(2) {
            record_child(store.as_ref(), pair[0], pair[1], FORK).await.unwrap();
        }
        let refused = tree(store.as_ref(), *chain.last().unwrap()).await.unwrap_err();
        assert_eq!(refused.code, "rtdb/lineage-too-deep");
    }

    #[tokio::test]
    async fn a_format_1_manifest_which_records_no_fork_cut_is_refused() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let child = Uuid::from_u128(2);
        let old = manifest(child);
        let observed = old.read(store.as_ref()).await.unwrap();
        let body = br#"{"born_of":{"database":"00000000-0000-0000-0000-000000000001","birth":"Fork"},"children":[],"edges":{}}"#;
        assert!(old.swap(store.as_ref(), &observed, framed(1, body)).await.unwrap());
        let refused = lineage(store.as_ref(), child).await.unwrap_err();
        assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Unsupported, "rtdb/lineage-manifest-format"));
    }

    #[tokio::test]
    async fn a_childs_birth_is_its_fork_cut_only_when_both_manifests_record_the_fork() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let [parent, forked, as_of, successor, stranger, unrecorded] = [1, 2, 3, 4, 5, 6].map(Uuid::from_u128);
        record_child(store.as_ref(), parent, forked, Birth::Fork { at: 7, as_of: None }).await.unwrap();
        record_child(store.as_ref(), parent, as_of, Birth::Fork { at: 7, as_of: Some(650) }).await.unwrap();
        record_child(store.as_ref(), parent, successor, Birth::DeclaredLoss).await.unwrap();
        record_child(store.as_ref(), stranger, Uuid::from_u128(7), FORK).await.unwrap();
        record_child(store.as_ref(), parent, unrecorded, FORK).await.unwrap();
        remove(store.as_ref(), unrecorded).await.unwrap();

        let birth = |child| child_birth(store.as_ref(), parent, child);
        assert_eq!(birth(forked).await.unwrap(), ChildBirth::Forked { at: 7, as_of: None });
        assert_eq!(birth(as_of).await.unwrap(), ChildBirth::Forked { at: 7, as_of: Some(650) });
        assert_eq!(birth(successor).await.unwrap(), ChildBirth::NotForked, "a loss successor is no fork");
        assert_eq!(birth(stranger).await.unwrap(), ChildBirth::NotForked, "a database the parent does not list");
        assert_eq!(birth(Uuid::from_u128(7)).await.unwrap(), ChildBirth::NotForked, "another parent's child");
        assert_eq!(birth(unrecorded).await.unwrap(), ChildBirth::Unrecorded, "listed, with no manifest of its own here");
    }
}

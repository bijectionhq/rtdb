//! A database's lineage manifest, append-only child index, and one fork edge per child
//! name, written by compare-and-swap before the fork reads the root the child starts from (IDEAL §7 step 1), which a
//! second compare-and-swap records on the edge (SPEC r4 Q13).
//!
//! Collection walks every root an edge names until the edge closes: the parent's newest root when the edge opened,
//! which covers the fork while it is pending, and each root the fork has read since (gc.allium: ForkEdge, T4).
//! A child is recorded on both sides before its birth root is written, and stays a child after its edge closes, so a
//! collection pass finds every descendant whose roots may reach a file it retires, ended ones included, by following
//! these links rather than by listing the domain.

use std::collections::{BTreeMap, BTreeSet};

use crate::storage::sealing::{Passthrough, Register};
use rtdb_store::ObjectRead;
use rtdb_types::store::{Error as StorageError, ObjectKey};
use crate::storage::ObjectStore;
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::storage::versioned::{Versioned, framed, unframed};

/// Each declared loss as `(lost, successor)`. A database may have several: a declaration Logkeeper refused leaves a
/// successor that never wakes beside the one a later declaration made.
pub type LossLinks = BTreeSet<(Uuid, Uuid)>;

/// Format 3 stores child membership under individual immutable keys.
const FORMAT: u8 = 3;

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
    pub edges: ForkEdges,
}

impl Lineage {
    /// The database this one was forked from.
    pub fn parent(&self) -> Option<Uuid> { self.born_of.map(|parent| parent.database) }
}

fn manifest(database: Uuid) -> Versioned {
    Versioned::new(Register::Lineage, format!("{}/manifest", database.simple()))
}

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

fn child_entry(parent: Uuid, index: &str, child: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::register_revision(Register::Lineage, &format!("{}/{index}/{}", parent.simple(), child.simple()))?)
}

async fn contains(store: &dyn ObjectStore, entry: &Passthrough) -> Result<bool> {
    match store.read_object(entry.key(), ObjectRead::Fresh).await {
        Ok(bytes) => {
            if !unframed(&bytes, FORMAT, "rtdb/lineage-manifest-format", "A lineage index entry")?.is_empty() {
                return Err(malformed());
            }
            Ok(true)
        }
        Err(StorageError::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub async fn has_child(store: &dyn ObjectStore, parent: Uuid, child: Uuid) -> Result<bool> {
    Ok(contains(store, &child_entry(parent, "children", child)?).await?
        && !contains(store, &child_entry(parent, "forgotten", child)?).await?)
}

const CHILD_PAGE_SIZE: usize = 128;

async fn indexed(store: &dyn ObjectStore, parent: Uuid, index: &str) -> Result<BTreeSet<Uuid>> {
    let directory = ObjectKey::new(format!("{}/{}/{index}", Register::Lineage.root(), parent.simple()))?;
    let mut after = None;
    let mut ids = BTreeSet::new();
    loop {
        let page = store.list_page(&directory, after.as_ref(), CHILD_PAGE_SIZE).await?;
        for object in &page {
            let name = object.key.as_str().rsplit('/').next().ok_or_else(malformed)?;
            ids.insert(Uuid::try_parse(name).map_err(|_| malformed())?);
        }
        if page.len() < CHILD_PAGE_SIZE {
            return Ok(ids);
        }
        after = page.into_iter().last().map(|object| object.key);
    }
}

/// The children whose disposal has yet to unlink them.
pub async fn children(store: &dyn ObjectStore, parent: Uuid) -> Result<BTreeSet<Uuid>> {
    let mut children = indexed(store, parent, "children").await?;
    if !children.is_empty() {
        let forgotten = indexed(store, parent, "forgotten").await?;
        children.retain(|child| !forgotten.contains(child));
    }
    Ok(children)
}

const BIRTH_ROOTS: &str = "birth-roots";
const BIRTH_ROOT_FORMAT: u8 = 1;

pub async fn reference_birth_root(
    store: &dyn ObjectStore, parent: Uuid, child: Uuid, at: u64, root: [u8; 32],
) -> Result<()> {
    let mut body = Vec::with_capacity(40);
    body.extend_from_slice(&at.to_be_bytes());
    body.extend_from_slice(&root);
    child_entry(parent, BIRTH_ROOTS, child)?.write(store, framed(BIRTH_ROOT_FORMAT, &body)).await?;
    Ok(())
}

pub async fn release_birth_root(store: &dyn ObjectStore, parent: Uuid, child: Uuid) -> Result<()> {
    crate::storage::versioned::delete_missing_ok(store, child_entry(parent, BIRTH_ROOTS, child)?.key()).await
}

pub async fn birth_root_references(store: &dyn ObjectStore, parent: Uuid) -> Result<BTreeMap<Uuid, (u64, [u8; 32])>> {
    let mut roots = BTreeMap::new();
    for child in indexed(store, parent, BIRTH_ROOTS).await? {
        let entry = child_entry(parent, BIRTH_ROOTS, child)?;
        let bytes = match store.read_object(entry.key(), ObjectRead::Fresh).await {
            Ok(bytes) => bytes,
            Err(StorageError::MissingObject(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        let body = unframed(&bytes, BIRTH_ROOT_FORMAT, "rtdb/fork-root-reference-format", "A fork root reference")?;
        let (at, root) = body.split_first_chunk::<8>().ok_or_else(malformed)?;
        roots.insert(child, (u64::from_be_bytes(*at), root.try_into().map_err(|_| malformed())?));
    }
    Ok(roots)
}

/// Publishes the child's birth before making it visible in the parent's child index.
pub async fn record_child(store: &dyn ObjectStore, parent: Uuid, child: Uuid, birth: Birth) -> Result<()> {
    if child == parent {
        return Err(Anomaly::fault("rtdb/fork-parent-conflict", "A fork child needs a distinct parent"));
    }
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
    if birth == Birth::DeclaredLoss {
        child_entry(parent, "losses", child)?.write(store, framed(FORMAT, b"")).await?;
    }
    child_entry(parent, "children", child)?.write(store, framed(FORMAT, b"")).await?;
    Ok(())
}

/// Records disposal without permitting a delayed birth retry to republish this edge.
pub async fn forget_child(store: &dyn ObjectStore, parent: Uuid, child: Uuid) -> Result<()> {
    child_entry(parent, "forgotten", child)?.write(store, framed(FORMAT, b"")).await?;
    Ok(())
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
    if !has_child(store, parent, child).await? { return Ok(ChildBirth::NotForked); }
    Ok(match lineage(store, child).await?.born_of {
        Some(Parent { database, birth: Birth::Fork { at, as_of } }) if database == parent => ChildBirth::Forked { at, as_of },
        Some(_) => ChildBirth::NotForked,
        None => ChildBirth::Unrecorded,
    })
}

/// `database`'s manifest: its parent and its open edges.
pub async fn lineage(store: &dyn ObjectStore, database: Uuid) -> Result<Lineage> {
    decode(manifest(database).read(store).await?.bytes.as_ref())
}

pub async fn exists(store: &dyn ObjectStore, database: Uuid) -> Result<bool> {
    Ok(manifest(database).read(store).await?.bytes.is_some())
}

/// The lineage tree of `database`, from its top ancestor through its indexed children.
pub async fn tree(store: &dyn ObjectStore, database: Uuid) -> Result<Vec<(Uuid, Lineage)>> {
    let mut top = database;
    let mut seen = BTreeSet::new();
    loop {
        if !seen.insert(top) {
            return Err(Anomaly::fault("rtdb/lineage-cycle", "A database's lineage contains a parent cycle"));
        }
        let Some(parent) = lineage(store, top).await?.parent() else { break };
        top = parent;
    }
    let members = std::iter::once(top).chain(descendants(store, top).await?);
    let mut tree = Vec::new();
    for member in members {
        tree.push((member, lineage(store, member).await?));
    }
    Ok(tree)
}

pub async fn descendants(store: &dyn ObjectStore, database: Uuid) -> Result<Vec<Uuid>> {
    let (mut seen, mut found) = (BTreeSet::from([database]), Vec::new());
    let mut next: Vec<_> = children(store, database).await?.into_iter().collect();
    while let Some(member) = next.pop() {
        if !seen.insert(member) { continue; }
        next.extend(children(store, member).await?);
        found.push(member);
    }
    Ok(found)
}

/// The declared losses along a lineage: for each of `seeds`, and each successor found transitively, the children
/// its loss index lists whose own manifest records them born of it as `DeclaredLoss`. The child's manifest and parent's index are written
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
        for child in indexed(store, from, "losses").await? {
            if has_child(store, from, child).await? && lineage(store, child).await?.born_of == Some(lost) {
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
    manifest(database).remove(store).await?;
    for index in ["children", "forgotten", "losses", BIRTH_ROOTS] {
        for child in indexed(store, database, index).await? {
            crate::storage::versioned::delete_missing_ok(store, child_entry(database, index, child)?.key()).await?;
        }
    }
    Ok(())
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
        assert_eq!(children(store.as_ref(), parent).await.unwrap(), BTreeSet::from([child]));

        let other = manifest(Uuid::from_u128(3));
        let observed = other.read(store.as_ref()).await.unwrap();
        assert!(other.swap(store.as_ref(), &observed, framed(FORMAT + 1, b"{}")).await.unwrap());
        let refused = lineage(store.as_ref(), Uuid::from_u128(3)).await.unwrap_err();
        assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Unsupported, "rtdb/lineage-manifest-format"));
    }

    #[tokio::test]
    async fn the_child_index_crosses_pages_and_disposal_survives_birth_retry() {
        let store = MemoryStore::default();
        let parent = Uuid::from_u128(1);
        for id in 2..=302 {
            record_child(&store, parent, Uuid::from_u128(id), FORK).await.unwrap();
        }
        let retired = Uuid::from_u128(130);
        forget_child(&store, parent, retired).await.unwrap();
        record_child(&store, parent, retired, FORK).await.unwrap();
        assert_eq!(children(&store, parent).await.unwrap().len(), 300);
        assert!(has_child(&store, parent, Uuid::from_u128(302)).await.unwrap());
        assert!(!has_child(&store, parent, retired).await.unwrap());
        assert!(contains(&store, &child_entry(parent, "children", retired).unwrap()).await.unwrap());
    }

    #[tokio::test]
    async fn a_birth_root_reference_belongs_to_its_one_parent_edge() {
        let store = MemoryStore::default();
        let [parent, child, sibling, other] = [1, 2, 3, 4].map(Uuid::from_u128);
        reference_birth_root(&store, parent, child, 7, [1; 32]).await.unwrap();
        reference_birth_root(&store, parent, sibling, 8, [2; 32]).await.unwrap();
        reference_birth_root(&store, other, child, 9, [3; 32]).await.unwrap();

        release_birth_root(&store, parent, child).await.unwrap();
        assert_eq!(birth_root_references(&store, parent).await.unwrap(), BTreeMap::from([(sibling, (8, [2; 32]))]));
        assert_eq!(birth_root_references(&store, other).await.unwrap(), BTreeMap::from([(child, (9, [3; 32]))]));
    }

    #[tokio::test]
    async fn an_unknown_birth_root_reference_format_is_refused() {
        let store = MemoryStore::default();
        let [parent, child] = [1, 2].map(Uuid::from_u128);
        child_entry(parent, BIRTH_ROOTS, child).unwrap().write(&store, framed(BIRTH_ROOT_FORMAT + 1, &[0; 40])).await.unwrap();
        assert_eq!(birth_root_references(&store, parent).await.unwrap_err().code, "rtdb/fork-root-reference-format");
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
    async fn a_parent_cycle_is_refused_without_a_depth_limit() {
        let store = MemoryStore::default();
        let chain: Vec<Uuid> = (1..=12).map(Uuid::from_u128).collect();
        for pair in chain.windows(2) {
            record_child(&store, pair[0], pair[1], FORK).await.unwrap();
        }
        assert_eq!(tree(&store, chain[11]).await.unwrap().len(), 12);
        record_child(&store, chain[11], chain[0], FORK).await.unwrap();
        assert_eq!(tree(&store, chain[11]).await.unwrap_err().code, "rtdb/lineage-cycle");
    }

    #[tokio::test]
    async fn a_format_2_manifest_with_embedded_children_is_refused() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let child = Uuid::from_u128(2);
        let old = manifest(child);
        let observed = old.read(store.as_ref()).await.unwrap();
        let body = br#"{"born_of":{"database":"00000000-0000-0000-0000-000000000001","birth":{"Fork":{"at":7,"as_of":null}}},"children":[],"edges":{}}"#;
        assert!(old.swap(store.as_ref(), &observed, framed(2, body)).await.unwrap());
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

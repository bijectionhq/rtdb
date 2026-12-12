//! A database's lineage manifest, live child index, and one fork edge per child
//! name, written by compare-and-swap before the fork reads the root the child starts from (IDEAL §7 step 1), which a
//! second compare-and-swap records on the edge (SPEC r4 Q13).
//!
//! Collection walks every root an edge names until the edge closes: the parent's newest root when the edge opened,
//! which covers the fork while it is pending, and each root the fork has read since (gc.allium: ForkEdge, T4).
//! A sharing birth records the catalog it inherited as a reverse reference.
//! A collection pass follows the reference when the birth catalog names an object it can retire.

use crate::unit_store::UnitStore;
use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

use crate::passthrough::{Passthrough, Register, framed, unframed};
use rtdb_blob::{CreateOutcome, ReplaceOutcome, Tag};
use rtdb_store::ObjectRead;
use rtdb_blob::{error::Error as StorageError, key::ObjectKey};
use rtdb_value::error::{Anomaly, BusyKind, Kind, Result};
use rtdb_value::timestamp::Timestamp;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub mod hold_fence;
pub mod stale_work;

/// Each declared loss as `(lost, successor)`. A database may have several: a declaration Logkeeper refused leaves a
/// successor that never wakes beside the one a later declaration made.
pub type LossLinks = BTreeSet<(Uuid, Uuid)>;

const FORMAT: u8 = 6;
const CHILDREN: &str = "children";
const DISPOSING_CHILDREN: &str = "disposing-children";
const LOSSES: &str = "losses";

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
    /// The last version inherited from this parent, kept with the birth after either root retires.
    pub source_through: u64,
    /// The keeper-witnessed upper bound at birth, where one was recorded.
    pub t_birth_hi: Option<Timestamp>,
}

/// One database's manifest.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lineage {
    /// The database this one was forked from, and how.
    pub born_of: Option<Parent>,
    pub edges: ForkEdges,
    live_children: u64,
    child_edit: Option<ChildEdit>,
    unlinked: bool,
    #[serde(rename = "placed_ever", default, skip_serializing_if = "std::ops::Not::not")]
    placed_ever: bool,
}

impl Lineage {
    /// The database this one was forked from.
    pub fn parent(&self) -> Option<Uuid> { self.born_of.map(|parent| parent.database) }

    pub fn has_live_children(&self) -> bool { self.live_children != 0 }

    pub fn has_pending_child_edit(&self) -> bool { self.child_edit.is_some() }

    /// The family founder has admitted a first placement attempt.
    pub fn placed_ever(&self) -> bool { self.placed_ever }

    fn is_placed_tombstone(&self) -> bool { self.placed_ever && self.unlinked }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ChildEdit {
    id: Uuid,
    child: Uuid,
    change: ChildChange,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum ChildChange { Link(Parent), Unlink }

fn manifest(database: Uuid) -> Manifest {
    Manifest { database }
}

/// `database`'s lineage manifest: one tag-CAS register at `lineage/<database>/manifest`, with no revision chain
/// (Pass L §3.2, `unit-store/versioned.rs` deleted).
struct Manifest {
    database: Uuid,
}

/// One read of a manifest; only it can be replaced.
struct Observed {
    tag: Option<Tag>,
    bytes: Option<Bytes>,
}

impl Manifest {
    fn key(&self) -> Result<ObjectKey> {
        Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/manifest", self.database.simple()))?.key().clone())
    }

    async fn read(&self, store: &UnitStore) -> Result<Observed> {
        Ok(match store.get_tagged(&self.key()?).await? {
            None => Observed { tag: None, bytes: None },
            Some((bytes, tag)) => Observed { tag: Some(tag), bytes: Some(bytes) },
        })
    }

    /// Replaces `observed` with `bytes`, creating the manifest when `observed` found none; false if another writer
    /// changed it first.
    async fn swap(&self, store: &UnitStore, observed: &Observed, bytes: Bytes) -> Result<bool> {
        let key = self.key()?;
        Ok(match &observed.tag {
            None => matches!(store.create(&key, bytes).await?, CreateOutcome::Created(_)),
            Some(tag) => matches!(store.replace(&key, tag, bytes).await?, ReplaceOutcome::Replaced(_)),
        })
    }

    /// Whether the manifest still holds what `observed` read.
    async fn is_current(&self, store: &UnitStore, observed: &Observed) -> Result<bool> {
        Ok(self.read(store).await?.tag == observed.tag)
    }

    async fn remove(&self, store: &UnitStore) -> Result<()> {
        let key = self.key()?;
        loop {
            let observed = self.read(store).await?;
            let Some(tag) = observed.tag.as_ref() else { return Ok(()) };
            let lineage = decode(observed.bytes.as_ref())?;
            if lineage.placed_ever() {
                if lineage.is_placed_tombstone() { return Ok(()); }
                if let Some(pending) = lineage.child_edit {
                    finish_child_edit(store, self.database, pending).await?;
                    continue;
                }
                if lineage.has_live_children() || !lineage.edges.is_empty() {
                    return Err(Anomaly::from_code(crate::errors::LINEAGE_MANIFEST,
                        "A placed founder still has children or open fork edges"));
                }
                let tombstone = Lineage { placed_ever: true, unlinked: true, ..Lineage::default() };
                if self.swap(store, &observed, encode(&tombstone)?).await? { return Ok(()); }
                continue;
            }
            if store.delete_tagged(&key, tag).await? { return Ok(()); }
        }
    }
}

fn malformed() -> Anomaly { Anomaly::from_code(crate::errors::LINEAGE_MANIFEST, "A lineage manifest is malformed") }

fn decode(bytes: Option<&bytes::Bytes>) -> Result<Lineage> {
    let Some(bytes) = bytes else { return Ok(Lineage::default()) };
    let body = unframed(bytes, FORMAT, crate::errors::LINEAGE_MANIFEST_FORMAT, "A lineage manifest")?;
    serde_json::from_slice(body).map_err(|_| malformed())
}

fn encode(lineage: &Lineage) -> Result<bytes::Bytes> {
    Ok(framed(FORMAT, &serde_json::to_vec(lineage).map_err(|_| malformed())?))
}

/// Records the family's first placement attempt before Home can append `Prepare`.
pub async fn mark_placed_ever(store: &UnitStore, member: Uuid) -> Result<()> {
    let founder = super::lineage_secrets::lineage_of(store, member).await?;
    edit(store, founder, |lineage| {
        if lineage.unlinked { return Err(unlinked()); }
        if lineage.placed_ever { return Ok(false); }
        lineage.placed_ever = true;
        Ok(true)
    }).await
}

/// The key `parent`'s manifest names its fork edge to `child` by, the one form every edge is opened, rooted and closed
/// under.
pub fn edge_key(child: Uuid) -> String { child.simple().to_string() }

/// Opens the edge from `parent` to `child`, pinning `newest`, the parent's newest root; a repeat keeps the first
/// opening and its roots.
pub async fn open_edge(
    store: &UnitStore, parent: Uuid, child: Uuid, now: i64, newest: Option<(u64, [u8; 32])>,
) -> Result<()> {
    let child = edge_key(child);
    edit(store, parent, |lineage| {
        if lineage.is_placed_tombstone() { return Err(unlinked()); }
        if lineage.edges.contains_key(&child) { return Ok(false); }
        lineage.edges.insert(child.clone(), ForkEdge { opened: now, newest, roots: Vec::new() });
        Ok(true)
    }).await
}

/// Records on the open edge to `child` the root its fork read. A retry that reads a newer root adds it, since an intent
/// may already name the earlier one.
pub async fn root_edge(store: &UnitStore, parent: Uuid, child: Uuid, at: u64, root: [u8; 32]) -> Result<()> {
    let child = edge_key(child);
    edit(store, parent, |lineage| {
        let Some(edge) = lineage.edges.get_mut(&child) else {
            return Err(Anomaly::from_code(crate::errors::FORK_EDGE_MISSING, "A fork's edge closed before it recorded its root"));
        };
        if edge.roots.contains(&(at, root)) { return Ok(false); }
        edge.roots.push((at, root));
        Ok(true)
    }).await
}

/// A candidate pinned against one exact revision of the lineage manifest.
pub struct ForkRootPin {
    manifest: Manifest,
    observed: Observed,
    lineage: Lineage,
    child: String,
    root: (u64, [u8; 32]),
}

impl ForkRootPin {
    /// Admits the validated root only if the pin remained continuously held.
    pub async fn admit(mut self, store: &UnitStore) -> Result<bool> {
        let edge = self.lineage.edges.get_mut(&self.child).ok_or_else(fork_pin_moved)?;
        if edge.roots.contains(&self.root) {
            return self.manifest.is_current(store, &self.observed).await;
        }
        if edge.newest != Some(self.root) {
            return Err(fork_pin_moved());
        }
        edge.roots.push(self.root);
        edge.newest = edge.roots.first().copied();
        self.manifest.swap(store, &self.observed, encode(&self.lineage)?).await
    }

    /// Releases the failed candidate if the same revision still holds it.
    pub async fn cancel(mut self, store: &UnitStore) -> Result<()> {
        let Some(edge) = self.lineage.edges.get_mut(&self.child) else { return Ok(()); };
        if edge.newest != Some(self.root) || edge.roots.contains(&self.root) { return Ok(()); }
        edge.newest = edge.roots.first().copied();
        if edge.newest.is_none() {
            self.lineage.edges.remove(&self.child);
        }
        self.manifest.swap(store, &self.observed, encode(&self.lineage)?).await?;
        Ok(())
    }
}

fn fork_pin_moved() -> Anomaly {
    Anomaly::from_code(crate::errors::FORK_EDGE_MISSING, "The fork's candidate pin moved before it was admitted")
}

/// Pins a candidate for validation without publishing it as an admitted source.
pub async fn begin_fork_root_pin(
    store: &UnitStore, parent: Uuid, child: Uuid, now: i64, root: (u64, [u8; 32]),
) -> Result<ForkRootPin> {
    let child = edge_key(child);
    edit(store, parent, |lineage| {
        if lineage.is_placed_tombstone() { return Err(unlinked()); }
        let edge = lineage.edges.entry(child.clone()).or_insert_with(|| ForkEdge {
            opened: now, newest: None, roots: Vec::new(),
        });
        if edge.pinned().any(|held| *held == root) { return Ok(false); }
        if edge.newest.is_some_and(|pending| !edge.roots.contains(&pending)) {
            return Err(fork_pin_moved());
        }
        edge.newest = Some(root);
        Ok(true)
    }).await?;
    let manifest = manifest(parent);
    let observed = manifest.read(store).await?;
    let lineage = decode(observed.bytes.as_ref())?;
    if !lineage.edges.get(&child).is_some_and(|edge| edge.pinned().any(|held| *held == root)) {
        return Err(fork_pin_moved());
    }
    Ok(ForkRootPin { manifest, observed, lineage, child, root })
}

/// Closes the edge from `parent` to `child`, once the child's own pin or its abort has settled the fork. A child that
/// was born stays one of `parent`'s children.
pub async fn close_edge(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<()> {
    let child = edge_key(child);
    edit(store, parent, |lineage| Ok(lineage.edges.remove(&child).is_some())).await
}

fn child_entry(parent: Uuid, index: &str, child: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/{index}/{}", parent.simple(), child.simple()))?)
}

async fn contains(store: &UnitStore, entry: &Passthrough) -> Result<bool> {
    match store.read_object(entry.key(), ObjectRead::Fresh).await {
        Ok(bytes) => {
            if !unframed(&bytes, FORMAT, crate::errors::LINEAGE_MANIFEST_FORMAT, "A lineage index entry")?.is_empty() {
                return Err(malformed());
            }
            Ok(true)
        }
        Err(StorageError::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub async fn has_child(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<bool> {
    if !contains(store, &child_entry(parent, CHILDREN, child)?).await? { return Ok(false); }
    let child = lineage(store, child).await?;
    Ok(child.parent() == Some(parent) && !child.unlinked)
}

const CHILD_PAGE_SIZE: usize = 128;

/// Bound on the evidence retained to decide a collection candidate. A full inventory cannot certify absence.
pub const REACH_ENTRIES: usize = 16_384;

pub fn reach_limit() -> Anomaly {
    Anomaly::from_code(Kind::Busy(BusyKind::ResourceExhausted).code(), "The collection reachability inventory is full")
}

async fn indexed(store: &UnitStore, parent: Uuid, index: &str) -> Result<BTreeSet<Uuid>> {
    indexed_with_limit(store, parent, index, usize::MAX).await
}

async fn indexed_with_limit(store: &UnitStore, parent: Uuid, index: &str, limit: usize) -> Result<BTreeSet<Uuid>> {
    let directory = ObjectKey::new(format!("{}/{}/{index}", Register::Lineage.root(), parent.simple()))?;
    let mut after = None;
    let mut ids = BTreeSet::new();
    loop {
        let page = store.list_page(&directory, after.as_ref(), CHILD_PAGE_SIZE).await?;
        for object in &page {
            let name = object.key.as_str().rsplit('/').next().ok_or_else(malformed)?;
            ids.insert(Uuid::try_parse(name).map_err(|_| malformed())?);
            if ids.len() > limit { return Err(reach_limit()); }
        }
        if page.len() < CHILD_PAGE_SIZE {
            return Ok(ids);
        }
        after = page.into_iter().last().map(|object| object.key);
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub enum FamilyEdges {
    #[default]
    Start,
    Live { after: String, matched: u64, pinned: u64 },
    Disposing { after: Option<String> },
}

pub struct FamilyEdgePage {
    pub members: Vec<Uuid>,
    pub visits: u32,
    pub next: Option<FamilyEdges>,
}

/// One bounded physical listing under the fixed parent. Declared-loss successors
/// are live child links and appear in that index while their link is admitted.
pub async fn family_edges(
    store: &UnitStore, parent: Uuid, edge: FamilyEdges, limit: u32,
) -> Result<FamilyEdgePage> {
    let (index, after, mut matched, mut pinned) = match edge {
        FamilyEdges::Start => (CHILDREN, None, 0, 0),
        FamilyEdges::Live { after, matched, pinned } => (CHILDREN, Some(after), matched, pinned),
        FamilyEdges::Disposing { after } => (DISPOSING_CHILDREN, after, 0, 0),
    };
    let current = lineage(store, parent).await?;
    let incomplete = || Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(),
        "Family membership changed while listing a parent's child edges");
    if current.has_pending_child_edit() { return Err(incomplete()); }
    let limit = (limit as usize).min(CHILD_PAGE_SIZE);
    if limit == 0 { return Err(reach_limit()); }
    let directory = ObjectKey::new(format!("{}/{}/{index}", Register::Lineage.root(), parent.simple()))?;
    let after = after.map(rtdb_blob::ListContinuation::new);
    let page = store.list_register_page(&directory, after.as_ref(), limit).await?;
    if page.entries.len() > limit || page.next.is_some() && page.next == after {
        return Err(incomplete());
    }
    let visits = (page.entries.len() as u32).max(1);
    let mut members = Vec::new();
    for object in &page.entries {
        let name = object.key.as_str().rsplit('/').next().ok_or_else(malformed)?;
        let child = Uuid::try_parse(name).map_err(|_| malformed())?;
        if index == CHILDREN {
            let record = lineage(store, child).await?;
            if record.unlinked || record.parent() != Some(parent) { continue; }
            matched += 1;
            pinned += u64::from(current.edges.contains_key(&edge_key(child)));
        }
        members.push(child);
    }
    let after = page.next.map(|next| next.as_str().to_owned());
    let next = match (index == CHILDREN, after) {
        (true, Some(after)) => Some(FamilyEdges::Live { after, matched, pinned }),
        (true, None) => {
            if matched != current.live_children || pinned != current.edges.len() as u64 {
                return Err(incomplete());
            }
            Some(FamilyEdges::Disposing { after: None })
        }
        (false, after) => after.map(|after| FamilyEdges::Disposing { after: Some(after) }),
    };
    Ok(FamilyEdgePage { members, visits, next })
}

/// The children whose disposal has yet to unlink them.
pub async fn children(store: &UnitStore, parent: Uuid) -> Result<BTreeSet<Uuid>> {
    let mut children = BTreeSet::new();
    for child in indexed(store, parent, CHILDREN).await? {
        let recorded = lineage(store, child).await?;
        if !recorded.unlinked && recorded.parent() == Some(parent) {
            children.insert(child);
        }
    }
    Ok(children)
}

/// Children still represented in the family's retention floor while disposal unlinks them.
pub async fn disposing_children(store: &UnitStore, parent: Uuid) -> Result<BTreeSet<Uuid>> {
    indexed(store, parent, DISPOSING_CHILDREN).await
}

/// Keeps the child visible to floor readers before its live child edge is unlinked.
pub async fn hold_disposing_child(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<()> {
    child_entry(parent, DISPOSING_CHILDREN, child)?.write(store, framed(FORMAT, &[])).await?;
    Ok(())
}

/// Releases the retention membership after the settled disposal receipt is durable.
pub async fn release_disposing_child(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<()> {
    crate::passthrough::delete_missing_ok(store, child_entry(parent, DISPOSING_CHILDREN, child)?.key()).await
}

const BIRTH_ROOTS: &str = "birth-roots";
const BIRTH_ROOT_FORMAT: u8 = 2;

pub async fn reference_birth_root(
    store: &UnitStore, parent: Uuid, child: Uuid, at: u64, root: [u8; 32],
) -> Result<()> {
    let mut body = Vec::with_capacity(40);
    body.extend_from_slice(&at.to_be_bytes());
    body.extend_from_slice(&root);
    child_entry(parent, BIRTH_ROOTS, child)?.write(store, framed(BIRTH_ROOT_FORMAT, &body)).await?;
    Ok(())
}

pub async fn release_birth_root(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<()> {
    crate::passthrough::delete_missing_ok(store, child_entry(parent, BIRTH_ROOTS, child)?.key()).await
}

pub async fn birth_root_reference(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<Option<(u64, [u8; 32])>> {
    let entry = child_entry(parent, BIRTH_ROOTS, child)?;
    let bytes = match store.read_object(entry.key(), ObjectRead::Fresh).await {
        Ok(bytes) => bytes,
        Err(StorageError::MissingObject(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let body = unframed(&bytes, BIRTH_ROOT_FORMAT, crate::errors::FORK_ROOT_REFERENCE_FORMAT, "A fork root reference")?;
    let (at, root) = body.split_first_chunk::<8>().ok_or_else(malformed)?;
    Ok(Some((u64::from_be_bytes(*at), root.try_into().map_err(|_| malformed())?)))
}

pub async fn birth_root_references(store: &UnitStore, parent: Uuid) -> Result<BTreeMap<Uuid, (u64, [u8; 32])>> {
    let mut roots = BTreeMap::new();
    for child in indexed(store, parent, BIRTH_ROOTS).await? {
        if let Some(root) = birth_root_reference(store, parent, child).await? {
            roots.insert(child, root);
        }
    }
    Ok(roots)
}

const REFERENCES: &str = "references";
const REFERENCE_FORMAT: u8 = 2;

/// A reference between databases (SHARD-v2 R60 P1 §6): the catalog of `referrer` names objects whose collection another
/// database, the reference's owner, governs. A split receiver names its giver's files by reference, a merge composes the
/// giver's files into home's catalog, and a birth at N > 1 composes the roots of every owner database of its parent. The
/// owner's collection keeps every object it governs that `referrer`'s current roots reach, and those of `listing_catalog`, the database
/// whose root of roots lists `referrer`'s catalog (home's, for a shard's own database that home lists), while the reference
/// stands. A database never placed writes none.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectionReference {
    pub referrer: Uuid,
    pub listing_catalog: Option<Uuid>,
}

impl CollectionReference {
    /// The databases whose current roots this reference consults: the referrer, then the one that lists it.
    pub fn readers(&self) -> impl Iterator<Item = Uuid> + '_ { std::iter::once(self.referrer).chain(self.listing_catalog) }
}

/// One stored reference: the reference, and a fresh nonce, so every write of it changes the stored object's tag and a
/// retirement judged before a rewrite never deletes it ([`retire_reference`]).
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredReference {
    reference: CollectionReference,
    nonce: Uuid,
}

/// Records `reference` to `custodian` (SHARD-v2 R60 P1 §6), before the catalog of its referrer that names `custodian`'s objects is
/// durable: a split's receiver, before the `Place`; home, before a merge's `Place`; a birth's child, before its catalog. Every
/// write replaces the stored reference with a fresh nonce, so a collection that judged the reference retirable before this
/// write fails to delete it. A database never refers to itself.
pub async fn reference(store: &UnitStore, custodian: Uuid, reference: CollectionReference) -> Result<()> {
    if reference.readers().any(|reader| reader == custodian) {
        return Err(Anomaly::from_code(crate::errors::DATABASE_REFERENCE, "A database never refers to itself"));
    }
    let entry = child_entry(custodian, REFERENCES, reference.referrer)?;
    loop {
        let body = serde_json::to_vec(&StoredReference { reference, nonce: Uuid::new_v4() }).map_err(|_| malformed())?;
        let bytes = framed(REFERENCE_FORMAT, &body);
        let written = match store.get_tagged(entry.key()).await? {
            None => matches!(store.create(entry.key(), bytes).await?, CreateOutcome::Created(_)),
            Some((_, tag)) => matches!(store.replace(entry.key(), &tag, bytes).await?, ReplaceOutcome::Replaced(_)),
        };
        if written { return Ok(()); }
    }
}

/// Records, before the child's catalog is durable, that a birth at N > 1 composed the roots of each of `owners`, the owner
/// databases of the parent (SHARD-v2 R60 P1 §4, §6): one reference from `child` to each, so each owner's collection, which
/// runs outside the child's lineage, keeps what the child's roots reach. Nothing for an empty `owners`, which is every birth
/// of a parent never placed, so N = 1 writes nothing.
pub async fn reference_owners(store: &UnitStore, child: Uuid, owners: impl IntoIterator<Item = Uuid>) -> Result<()> {
    for owner in owners.into_iter().collect::<BTreeSet<_>>() {
        if owner != child {
            reference(store, owner, CollectionReference { referrer: child, listing_catalog: None }).await?;
        }
    }
    Ok(())
}

const LOST_OWNERS: &str = "lost-owners";
/// The successor's side of [`LOST_OWNERS`]: under `D′`, each owner of the lost home it retired, so its disposal is driven and its
/// history floor receipt waits on it from `D′` alone (SHARD-v2 R60 §2 H5, R1).
const RETIRED_OWNERS: &str = "retired-owners";

/// A retired owner of a lost home of a database of shards (SHARD-v2 R60 §2 H5): every database a `Prepare` of `lost` created ends
/// as one when `successor`, `D′`, is born at `cut`. It is disposed of only once `D′` materialized its fork ancestry and every
/// cursor hold `D′` carried passed `cut` or lapsed ([`lost_owner_disposable`]); until then `D′`'s reference keeps what it reaches.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LostOwner {
    pub lost: Uuid,
    pub successor: Uuid,
    pub cut: u64,
}

/// Records each of `owners` as a retired owner of `lost`, whose successor `successor` is born at `cut` (SHARD-v2 R60 §2 H5),
/// under the owner, where its disposal reads it, and under `successor`, which drives it ([`retired_owners_of`]), before `D′`'s
/// catalog is durable. Idempotent.
pub async fn retire_lost_owners(store: &UnitStore, lost: Uuid, successor: Uuid, cut: u64, owners: impl IntoIterator<Item = Uuid>) -> Result<()> {
    let body = serde_json::to_vec(&LostOwner { lost, successor, cut }).map_err(|_| malformed())?;
    for owner in owners.into_iter().collect::<BTreeSet<_>>() {
        if owner != lost && owner != successor {
            child_entry(owner, LOST_OWNERS, successor)?.write(store, framed(FORMAT, &body)).await?;
            child_entry(successor, RETIRED_OWNERS, owner)?.write(store, framed(FORMAT, &body)).await?;
        }
    }
    Ok(())
}

/// The retired owners of the lost home `successor` succeeds, each with its record (SHARD-v2 R60 §2 H5): what `D′`'s writer drives
/// to disposal ([`lost_owner_disposable`]) and its history floor receipt waits on. Empty for every database but a placed lost home's
/// successor, so N = 1 reads one empty listing.
pub async fn retired_owners_of(store: &UnitStore, successor: Uuid) -> Result<Vec<(Uuid, LostOwner)>> {
    let mut retired = Vec::new();
    for owner in indexed(store, successor, RETIRED_OWNERS).await? {
        let bytes = match store.read_object(child_entry(successor, RETIRED_OWNERS, owner)?.key(), ObjectRead::Fresh).await {
            Ok(bytes) => bytes,
            Err(StorageError::MissingObject(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        let body = unframed(&bytes, FORMAT, crate::errors::LINEAGE_MANIFEST_FORMAT, "A lost home's retired owner")?;
        let record: LostOwner = serde_json::from_slice(body).map_err(|_| malformed())?;
        if record.successor != successor {
            return Err(malformed());
        }
        retired.push((owner, record));
    }
    Ok(retired)
}

/// The lost homes `owner` is a retired owner of, by their successors (SHARD-v2 R60 §2 H5).
pub async fn lost_owner_of(store: &UnitStore, owner: Uuid) -> Result<Vec<LostOwner>> {
    let mut retired = Vec::new();
    for successor in indexed(store, owner, LOST_OWNERS).await? {
        let bytes = match store.read_object(child_entry(owner, LOST_OWNERS, successor)?.key(), ObjectRead::Fresh).await {
            Ok(bytes) => bytes,
            Err(StorageError::MissingObject(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        let body = unframed(&bytes, FORMAT, crate::errors::LINEAGE_MANIFEST_FORMAT, "A lost home's retired owner")?;
        let record: LostOwner = serde_json::from_slice(body).map_err(|_| malformed())?;
        if record.successor != successor {
            return Err(malformed());
        }
        retired.push(record);
    }
    Ok(retired)
}

/// Whether a retired owner of a lost home whose successor was born at `cut` may be disposed of (SHARD-v2 R60 §2 H5): the
/// successor materialized its fork ancestry (`ForkMaterialized`), so no file of the owner is read through it, and every cursor
/// hold it carried and still holds, at its position, passed `cut`. A hold that lapsed is not among `holds`.
pub fn lost_owner_disposable(materialized: bool, holds: impl IntoIterator<Item = Option<u64>>, cut: u64) -> bool {
    materialized && holds.into_iter().all(|after| after.is_some_and(|after| after > cut))
}

/// The references to `custodian` that stand, each with the tag of its stored object, which [`retire_reference`] deletes under.
pub async fn incoming_references(store: &UnitStore, custodian: Uuid) -> Result<Vec<(CollectionReference, Tag)>> {
    let mut references = Vec::new();
    for referrer in indexed_with_limit(store, custodian, REFERENCES, REACH_ENTRIES).await? {
        let Some((bytes, tag)) = store.get_tagged(child_entry(custodian, REFERENCES, referrer)?.key()).await? else { continue };
        let body = unframed(&bytes, REFERENCE_FORMAT, crate::errors::DATABASE_REFERENCE_FORMAT, "A reference between databases")?;
        let stored: StoredReference = serde_json::from_slice(body).map_err(|_| malformed())?;
        if stored.reference.referrer != referrer {
            return Err(malformed());
        }
        references.push((stored.reference, tag));
    }
    Ok(references)
}

/// Retires the reference of `referrer` to `custodian`, read under `tag`, once the referrer's roots reach nothing `custodian` governs
/// (SHARD-v2 R60 P1 §6). False where it was written again since: a split, merge or birth naming `custodian`'s objects anew stands.
pub async fn retire_reference(store: &UnitStore, custodian: Uuid, referrer: Uuid, tag: &Tag) -> Result<bool> {
    Ok(store.delete_tagged(child_entry(custodian, REFERENCES, referrer)?.key(), tag).await?)
}

/// Finds the catalog a sharing child was born on. An unflushed loss may inherit the same catalog as its predecessor.
pub async fn incoming_birth_catalog(store: &UnitStore, child: Uuid) -> Result<Option<(Uuid, (u64, [u8; 32]))>> {
    let mut parent = lineage(store, child).await?.born_of;
    let mut seen = BTreeSet::from([child]);
    while let Some(birth) = parent {
        if seen.len() == REACH_ENTRIES { return Err(reach_limit()); }
        if !seen.insert(birth.database) {
            return Err(Anomaly::from_code(crate::errors::LINEAGE_CYCLE, "A database's lineage contains a parent cycle"));
        }
        if let Some((at, digest)) = birth_root_reference(store, birth.database, child).await? {
            return Ok(Some((birth.database, (at, digest))));
        }
        if birth.birth != Birth::DeclaredLoss { break; }
        parent = lineage(store, birth.database).await?.born_of;
    }
    Ok(None)
}

/// Birth catalogs with a child whose birth record still exists.
pub async fn live_birth_catalogs(store: &UnitStore, parent: Uuid) -> Result<Vec<(Uuid, (u64, [u8; 32]))>> {
    let mut live = Vec::new();
    for child in indexed_with_limit(store, parent, BIRTH_ROOTS, REACH_ENTRIES).await? {
        if let Some(root) = birth_root_reference(store, parent, child).await?
            && super::lineage_secrets::has_birth(store, child).await?
        {
            live.push((child, root));
        }
    }
    Ok(live)
}

/// Publishes the child's birth before making it visible in the parent's child index.
pub async fn record_child(
    store: &UnitStore, parent: Uuid, child: Uuid, birth: Birth, t_birth_hi: Option<Timestamp>,
) -> Result<()> {
    let Birth::Fork { at, .. } = birth else {
        return Err(Anomaly::from_code(crate::errors::FORK_PARENT_CONFLICT, "A declared-loss birth requires its inherited cut"));
    };
    record_parent(store, child, Parent { database: parent, birth, source_through: at, t_birth_hi }).await
}

/// Publishes a declared-loss birth at the inherited version before indexing the successor.
pub async fn record_loss(
    store: &UnitStore, lost: Uuid, successor: Uuid, source_through: u64, t_birth_hi: Option<Timestamp>,
) -> Result<()> {
    record_parent(store, successor, Parent { database: lost, birth: Birth::DeclaredLoss, source_through, t_birth_hi }).await
}

async fn record_parent(store: &UnitStore, child: Uuid, born: Parent) -> Result<()> {
    if child == born.database {
        return Err(Anomaly::from_code(crate::errors::FORK_PARENT_CONFLICT, "A fork child needs a distinct parent"));
    }
    let mut accepted = born;
    edit(store, child, |lineage| {
        if lineage.unlinked { return Err(unlinked()); }
        match lineage.born_of {
            Some(recorded) if (recorded.database, recorded.birth, recorded.source_through)
                == (born.database, born.birth, born.source_through) => {
                accepted = recorded;
                Ok(false)
            }
            Some(_) => Err(Anomaly::from_code(crate::errors::FORK_PARENT_CONFLICT, "A fork child is already recorded under another parent")),
            None => { lineage.born_of = Some(born); Ok(true) }
        }
    }).await?;
    change_child(store, accepted.database, child, ChildChange::Link(accepted)).await
}

fn unlinked() -> Anomaly {
    Anomaly::from_code(crate::errors::LINEAGE_UNLINKED, "A disposed child cannot rejoin its lineage")
}

/// Deletes the parent's index entries, leaving the birth on the child's manifest for disposal retries.
pub async fn forget_child(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<()> {
    change_child(store, parent, child, ChildChange::Unlink).await
}

async fn change_child(store: &UnitStore, parent: Uuid, child: Uuid, change: ChildChange) -> Result<()> {
    let register = manifest(parent);
    loop {
        let observed = register.read(store).await?;
        let mut current = decode(observed.bytes.as_ref())?;
        if current.is_placed_tombstone() {
            return match change {
                ChildChange::Link(_) => Err(unlinked()),
                ChildChange::Unlink => Ok(()),
            };
        }
        if let Some(pending) = current.child_edit {
            finish_child_edit(store, parent, pending).await?;
            continue;
        }
        let present = contains(store, &child_entry(parent, CHILDREN, child)?).await?;
        let recorded = lineage(store, child).await?;
        let settled = match change {
            ChildChange::Link(born) => {
                if recorded.unlinked || born.database != parent || recorded.born_of != Some(born) { return Err(unlinked()); }
                if !present {
                    current.live_children = current.live_children.checked_add(1).ok_or_else(malformed)?;
                }
                present
            }
            ChildChange::Unlink => !present || recorded.unlinked || recorded.parent() != Some(parent),
        };
        if settled {
            // The index can reflect a newer, still pending edit than the manifest read above.
            if !register.is_current(store, &observed).await? { continue; }
            if change == ChildChange::Unlink && present {
                delete_child_entries(store, parent, child).await?;
            }
            return Ok(());
        }
        let pending = ChildEdit { id: Uuid::new_v4(), child, change };
        current.child_edit = Some(pending);
        if register.swap(store, &observed, encode(&current)?).await? {
            finish_child_edit(store, parent, pending).await?;
            return Ok(());
        }
    }
}

async fn finish_child_edit(store: &UnitStore, parent: Uuid, pending: ChildEdit) -> Result<()> {
    let child = pending.child;
    let entry = child_entry(parent, CHILDREN, child)?;
    let loss = child_entry(parent, LOSSES, child)?;
    let register = manifest(parent);
    loop {
        let observed = register.read(store).await?;
        let mut current = decode(observed.bytes.as_ref())?;
        if current.child_edit != Some(pending) { return Ok(()); }
        match pending.change {
            ChildChange::Link(born) => {
                let expected = Some(born);
                let recorded = lineage(store, child).await?;
                if recorded.unlinked || born.database != parent || recorded.born_of != expected {
                    if lineage(store, parent).await?.child_edit != Some(pending) { return Ok(()); }
                    return Err(unlinked());
                }
                if born.birth == Birth::DeclaredLoss { loss.write(store, framed(FORMAT, b"")).await?; }
                entry.write(store, framed(FORMAT, b"")).await?;
                // A concurrent helper may have completed the link and let disposal finish during the writes above.
                let recorded = lineage(store, child).await?;
                if recorded.unlinked || recorded.born_of != expected {
                    delete_child_entries(store, parent, child).await?;
                    return Ok(());
                }
            }
            ChildChange::Unlink => {
                edit(store, child, |recorded| {
                    if recorded.unlinked || recorded.parent() != Some(parent) { return Ok(false); }
                    recorded.unlinked = true;
                    Ok(true)
                }).await?;
                delete_child_entries(store, parent, child).await?;
                current.live_children = current.live_children.checked_sub(1).ok_or_else(malformed)?;
            }
        }
        current.child_edit = None;
        if register.swap(store, &observed, encode(&current)?).await? { return Ok(()); }
    }
}

async fn delete_child_entries(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<()> {
    crate::passthrough::delete_missing_ok(store, child_entry(parent, LOSSES, child)?.key()).await?;
    crate::passthrough::delete_missing_ok(store, child_entry(parent, CHILDREN, child)?.key()).await
}

async fn edit(store: &UnitStore, database: Uuid, mut change: impl FnMut(&mut Lineage) -> Result<bool>) -> Result<()> {
    let manifest = manifest(database);
    loop {
        let observed = manifest.read(store).await?;
        let mut lineage = decode(observed.bytes.as_ref())?;
        if !change(&mut lineage)? { return Ok(()); }
        if manifest.swap(store, &observed, encode(&lineage)?).await? { return Ok(()); }
    }
}

/// What the lineage manifests record of `child`'s birth of `parent`, read from the domain store wherever either is
/// placed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChildBirth {
    /// A fork of `parent`'s publication at `at`, read as of `as_of` when its cut was a time.
    Forked { at: u64, as_of: Option<i64> },
    /// `parent`'s index does not list `child`, or `child` was born of it otherwise than by a fork: a declared loss's
    /// successor.
    NotForked,
    /// `parent`'s index lists `child`, but `child`'s own manifest, the only record of its cut, is not in this domain.
    Unrecorded,
}

/// [`ChildBirth`] of `child` from `parent`. A fork child is listed in `parent`'s manifest only after its own records
/// its birth, so a child `parent` does not list was never forked from it.
pub async fn child_birth(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<ChildBirth> {
    if !contains(store, &child_entry(parent, CHILDREN, child)?).await? { return Ok(ChildBirth::NotForked); }
    let child = lineage(store, child).await?;
    if child.unlinked { return Ok(ChildBirth::NotForked); }
    Ok(match child.born_of {
        Some(Parent { database, birth: Birth::Fork { at, as_of }, .. }) if database == parent => ChildBirth::Forked { at, as_of },
        Some(_) => ChildBirth::NotForked,
        None => ChildBirth::Unrecorded,
    })
}

/// `database`'s manifest: its parent and its open edges.
pub async fn lineage(store: &UnitStore, database: Uuid) -> Result<Lineage> {
    decode(manifest(database).read(store).await?.bytes.as_ref())
}

/// Whether `database` still has a lineage manifest for active collection.
pub async fn exists(store: &UnitStore, database: Uuid) -> Result<bool> {
    let observed = manifest(database).read(store).await?;
    Ok(observed.bytes.is_some() && !decode(observed.bytes.as_ref())?.is_placed_tombstone())
}

pub async fn descendants(store: &UnitStore, database: Uuid) -> Result<Vec<Uuid>> {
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
pub async fn loss_links(store: &UnitStore, seeds: impl IntoIterator<Item = Uuid>) -> Result<LossLinks> {
    let mut links = LossLinks::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut pending: Vec<Uuid> = seeds.into_iter().collect();
    while let Some(from) = pending.pop() {
        if !seen.insert(from) { continue; }
        for child in indexed(store, from, LOSSES).await? {
            if has_child(store, from, child).await?
                && matches!(lineage(store, child).await?.born_of, Some(Parent { database, birth: Birth::DeclaredLoss, .. }) if database == from)
            {
                links.insert((from, child));
                pending.push(child);
            }
        }
    }
    Ok(links)
}

/// `parent`'s fork edges, for tests here and in the writer.
#[doc(hidden)]
pub async fn edges(store: &UnitStore, parent: Uuid) -> Result<ForkEdges> {
    Ok(lineage(store, parent).await?.edges)
}

/// Removes `database`'s active lineage, retaining any founder placement flag.
pub async fn remove(store: &UnitStore, database: Uuid) -> Result<()> {
    manifest(database).remove(store).await?;
    for index in [CHILDREN, LOSSES, BIRTH_ROOTS, REFERENCES, LOST_OWNERS, RETIRED_OWNERS] {
        for child in indexed(store, database, index).await? {
            crate::passthrough::delete_missing_ok(store, child_entry(database, index, child)?.key()).await?;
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

    use rtdb_value::error::AnomalyCategory;

    use super::*;

    const FORK: Birth = Birth::Fork { at: 7, as_of: None };

    #[tokio::test]
    async fn never_placed_n1_lineage_bytes_match_the_golden_manifest() {
        const GOLDEN: &[u8] = b"\x06{\"born_of\":null,\"edges\":{},\"live_children\":0,\"child_edit\":null,\"unlinked\":false}";
        let store = crate::memory::units();
        let [founder, child] = [1, 2].map(Uuid::from_u128);
        super::super::lineage_secrets::write_birth(&store, founder, founder).await.unwrap();
        assert!(!exists(&store, founder).await.unwrap());
        open_edge(&store, founder, child, 9_000, None).await.unwrap();
        close_edge(&store, founder, child).await.unwrap();
        let stored = manifest(founder).read(&store).await.unwrap().bytes.unwrap();
        assert_eq!(stored.as_ref(), GOLDEN);
        assert!(!decode(Some(&Bytes::from_static(GOLDEN))).unwrap().placed_ever());
    }

    #[tokio::test]
    async fn placed_ever_is_written_once_at_the_founder_and_survives_disposal() {
        let store = crate::memory::units();
        let [founder, child, sibling, unrelated] = [1, 2, 3, 4].map(Uuid::from_u128);
        for (database, parent) in [(founder, founder), (child, founder), (sibling, founder), (unrelated, unrelated)] {
            super::super::lineage_secrets::write_birth(&store, database, parent).await.unwrap();
        }
        for member in [child, sibling] {
            record_child(&store, founder, member, FORK, None).await.unwrap();
        }
        let (one, two) = tokio::join!(mark_placed_ever(&store, child), mark_placed_ever(&store, sibling));
        one.unwrap();
        two.unwrap();
        assert!(lineage(&store, founder).await.unwrap().placed_ever());
        assert!(!lineage(&store, child).await.unwrap().placed_ever());
        assert!(!exists(&store, unrelated).await.unwrap());

        let register = manifest(founder);
        let placed = register.read(&store).await.unwrap();
        mark_placed_ever(&store, founder).await.unwrap();
        assert!(register.is_current(&store, &placed).await.unwrap());
        assert!(remove(&store, founder).await.is_err());
        for member in [child, sibling] {
            forget_child(&store, founder, member).await.unwrap();
            remove(&store, member).await.unwrap();
            assert!(lineage(&store, founder).await.unwrap().placed_ever());
        }
        remove(&store, founder).await.unwrap();
        remove(&store, founder).await.unwrap();
        assert!(!exists(&store, founder).await.unwrap());
        assert!(lineage(&store, founder).await.unwrap().placed_ever());
        assert_eq!(mark_placed_ever(&store, founder).await.unwrap_err().code, crate::errors::LINEAGE_UNLINKED);
    }

    #[tokio::test]
    async fn a_birth_witness_survives_edge_closure_and_republication() {
        let store = crate::memory::units();
        let [parent, child, successor] = [1, 2, 3].map(Uuid::from_u128);
        open_edge(&store, parent, child, 9_000, None).await.unwrap();
        record_child(&store, parent, child, FORK, Some(Timestamp(200))).await.unwrap();
        close_edge(&store, parent, child).await.unwrap();
        record_child(&store, parent, child, FORK, Some(Timestamp(400))).await.unwrap();
        let birth = lineage(&store, child).await.unwrap().born_of.unwrap();
        assert_eq!(birth.t_birth_hi, Some(Timestamp(200)));
        assert!(edges(&store, parent).await.unwrap().is_empty());

        record_loss(&store, child, successor, 9, Some(Timestamp(800))).await.unwrap();
        let loss = lineage(&store, successor).await.unwrap().born_of.unwrap();
        assert_eq!(loss.birth, Birth::DeclaredLoss);
        assert_eq!(loss.t_birth_hi, Some(Timestamp(800)));
    }

    #[test]
    fn lineage_manifest_format_five_is_refused() {
        let old_body = serde_json::to_vec(&Lineage::default()).unwrap();
        assert_eq!(decode(Some(&framed(5, &old_body))).unwrap_err().code, crate::errors::LINEAGE_MANIFEST_FORMAT);
        assert!(decode(Some(&framed(6, &old_body))).is_ok());
    }

    #[tokio::test]
    async fn a_lineage_manifest_of_an_unknown_format_is_refused() {
        let store: Arc<UnitStore> = Arc::new(crate::memory::units());
        let (parent, child) = (Uuid::from_u128(1), Uuid::from_u128(2));
        record_child(store.as_ref(), parent, child, FORK, None).await.unwrap();
        assert_eq!(children(store.as_ref(), parent).await.unwrap(), BTreeSet::from([child]));

        let other = manifest(Uuid::from_u128(3));
        let observed = other.read(store.as_ref()).await.unwrap();
        assert!(other.swap(store.as_ref(), &observed, framed(FORMAT + 1, b"{}")).await.unwrap());
        let refused = lineage(store.as_ref(), Uuid::from_u128(3)).await.unwrap_err();
        assert_eq!((refused.category(), refused.code.name), (AnomalyCategory::Unsupported, crate::errors::LINEAGE_MANIFEST_FORMAT.name));
    }

    #[tokio::test]
    async fn child_membership_counts_across_pages_and_disposal_deletes_the_index_entry() {
        let store = crate::memory::units();
        let parent = Uuid::from_u128(1);
        for id in 2..=302 {
            record_child(&store, parent, Uuid::from_u128(id), FORK, None).await.unwrap();
        }
        let retired = Uuid::from_u128(130);
        record_child(&store, parent, retired, FORK, None).await.unwrap();
        assert_eq!(lineage(&store, parent).await.unwrap().live_children, 301);
        forget_child(&store, parent, retired).await.unwrap();
        forget_child(&store, parent, retired).await.unwrap();
        assert_eq!(record_child(&store, parent, retired, FORK, None).await.unwrap_err().code.name, "rtdb/lineage-unlinked");
        assert_eq!(lineage(&store, parent).await.unwrap().live_children, 300);
        assert_eq!(children(&store, parent).await.unwrap().len(), 300);
        assert!(has_child(&store, parent, Uuid::from_u128(302)).await.unwrap());
        assert!(!has_child(&store, parent, retired).await.unwrap());
        assert!(!contains(&store, &child_entry(parent, CHILDREN, retired).unwrap()).await.unwrap());
    }

    #[tokio::test]
    async fn an_interrupted_unlink_keeps_the_parent_until_the_count_is_settled() {
        let store = crate::memory::units();
        let [parent, child] = [1, 2].map(Uuid::from_u128);
        record_loss(&store, parent, child, 7, None).await.unwrap();
        edit(&store, parent, |manifest| {
            manifest.child_edit = Some(ChildEdit { id: Uuid::new_v4(), child, change: ChildChange::Unlink });
            Ok(true)
        }).await.unwrap();
        delete_child_entries(&store, parent, child).await.unwrap();
        assert!(lineage(&store, parent).await.unwrap().has_live_children());

        let (first, retry) = tokio::join!(forget_child(&store, parent, child), forget_child(&store, parent, child));
        first.unwrap();
        retry.unwrap();
        assert!(!lineage(&store, parent).await.unwrap().has_live_children());
        assert!(indexed(&store, parent, LOSSES).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_child_mutation_finishes_an_interrupted_birth_before_it_updates_the_count() {
        let store = crate::memory::units();
        let [parent, first, second] = [1, 2, 3].map(Uuid::from_u128);
        let born = Parent { database: parent, birth: FORK, source_through: 7, t_birth_hi: None };
        edit(&store, first, |manifest| {
            manifest.born_of = Some(born);
            Ok(true)
        }).await.unwrap();
        edit(&store, parent, |manifest| {
            manifest.live_children = 1;
            manifest.child_edit = Some(ChildEdit { id: Uuid::new_v4(), child: first, change: ChildChange::Link(born) });
            Ok(true)
        }).await.unwrap();
        let (retry, other) = tokio::join!(record_child(&store, parent, first, FORK, None), record_child(&store, parent, second, FORK, None));
        retry.unwrap();
        other.unwrap();
        assert_eq!(children(&store, parent).await.unwrap(), BTreeSet::from([first, second]));
        assert_eq!(lineage(&store, parent).await.unwrap().live_children, 2);
    }

    #[tokio::test]
    async fn of_writers_racing_different_manifests_from_one_read_exactly_one_wins_and_a_removed_manifest_reads_absent() {
        let store = crate::memory::units();
        let register = manifest(Uuid::from_u128(1));
        let observed = register.read(&store).await.unwrap();
        assert_eq!(observed.bytes, None);
        let mut won = Vec::new();
        for body in [&b"one"[..], b"two", b"three"] {
            won.push(register.swap(&store, &observed, framed(FORMAT, body)).await.unwrap());
        }
        assert_eq!(won, [true, false, false], "a register is created once from an absent read");
        let current = register.read(&store).await.unwrap();
        assert_eq!(current.bytes, Some(framed(FORMAT, b"one")));
        assert!(!register.is_current(&store, &observed).await.unwrap());
        assert!(register.swap(&store, &current, framed(FORMAT, b"two")).await.unwrap());
        assert!(!register.swap(&store, &current, framed(FORMAT, b"three")).await.unwrap(), "a stale witness loses");
        register.remove(&store).await.unwrap();
        register.remove(&store).await.unwrap();
        assert_eq!(register.read(&store).await.unwrap().bytes, None);
    }

    #[tokio::test]
    async fn a_format_3_manifest_without_the_children_counter_is_refused() {
        let store = crate::memory::units();
        let parent = Uuid::from_u128(1);
        let register = manifest(parent);
        let observed = register.read(&store).await.unwrap();
        let old = framed(3, br#"{"born_of":null,"edges":{}}"#);
        assert!(register.swap(&store, &observed, old).await.unwrap());
        assert_eq!(lineage(&store, parent).await.unwrap_err().code, crate::errors::LINEAGE_MANIFEST_FORMAT);
    }

    #[tokio::test]
    async fn a_birth_root_reference_belongs_to_its_one_parent_edge() {
        let store = crate::memory::units();
        let [parent, child, sibling, other] = [1, 2, 3, 4].map(Uuid::from_u128);
        reference_birth_root(&store, parent, child, 7, [1; 32]).await.unwrap();
        reference_birth_root(&store, parent, sibling, 8, [2; 32]).await.unwrap();
        reference_birth_root(&store, other, child, 9, [3; 32]).await.unwrap();

        release_birth_root(&store, parent, child).await.unwrap();
        assert_eq!(birth_root_references(&store, parent).await.unwrap(), BTreeMap::from([(sibling, (8, [2; 32]))]));
        assert_eq!(birth_root_references(&store, other).await.unwrap(), BTreeMap::from([(child, (9, [3; 32]))]));
    }

    #[tokio::test]
    async fn a_reverse_birth_reference_that_can_disappear_at_first_publish_is_refused() {
        let store = crate::memory::units();
        let [parent, child] = [1, 2].map(Uuid::from_u128);
        child_entry(parent, BIRTH_ROOTS, child).unwrap().write(&store, framed(1, &[0; 40])).await.unwrap();
        assert_eq!(birth_root_references(&store, parent).await.unwrap_err().code, crate::errors::FORK_ROOT_REFERENCE_FORMAT);
    }

    #[tokio::test]
    async fn a_format_2_manifest_with_embedded_children_is_refused() {
        let store: Arc<UnitStore> = Arc::new(crate::memory::units());
        let child = Uuid::from_u128(2);
        let old = manifest(child);
        let observed = old.read(store.as_ref()).await.unwrap();
        let body = br#"{"born_of":{"database":"00000000-0000-0000-0000-000000000001","birth":{"Fork":{"at":7,"as_of":null}}},"children":[],"edges":{}}"#;
        assert!(old.swap(store.as_ref(), &observed, framed(2, body)).await.unwrap());
        let refused = lineage(store.as_ref(), child).await.unwrap_err();
        assert_eq!((refused.category(), refused.code.name), (AnomalyCategory::Unsupported, crate::errors::LINEAGE_MANIFEST_FORMAT.name));
    }

    #[tokio::test]
    async fn a_childs_birth_is_its_fork_cut_only_when_both_manifests_record_the_fork() {
        let store: Arc<UnitStore> = Arc::new(crate::memory::units());
        let [parent, forked, as_of, successor, stranger, unrecorded] = [1, 2, 3, 4, 5, 6].map(Uuid::from_u128);
        record_child(store.as_ref(), parent, forked, Birth::Fork { at: 7, as_of: None }, None).await.unwrap();
        record_child(store.as_ref(), parent, as_of, Birth::Fork { at: 7, as_of: Some(650) }, None).await.unwrap();
        record_loss(store.as_ref(), parent, successor, 5, None).await.unwrap();
        record_child(store.as_ref(), stranger, Uuid::from_u128(7), FORK, None).await.unwrap();
        record_child(store.as_ref(), parent, unrecorded, FORK, None).await.unwrap();
        remove(store.as_ref(), unrecorded).await.unwrap();

        let birth = |child| child_birth(store.as_ref(), parent, child);
        assert_eq!(birth(forked).await.unwrap(), ChildBirth::Forked { at: 7, as_of: None });
        assert_eq!(birth(as_of).await.unwrap(), ChildBirth::Forked { at: 7, as_of: Some(650) });
        assert_eq!(birth(successor).await.unwrap(), ChildBirth::NotForked, "a loss successor is no fork");
        assert_eq!(birth(stranger).await.unwrap(), ChildBirth::NotForked, "a database the parent does not list");
        assert_eq!(birth(Uuid::from_u128(7)).await.unwrap(), ChildBirth::NotForked, "another parent's child");
        assert_eq!(birth(unrecorded).await.unwrap(), ChildBirth::Unrecorded, "listed, with no manifest of its own here");
    }

    #[tokio::test]
    async fn a_loss_successor_retains_exactly_the_source_cut_it_inherited() {
        let store = crate::memory::units();
        let [lost, successor] = [1, 2].map(Uuid::from_u128);
        record_loss(&store, lost, successor, 7, None).await.unwrap();
        record_loss(&store, lost, successor, 7, None).await.unwrap();
        let refused = record_loss(&store, lost, successor, 8, None).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::FORK_PARENT_CONFLICT);
        let birth = lineage(&store, successor).await.unwrap().born_of.unwrap();
        assert_eq!((birth.database, birth.birth, birth.source_through), (lost, Birth::DeclaredLoss, 7));
        assert_eq!(loss_links(&store, [lost]).await.unwrap(), BTreeSet::from([(lost, successor)]));
    }

    /// SHARD-v2 R60 §2 H5 (unrun): every database a `Prepare` of a lost home created is recorded as its retired owner under the
    /// owner, idempotently, and is disposable only once the successor materialized and every carried hold passed the cut.
    #[tokio::test]
    async fn a_lost_homes_owners_are_retired_until_its_successor_materialized_and_its_holds_passed_the_cut() {
        let store: Arc<UnitStore> = Arc::new(crate::memory::units());
        let [lost, successor, owner] = [1, 2, 3].map(Uuid::from_u128);
        retire_lost_owners(store.as_ref(), lost, successor, 30, [owner, lost, successor]).await.unwrap();
        retire_lost_owners(store.as_ref(), lost, successor, 30, [owner]).await.unwrap();
        assert_eq!(lost_owner_of(store.as_ref(), owner).await.unwrap(), vec![LostOwner { lost, successor, cut: 30 }]);
        assert_eq!(retired_owners_of(store.as_ref(), successor).await.unwrap(), vec![(owner, LostOwner { lost, successor, cut: 30 })],
            "the successor names the owners it drives to disposal");
        assert!(retired_owners_of(store.as_ref(), owner).await.unwrap().is_empty(), "N = 1 and every other database name none");
        assert!(lost_owner_of(store.as_ref(), lost).await.unwrap().is_empty(), "the lost home and the successor are no retired owners");
        assert!(!lost_owner_disposable(false, [], 30), "before ForkMaterialized");
        assert!(!lost_owner_disposable(true, [Some(30)], 30), "a carried hold at C still reads the owner's files");
        assert!(lost_owner_disposable(true, [Some(31)], 30));
        assert!(lost_owner_disposable(true, [], 30), "every carried hold lapsed");
    }

    #[tokio::test]
    async fn a_reference_between_databases_stands_until_retired_under_its_tag_and_a_rewrite_outlives_a_stale_retirement() {
        // SHARD-v2 R60 P1 §6: split (receiver -> giver, via home), merge (home -> giver), birth (child -> every owner).
        let store: Arc<UnitStore> = Arc::new(crate::memory::units());
        let [home, giver, receiver, child, other] = [1, 2, 3, 4, 5].map(Uuid::from_u128);
        assert!(incoming_references(store.as_ref(), giver).await.unwrap().is_empty(), "N = 1: no database is referred to");
        let split = CollectionReference { referrer: receiver, listing_catalog: Some(home) };
        reference(store.as_ref(), giver, split).await.unwrap();
        reference(store.as_ref(), giver, CollectionReference { referrer: home, listing_catalog: None }).await.unwrap();
        reference_owners(store.as_ref(), child, [giver, other, child]).await.unwrap();
        let standing: BTreeSet<Uuid> = incoming_references(store.as_ref(), giver).await.unwrap().into_iter()
            .map(|(reference, _)| reference.referrer).collect();
        assert_eq!(standing, BTreeSet::from([receiver, home, child]));
        assert!(incoming_references(store.as_ref(), child).await.unwrap().is_empty(), "a birth never refers a child to itself");
        assert_eq!(reference(store.as_ref(), home, CollectionReference { referrer: receiver, listing_catalog: Some(home) }).await.unwrap_err().code.name,
            crate::errors::DATABASE_REFERENCE.name, "a database never refers to itself");

        let tag_of = |references: Vec<(CollectionReference, Tag)>, referrer| references.into_iter()
            .find(|(reference, _)| reference.referrer == referrer).map(|(_, tag)| tag).unwrap();
        let stale = tag_of(incoming_references(store.as_ref(), giver).await.unwrap(), receiver);
        reference(store.as_ref(), giver, split).await.unwrap();
        assert!(!retire_reference(store.as_ref(), giver, receiver, &stale).await.unwrap(),
            "a retirement judged before the reference was written again does not delete it");
        let fresh = tag_of(incoming_references(store.as_ref(), giver).await.unwrap(), receiver);
        assert!(retire_reference(store.as_ref(), giver, receiver, &fresh).await.unwrap());
        assert!(incoming_references(store.as_ref(), giver).await.unwrap().iter().all(|(reference, _)| reference.referrer != receiver));
        remove(store.as_ref(), giver).await.unwrap();
        assert!(incoming_references(store.as_ref(), giver).await.unwrap().is_empty(), "a removed owner keeps no reference");
    }
}

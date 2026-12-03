//! Collection (IDEAL §5): one database at a time, driven by the events that retire its files, never by a pass over
//! the domain. Several collectors may run for one database at once; no clock and no grace decide a deletion.
//!
//! - Each holder registers its retained roots under `roots/<inc>`, before it announces a new one, and records what
//!   each root retires under `collection/retired/<inc>` ([`retirements`]) before its `Announce`.
//! - A pass over database `D` reads `D`'s retirement records and tenure tags, and deletes a retired or orphaned
//!   object only once no current root of `D`'s lineage reaches it: `D`'s ancestors and every descendant, ended ones
//!   included, found through the lineage manifests and bounded by fork depth and fan-out.
//! - A root of `D` at or past the position a record names reaches nothing the record retires, since a retired file
//!   never reappears; a record waits while `D` still has a current root before that position.
//! - Just before each deletion the collector re-reads the lineage's registries and manifests, and walks any root that
//!   appeared since.
//! - A root that leaves the registry is no longer walked; a read still on it restarts on its database's newest root
//!   once a file it needs has gone.
//! - Each pass prunes the database's own sessions whose leases expired, widened by the domain's clock drift.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use futures::StreamExt;
use rtdb_index::{catalog::{BoundedCatalog, root_name}, fold_meta::MAX_FORK_DEPTH};
use rtdb_storage::sealing::unit_keys::{unit_key_generation, unit_key_object};
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_stream_journal::Epoch;
use rtdb_types::{Anomaly, LineageKeys, LineageSecrets, ObjectNameKey, Result, Timestamp, kernel::{Incarnation, KeyName, ObjectRef, Pos}};
use uuid::Uuid;

use super::{
    DomainStorage,
    versioned::{Versioned, delete_missing_ok},
};

mod condemned;
mod retirements;
mod root_objects;

pub(crate) use retirements::{Retirement, record as record_retirement};

pub(crate) use condemned::{condemn_copies, copies_owed};

const ROOTS: &str = "roots";
const PAGES: &str = "catalog";
const OBJECTS: &str = "~objects";
const DISPOSED: &str = "disposed";

/// The most fork children one database may have: a fork past it is refused, so with [`MAX_FORK_DEPTH`] it bounds the
/// lineage a collection pass reads. A pass that finds more refuses, and deletes nothing.
pub const MAX_FORK_FANOUT: usize = 256;

/// What one collection pass of a database did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Collected {
    pub deleted: usize,
    /// Retirement records and orphaned uploads a later event has to come back for.
    pub pending: usize,
}

/// What the domain-wide audit found. It reads three listings and never deletes, nor starts a pass.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Audit {
    /// Each database's pending retirement records.
    pub retirements: BTreeMap<Uuid, usize>,
    /// Each database's tenure tags: uploads no root has yet been seen to reach.
    pub tagged: BTreeMap<Uuid, usize>,
    /// Disposed databases whose tombstone remains.
    pub disposed: usize,
    /// Stored pages and published objects that nothing accounts for: no tenure tag, no retirement record and no
    /// `unrooted` entry names them, and no current root reaches them. Every upload is tagged before it is written, so
    /// each one is an incident to investigate; the audit deletes none.
    pub strays: Vec<ObjectKey>,
    /// Databases whose records, tags, manifests or roots the audit could not read. While any is listed the audit names
    /// no stray, since what it could not read may account for one.
    pub unreadable: BTreeSet<Uuid>,
}

/// How far collecting a disposed incarnation has got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DisposalProgress {
    /// Something is left; `until` is the earliest instant more of it can go.
    Remaining { until: Timestamp },
    /// Its registry, its prefixes and its ledgers are all gone.
    Gone,
}

/// A registered root: the position it covers, its top digest and the key generations its announcement names.
pub(crate) type RegisteredRoot = (u64, [u8; 32], Vec<KeyName>);

pub(crate) fn micros(duration: Duration) -> i64 { i64::try_from(duration.as_micros()).unwrap_or(i64::MAX) }

/// A root of this incarnation that the fork child `child` starts from, registered by the parent's holder while its fold
/// pins it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegisteredPin {
    pub(crate) child: Uuid,
    pub(crate) root: RegisteredRoot,
}

/// One incarnation's registry: the tenure that wrote it, its registered roots and the roots its fork children pin.
/// `pending` names the registered root, if any, whose `Announce` was not yet appended when it was registered; every
/// other root in `live` is announced.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Registry {
    epoch: u64,
    live: Vec<RegisteredRoot>,
    pins: Vec<RegisteredPin>,
    pending: Vec<(u64, [u8; 32])>,
}

fn registry(inc: Uuid) -> Versioned {
    Versioned::new(format!("{ROOTS}/{}", inc.simple()))
}

/// Replaces `inc`'s registered roots, unless a holder under a later tenure registered first: `roots` are announced, and
/// `pending` is about to be.
pub(crate) async fn register_roots(
    store: &dyn ObjectStore, inc: Uuid, epoch: Epoch, roots: impl IntoIterator<Item = RegisteredRoot>,
    pending: Option<RegisteredRoot>, pins: Vec<RegisteredPin>,
) -> Result<()> {
    let mut roots: Vec<RegisteredRoot> = roots.into_iter().collect();
    let mut unannounced = Vec::new();
    if let Some(pending) = pending
        && !roots.iter().any(|(through, digest, _)| (*through, *digest) == (pending.0, pending.1))
    {
        unannounced.push((pending.0, pending.1));
        roots.push(pending);
    }
    let registry = registry(inc);
    loop {
        let observed = registry.read(store).await?;
        let current = observed.bytes.as_ref().map(|bytes| decode_registry(bytes)).transpose()?.unwrap_or_default();
        if observed.bytes.is_some() && current.epoch > epoch.0 {
            return Ok(());
        }
        let next = Registry { epoch: epoch.0, live: roots.clone(), pins: pins.clone(), pending: unannounced.clone() };
        if registry.swap(store, &observed, encode_registry(&next)?).await? {
            return Ok(());
        }
    }
}

impl Registry {
    /// The roots collection walks: every registered and pinned one.
    fn walked(&self) -> impl Iterator<Item = &RegisteredRoot> {
        self.live.iter().chain(self.pins.iter().map(|pin| &pin.root))
    }

    /// The registered roots whose `Announce` was appended before they were registered.
    fn announced(&self) -> impl Iterator<Item = (u64, [u8; 32])> + '_ {
        self.live.iter().map(|(through, digest, _)| (*through, *digest)).filter(|root| !self.pending.contains(root))
    }
}

/// `inc`'s registry, if it has one.
async fn read_registry(store: &dyn ObjectStore, inc: Uuid) -> Result<Option<Registry>> {
    registry(inc).read(store).await?.bytes.map(|bytes| decode_registry(&bytes)).transpose()
}

/// The key generations every incarnation's registered and pinned roots name. A fork child's root names the parent's
/// generations its inherited files and pages are sealed under.
pub(crate) async fn named_generations(store: &dyn ObjectStore) -> Result<BTreeSet<KeyName>> {
    let mut named = BTreeSet::new();
    for (_, registry) in registries(store).await? {
        named.extend(registry.walked().flat_map(|(_, _, keys)| keys.iter().copied()));
    }
    Ok(named)
}

/// For each generation a registered or pinned root names, the incarnations whose registries hold such a root.
pub(crate) async fn generation_namers(store: &dyn ObjectStore) -> Result<BTreeMap<KeyName, BTreeSet<Uuid>>> {
    let mut namers: BTreeMap<KeyName, BTreeSet<Uuid>> = BTreeMap::new();
    for (inc, registry) in registries(store).await? {
        let registered = registry.live.iter().chain(registry.pins.iter().map(|pin| &pin.root));
        for key in registered.flat_map(|(_, _, keys)| keys.iter().copied()) {
            namers.entry(key).or_default().insert(inc);
        }
    }
    Ok(namers)
}

/// The incarnations whose newest registered root records `ancestor` among its fork ancestors, or descends from a lost
/// incarnation `ancestor` succeeded, with fewer of its erasure notices applied than through `through`.
pub(crate) async fn notice_laggards(
    store: &Arc<dyn ObjectStore>, secrets: &dyn LineageSecrets, cache: Arc<rtdb_index::catalog::PageCache>, ancestor: Uuid, through: u64,
) -> Result<BTreeSet<Uuid>> {
    let mut laggards = BTreeSet::new();
    let links = crate::domain::lost_successors(store.as_ref()).await?;
    for (inc, registry) in registries(store.as_ref()).await? {
        if inc == ancestor { continue; }
        let Some((at, digest, _)) = registry.live.iter().max_by_key(|(at, _, _)| *at) else { continue };
        let catalog = BoundedCatalog::install(root_ref(inc, *at, *digest), store, object_names(secrets, inc).await?, Arc::clone(&cache)).await?;
        let lags = catalog.fold_meta()?.is_some_and(|meta| {
            let as_ancestor = meta.ancestors().iter().find(|entry| entry.incarnation == *ancestor.as_bytes());
            match as_ancestor {
                Some(entry) => entry.applied < through,
                None => meta.ancestors().iter()
                    .any(|entry| crate::domain::successor_chain(&links, Uuid::from_bytes(entry.incarnation)).contains(&ancestor))
                    && meta.successor_applied(*ancestor.as_bytes()) < through,
            }
        });
        if lags {
            laggards.insert(inc);
        }
    }
    Ok(laggards)
}

/// The incarnations whose newest registered root descends from `ancestor` and still reads `group`, the ancestor's
/// custody group. A root's ancestors list every ancestor, not only the parent, so a descendant is found whether or not
/// the incarnations between them are pinned, registered or ended; its fold carries the group only if it forked after
/// the group's creation, and it reads the group's rows until it revokes the group itself.
pub(crate) async fn custody_readers(
    store: &Arc<dyn ObjectStore>, secrets: &dyn LineageSecrets, cache: Arc<rtdb_index::catalog::PageCache>, ancestor: Uuid, group: [u8; 16],
) -> Result<BTreeSet<Uuid>> {
    let mut readers = BTreeSet::new();
    for (inc, registry) in registries(store.as_ref()).await? {
        if inc == ancestor { continue; }
        let Some((at, digest, _)) = registry.live.iter().max_by_key(|(at, _, _)| *at) else { continue };
        let catalog = BoundedCatalog::install(root_ref(inc, *at, *digest), store, object_names(secrets, inc).await?, Arc::clone(&cache)).await?;
        let reads = catalog.fold_meta()?.is_some_and(|meta| {
            meta.ancestors().iter().any(|entry| entry.incarnation == *ancestor.as_bytes())
                && meta.custody_origin(group) == Some(*ancestor.as_bytes())
                && meta.custody_revocation(group).is_none()
        });
        if reads {
            readers.insert(inc);
        }
    }
    Ok(readers)
}

/// Whether `inc`'s newest registered root has applied fewer of an ancestor's erasure notices than that ancestor wrote.
pub(crate) async fn owes_notices(
    store: &Arc<dyn ObjectStore>, secrets: &dyn LineageSecrets, cache: Arc<rtdb_index::catalog::PageCache>, domain: &str, inc: Uuid,
) -> Result<bool> {
    let Some(bytes) = registry(inc).read(store.as_ref()).await?.bytes else { return Ok(false) };
    let Some((at, digest, _)) = decode_registry(&bytes)?.live.into_iter().max_by_key(|(at, _, _)| *at) else { return Ok(false) };
    let catalog = BoundedCatalog::install(root_ref(inc, at, digest), store, object_names(secrets, inc).await?, cache).await?;
    let Some(meta) = catalog.fold_meta()? else { return Ok(false) };
    let links = crate::domain::lost_successors(store.as_ref()).await?;
    let mut lines: Vec<(Uuid, u64)> = meta.ancestors().iter()
        .map(|ancestor| (Uuid::from_bytes(ancestor.incarnation), ancestor.applied)).collect();
    for ancestor in meta.ancestors() {
        for successor in crate::domain::successor_chain(&links, Uuid::from_bytes(ancestor.incarnation)) {
            if successor != inc && !lines.iter().any(|(line, _)| *line == successor) {
                lines.push((successor, meta.successor_applied(*successor.as_bytes())));
            }
        }
    }
    for (line, applied) in lines {
        let listed = crate::multi::notices::listed(store.as_ref(), domain, line).await?;
        if listed.last().is_some_and(|(position, _)| *position > applied) {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn registries(store: &dyn ObjectStore) -> Result<Vec<(Uuid, Registry)>> {
    let mut registries = Vec::new();
    for object in store.list(Some(&ObjectKey::new(ROOTS)?)).await? {
        let mut parts = object.key.as_str().split('/');
        let (Some(ROOTS), Some(inc)) = (parts.next(), parts.next()) else { continue };
        let Ok(inc) = Uuid::try_parse(inc) else { continue };
        let Some(bytes) = registry(inc).read(store).await?.bytes else { continue };
        registries.push((inc, decode_registry(&bytes)?));
    }
    Ok(registries)
}

/// The keys `inc`'s registered root through `through` with top digest `digest` names, or `None` when it is not registered.
pub(crate) async fn registered_root(store: &dyn ObjectStore, inc: Uuid, through: u64, digest: [u8; 32]) -> Result<Option<Vec<KeyName>>> {
    let Some(bytes) = registry(inc).read(store).await?.bytes else { return Ok(None) };
    Ok(decode_registry(&bytes)?.live.into_iter()
        .find(|(registered, top, _)| (*registered, *top) == (through, digest))
        .map(|(_, _, keys)| keys))
}

/// Deregisters every root of the disposed `inc`; a read still on one restarts on a live root when a file goes.
pub(crate) async fn unregister_roots(store: &dyn ObjectStore, inc: Uuid) -> Result<()> {
    deregister_roots(store, inc, &[]).await
}

/// Deregisters every root of the disposed `inc` but the pins in `kept`.
async fn deregister_roots(store: &dyn ObjectStore, inc: Uuid, kept: &[RegisteredPin]) -> Result<()> {
    let registry = registry(inc);
    loop {
        let observed = registry.read(store).await?;
        let Some(bytes) = observed.bytes.as_ref() else { return Ok(()) };
        let current = decode_registry(bytes)?;
        let next = Registry { epoch: current.epoch, live: Vec::new(), pins: kept.to_vec(), pending: Vec::new() };
        if next.pins.is_empty() {
            return registry.remove(store).await;
        }
        if registry.swap(store, &observed, encode_registry(&next)?).await? {
            return Ok(());
        }
    }
}

/// Whether `inc` has registered at least one root of its own.
pub(crate) async fn has_registered_root(store: &dyn ObjectStore, inc: Uuid) -> Result<bool> {
    let Some(bytes) = registry(inc).read(store).await?.bytes else { return Ok(false) };
    Ok(!decode_registry(&bytes)?.live.is_empty())
}

/// Removes `inc`'s registry outright, as though it had never registered a root.
#[cfg(test)]
pub(crate) async fn forget_roots(store: &dyn ObjectStore, inc: Uuid) -> Result<()> {
    registry(inc).remove(store).await
}

fn malformed() -> Anomaly { Anomaly::fault("rtdb/root-registry", "A root registry is malformed") }

fn encode_registry(registry: &Registry) -> Result<Bytes> {
    let mut bytes = registry.epoch.to_be_bytes().to_vec();
    let live = u32::try_from(registry.live.len()).map_err(|_| Anomaly::fault("rtdb/root-registry", "Too many registered roots"))?;
    bytes.extend_from_slice(&live.to_be_bytes());
    for root in &registry.live {
        encode_root(&mut bytes, root)?;
    }
    let pins = u32::try_from(registry.pins.len()).map_err(|_| Anomaly::fault("rtdb/root-registry", "Too many pinned roots"))?;
    bytes.extend_from_slice(&pins.to_be_bytes());
    for pin in &registry.pins {
        bytes.extend_from_slice(pin.child.as_bytes());
        encode_root(&mut bytes, &pin.root)?;
    }
    let pending = u32::try_from(registry.pending.len()).map_err(|_| Anomaly::fault("rtdb/root-registry", "Too many pending roots"))?;
    bytes.extend_from_slice(&pending.to_be_bytes());
    for (through, digest) in &registry.pending {
        bytes.extend_from_slice(&through.to_be_bytes());
        bytes.extend_from_slice(digest);
    }
    Ok(Bytes::from(bytes))
}

fn encode_root(bytes: &mut Vec<u8>, (through, digest, keys): &RegisteredRoot) -> Result<()> {
    bytes.extend_from_slice(&through.to_be_bytes());
    bytes.extend_from_slice(digest);
    let count = u16::try_from(keys.len()).map_err(|_| Anomaly::fault("rtdb/root-registry", "A root names too many keys"))?;
    bytes.extend_from_slice(&count.to_be_bytes());
    for key in keys {
        bytes.extend_from_slice(&key.domain.0);
        bytes.extend_from_slice(&key.generation.to_be_bytes());
    }
    Ok(())
}

fn decode_registry(bytes: &[u8]) -> Result<Registry> {
    let (epoch, rest) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
    let (live, mut rest) = rest.split_first_chunk::<4>().ok_or_else(malformed)?;
    let mut registry = Registry { epoch: u64::from_be_bytes(*epoch), ..Registry::default() };
    for _ in 0..u32::from_be_bytes(*live) {
        let (root, tail) = decode_root(rest)?;
        registry.live.push(root);
        rest = tail;
    }
    let (pins, tail) = rest.split_first_chunk::<4>().ok_or_else(malformed)?;
    rest = tail;
    for _ in 0..u32::from_be_bytes(*pins) {
        let (child, tail) = rest.split_first_chunk::<16>().ok_or_else(malformed)?;
        let (root, tail) = decode_root(tail)?;
        registry.pins.push(RegisteredPin { child: Uuid::from_bytes(*child), root });
        rest = tail;
    }
    let (pending, tail) = rest.split_first_chunk::<4>().ok_or_else(malformed)?;
    rest = tail;
    for _ in 0..u32::from_be_bytes(*pending) {
        let (through, tail) = rest.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (digest, tail) = tail.split_first_chunk::<32>().ok_or_else(malformed)?;
        registry.pending.push((u64::from_be_bytes(*through), *digest));
        rest = tail;
    }
    if !rest.is_empty() {
        return Err(malformed());
    }
    Ok(registry)
}

fn decode_root(bytes: &[u8]) -> Result<(RegisteredRoot, &[u8])> {
    let (through, tail) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
    let (digest, tail) = tail.split_first_chunk::<32>().ok_or_else(malformed)?;
    let (count, mut tail) = tail.split_first_chunk::<2>().ok_or_else(malformed)?;
    let mut keys = Vec::new();
    for _ in 0..u16::from_be_bytes(*count) {
        let (domain, after) = tail.split_first_chunk::<32>().ok_or_else(malformed)?;
        let (generation, after) = after.split_first_chunk::<8>().ok_or_else(malformed)?;
        keys.push(KeyName { domain: Incarnation(*domain), generation: u64::from_be_bytes(*generation) });
        tail = after;
    }
    Ok(((u64::from_be_bytes(*through), *digest, keys), tail))
}

fn root_ref(inc: Uuid, through: u64, digest: [u8; 32]) -> ObjectRef {
    ObjectRef { name: root_name(crate::head::incarnation(inc), Pos(through)), digest }
}

/// The key `inc`'s catalog top pages are named under, from its lineage secret.
pub(crate) async fn object_names(secrets: &dyn LineageSecrets, inc: Uuid) -> Result<ObjectNameKey> {
    Ok(LineageKeys::of(&*secrets.of(*inc.as_bytes())).await?.object_names().clone())
}

/// A root with the database whose lineage names its top page, which a walk of it has to know.
#[derive(Clone, Copy, Debug)]
struct DbRoot {
    db: Uuid,
    root: ObjectRef,
}

fn db_root(db: Uuid, through: u64, digest: [u8; 32]) -> DbRoot { DbRoot { db, root: root_ref(db, through, digest) } }

/// A root, identified for the walked set; `ObjectRef` has no order.
fn identity(root: &ObjectRef) -> (Vec<u8>, u64, [u8; 32]) {
    (root.name.incarnation.0.to_vec(), root.name.seq, root.digest)
}

/// A current root of a lineage member: the database whose root it is, its announced position and its top digest.
type Root = (Uuid, u64, [u8; 32]);

/// The lineage a pass over one database protects: the database's ancestors and every descendant, ended ones included,
/// with the current roots of each, and what the roots walked so far reach.
struct Family<'a> {
    storage: &'a DomainStorage,
    disposed: BTreeSet<Uuid>,
    /// The roots each member's `ForkRoot` is born on, read once per member: a child records itself in the lineage
    /// before it writes one.
    births: BTreeMap<Uuid, Option<Root>>,
    roots: BTreeSet<Root>,
    walked: BTreeSet<Root>,
    reach: BTreeSet<ObjectKey>,
}

impl<'a> Family<'a> {
    async fn of(storage: &'a DomainStorage, db: Uuid) -> Result<Self> {
        let mut family = Self {
            storage, disposed: BTreeSet::new(), births: BTreeMap::new(),
            roots: BTreeSet::new(), walked: BTreeSet::new(), reach: BTreeSet::new(),
        };
        family.refresh(db).await?;
        Ok(family)
    }

    /// Re-reads the lineage from `db` and every member's registry, manifest and birth root.
    async fn refresh(&mut self, db: Uuid) -> Result<()> {
        let store = self.storage.store.as_ref();
        let mut top = db;
        for depth in 0.. {
            let Some(parent) = super::lineage::lineage(store, top).await?.parent else { break };
            if depth >= MAX_FORK_DEPTH {
                return Err(Anomaly::fault("rtdb/lineage-too-deep", "A database's lineage is deeper than a fork may go"));
            }
            top = parent;
        }
        let (mut members, mut roots, mut disposed) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        let mut next = vec![(top, 0)];
        while let Some((member, depth)) = next.pop() {
            if !members.insert(member) { continue; }
            let lineage = super::lineage::lineage(store, member).await?;
            if lineage.children.len() > MAX_FORK_FANOUT || (depth >= MAX_FORK_DEPTH && !lineage.children.is_empty()) {
                return Err(Anomaly::fault("rtdb/lineage-too-wide", "A database's lineage is wider or deeper than collection reads"));
            }
            next.extend(lineage.children.iter().map(|child| (*child, depth + 1)));
            if current_roots(store, member, &lineage, &mut self.births, &mut roots).await? {
                disposed.insert(member);
            }
        }
        (self.roots, self.disposed) = (roots, disposed);
        Ok(())
    }

    /// Whether a root of `db` before `at` is current: the record at `at` waits for it.
    fn holds_before(&self, db: Uuid, at: u64) -> bool {
        self.roots.iter().any(|(owner, through, _)| *owner == db && *through < at)
    }

    /// Whether a current root reaches `key`, walking only roots of other databases than `except` and any root not yet
    /// walked. A record's own database is excepted: its roots at or past the record reach nothing it retires.
    /// Walks one root at a time, so a key an early root reaches stops the walk there.
    async fn reaches(&mut self, key: &ObjectKey, except: Option<Uuid>) -> Result<bool> {
        let fresh: Vec<Root> = self.roots.iter()
            .filter(|root| Some(root.0) != except && !self.walked.contains(*root)).copied().collect();
        for root @ (db, through, digest) in fresh {
            if self.reach.contains(key) { break; }
            self.storage.reach(&[db_root(db, through, digest)], &mut self.reach).await?;
            self.walked.insert(root);
        }
        Ok(self.reach.contains(key))
    }

}

/// Adds `member`'s current roots to `roots`: its registered and pinned roots, the roots its fork edges pin, and unless
/// it is disposed the root its newest root object names, read once per member into `births`. Returns whether `member`
/// is disposed.
async fn current_roots(
    store: &dyn ObjectStore, member: Uuid, lineage: &super::lineage::Lineage, births: &mut BTreeMap<Uuid, Option<Root>>,
    roots: &mut BTreeSet<Root>,
) -> Result<bool> {
    for edge in lineage.edges.values() {
        roots.extend(edge.pinned().map(|(at, digest)| (member, *at, *digest)));
    }
    if let Some(registry) = read_registry(store, member).await? {
        roots.extend(registry.walked().map(|(through, digest, _)| (member, *through, *digest)));
    }
    if super::disposed(store, member).await? {
        return Ok(true);
    }
    if !births.contains_key(&member) {
        let birth = match crate::multi::roots::newest_cold(store, member).await? {
            Some(crate::ColdRoot::Fork(fork)) => Some((fork.parent, fork.at, fork.root)),
            Some(crate::ColdRoot::Root(root)) => Some((member, root.announce.through.0, root.announce.root)),
            Some(crate::ColdRoot::Empty { .. }) | None => None,
        };
        births.insert(member, birth);
    }
    roots.extend(births[&member]);
    Ok(false)
}

impl DomainStorage {
    /// Whether `inc`'s root through `through` with top digest `digest` is still registered, so that collection walks from it.
    /// A reader leases a root first and checks this second: once both hold, collection can no longer take the root's files.
    pub async fn root_registered(&self, inc: Uuid, through: u64, digest: [u8; 32]) -> Result<bool> {
        Ok(registered_root(self.store.as_ref(), inc, through, digest).await?.is_some())
    }

    /// One collection pass of `db` (IDEAL §5), run by each event that may let one of its files go: a root cut's
    /// `Collect` item, an epoch trim, a fork edge closing or a pin released (for the parent), a tenure ending, and a
    /// disposal.
    ///
    /// - Each retirement record of `db` whose objects no current root of its lineage reaches is carried out and deleted.
    /// - Each object `db` uploaded under an ended tenure and no current root reaches is deleted, unless a `Publish` that
    ///   names it waits for a root.
    /// - `db`'s superseded root objects are retired.
    /// - A disposed `db` is collected as [`Self::collect_disposed`] does.
    pub async fn collect_db(&self, db: Uuid) -> Result<Collected> {
        if super::disposed(self.store.as_ref(), db).await? {
            return Ok(self.dispose_pass(db).await?.0);
        }
        self.prune_sessions(db).await?;
        let mut family = Family::of(self, db).await?;
        let mut collected = self.settle_records(&mut family, db).await?;
        collected.deleted += self.collect_orphans(&mut family, db).await?;
        let cache = crate::multi::page_cache(self.options.cache_bytes, &self.options.memory);
        collected.deleted += root_objects::retire_root_objects(&self.store, self.object_names(db).await?, cache, db).await?;
        Ok(collected)
    }

    /// Carries out `db`'s retirement records: for each, in root order, deletes every object it retires that no current
    /// root of the lineage reaches, then the record once none is left. Untags first what a root of `db` that was
    /// announced adds, since reachability governs it from then on.
    async fn settle_records(&self, family: &mut Family<'_>, db: Uuid) -> Result<Collected> {
        let store = self.store.as_ref();
        let records = retirements::pending(store, db).await?;
        if records.is_empty() {
            return Ok(Collected::default());
        }
        let announced: BTreeSet<(u64, [u8; 32])> = read_registry(store, db).await?.iter().flat_map(Registry::announced).collect();
        let tags = super::tags::of(store, db).await?;
        for (_, record) in records.iter().filter(|(_, record)| announced.contains(&(record.at, record.root))) {
            for key in record.added()? {
                if let Some(tags) = tags.get(&key) { super::tags::untag(store, tags).await?; }
            }
        }
        let mut collected = Collected::default();
        let mut deleted = Vec::new();
        for (record_key, record) in records {
            if family.holds_before(db, record.at) {
                collected.pending += 1;
                continue;
            }
            let mut left = false;
            for key in record.retired()? {
                // A unit key that still wraps a live generation is the keyring step's, not the record's.
                if let Some(generation) = unit_key_generation(&key)
                    && !self.keys.destroyed(generation).await?
                {
                    continue;
                }
                family.refresh(db).await?;
                if family.holds_before(db, record.at) {
                    left = true;
                    break;
                }
                if family.reaches(&key, Some(db)).await? {
                    left = true;
                    continue;
                }
                delete_missing_ok(store, &key).await?;
                if let Some(tags) = tags.get(&key) { super::tags::untag(store, tags).await?; }
                deleted.push(key);
            }
            if left {
                collected.pending += 1;
            } else {
                delete_missing_ok(store, &record_key).await?;
            }
        }
        collected.deleted += deleted.len();
        self.puncture_retired(db, &deleted).await?;
        Ok(collected)
    }

    /// The keyring step of IDEAL §5 GC: punctures, in `db`'s keyring, the keys of the objects this pass deleted, and
    /// deletes a keyring once its objects are gone. A no-op until the keyring lane lands (`eg-w4/keyring`).
    async fn puncture_retired(&self, _db: Uuid, _deleted: &[ObjectKey]) -> Result<()> {
        Ok(())
    }

    /// Deletes what `db` uploaded under a tenure that has ended and no current root of the lineage reaches, keeping what
    /// a `Publish` beyond `db`'s newest root names. An object a root reaches loses its tag instead.
    /// Reads `db`'s own tags only, so a database whose tenures have not changed costs one listing.
    async fn collect_orphans(&self, family: &mut Family<'_>, db: Uuid) -> Result<usize> {
        let store = self.store.as_ref();
        let tags = super::tags::of(store, db).await?;
        let ended_before = if family.disposed.contains(&db) {
            u64::MAX
        } else {
            read_registry(store, db).await?.map_or(0, |registry| registry.epoch)
        };
        let ended: Vec<(&ObjectKey, &Vec<super::tags::Tag>)> = tags.iter()
            .filter(|(_, tags)| tags.iter().all(|tag| tag.epoch < ended_before)).collect();
        if ended.is_empty() {
            return Ok(0);
        }
        let kept = self.unrooted(db).await?;
        let mut deleted = 0;
        for (key, tags) in ended {
            if kept.contains(key) { continue; }
            family.refresh(db).await?;
            if family.reaches(key, None).await? || self.is_current_root_object(family, db, key).await? {
                super::tags::untag(store, tags).await?;
                continue;
            }
            delete_missing_ok(store, key).await?;
            super::tags::untag(store, tags).await?;
            deleted += 1;
        }
        Ok(deleted)
    }

    /// Whether `key` is the object of a root of `db` that is current: one root retirement, not its tag, governs.
    async fn is_current_root_object(&self, family: &Family<'_>, db: Uuid, key: &ObjectKey) -> Result<bool> {
        if !key.as_str().starts_with(&format!("db/{db}/roots/")) {
            return Ok(false);
        }
        let bytes = match self.store.get_fresh(key).await {
            Ok(bytes) => bytes,
            Err(rtdb_storage::Error::MissingObject(_)) => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        Ok(match crate::ColdRoot::decode(&bytes)? {
            crate::ColdRoot::Root(root) => family.roots.contains(&(db, root.announce.through.0, root.announce.root)),
            crate::ColdRoot::Fork(_) | crate::ColdRoot::Empty { .. } => true,
        })
    }

    /// The objects `db`'s log names beyond its newest root, settling the entries a root reaches.
    async fn unrooted(&self, db: Uuid) -> Result<BTreeSet<ObjectKey>> {
        let store = self.store.as_ref();
        let registered = read_registry(store, db).await?
            .and_then(|registry| registry.live.iter().map(|(through, _, _)| *through).max());
        let cut = crate::multi::roots::newest_root(store, db).await?.map(|root| root.announce.through.0);
        let newest = registered.max(cut);
        let entries = super::unrooted::entries(store, db).await?;
        if let Some(through) = newest && entries.iter().any(|entry| entry.at <= through) {
            super::unrooted::settle(store, db, through).await?;
        }
        let mut kept = BTreeSet::new();
        for entry in entries.iter().filter(|entry| newest.is_none_or(|through| entry.at > through)) {
            for object in &entry.objects {
                kept.insert(ObjectKey::new(object.clone())?);
            }
        }
        Ok(kept)
    }

    /// Collects the disposed `inc`, for the node its `dispose` item fires on: carries out its retirement records, the
    /// last of which retires everything its roots reached, deletes what it uploaded that nothing reaches, and once no
    /// fork child needs one of its pins sweeps its own prefixes, keeping what a member of its lineage still reaches.
    /// Its lineage manifest stays while it has fork children, which the last of them removes.
    pub async fn collect_disposed(&self, inc: Uuid) -> Result<DisposalProgress> {
        if !super::disposed(self.store.as_ref(), inc).await? {
            return Err(Anomaly::incorrect("rtdb/not-disposed", "The incarnation is not disposed"));
        }
        Ok(self.dispose_pass(inc).await?.1)
    }

    async fn dispose_pass(&self, inc: Uuid) -> Result<(Collected, DisposalProgress)> {
        let store = self.store.as_ref();
        self.seal_disposal(inc).await?;
        self.finish_disposal(inc).await?;
        let mut family = Family::of(self, inc).await?;
        let mut collected = self.settle_records(&mut family, inc).await?;
        collected.deleted += self.collect_orphans(&mut family, inc).await?;
        if collected.pending > 0 {
            return Ok((collected, DisposalProgress::Remaining { until: self.next_disposal_pass() }));
        }
        if let Some(until) = self.disposal_pending(inc).await? {
            return Ok((collected, DisposalProgress::Remaining { until }));
        }
        let (swept, gone) = self.sweep_disposed(&mut family, inc).await?;
        collected.deleted += swept;
        if !gone {
            return Ok((collected, DisposalProgress::Remaining { until: self.next_disposal_pass() }));
        }
        let parent = super::lineage::lineage(store, inc).await?.parent;
        self.forget_ended(inc).await?;
        let mut ancestor = parent;
        while let Some(live) = ancestor {
            if !super::disposed(store, live).await? {
                collected.deleted += Box::pin(self.collect_db(live)).await?.deleted;
            }
            ancestor = super::lineage::lineage(store, live).await?.parent;
        }
        Ok((collected, DisposalProgress::Gone))
    }

    /// Writes the disposed `inc`'s last retirement record, at [`retirements::DISPOSED_AT`]: everything its own current
    /// roots reach and every object its log names beyond them. Written once, while its root objects remain, before
    /// its registry is deregistered.
    pub(crate) async fn seal_disposal(&self, inc: Uuid) -> Result<()> {
        let store = self.store.as_ref();
        if retirements::pending(store, inc).await?.iter().any(|(_, record)| record.at == retirements::DISPOSED_AT) {
            return Ok(());
        }
        let mut roots: BTreeSet<(u64, [u8; 32])> = BTreeSet::new();
        if let Some(registry) = read_registry(store, inc).await? {
            roots.extend(registry.live.iter().map(|(through, digest, _)| (*through, *digest)));
        }
        if let Some(root) = crate::multi::roots::newest_root(store, inc).await? {
            roots.insert((root.announce.through.0, root.announce.root));
        }
        let mut retired = BTreeSet::new();
        let refs: Vec<DbRoot> = roots.iter().map(|(through, digest)| db_root(inc, *through, *digest)).collect();
        self.reach(&refs, &mut retired).await?;
        for entry in super::unrooted::entries(store, inc).await? {
            for object in entry.objects {
                retired.insert(ObjectKey::new(object)?);
            }
        }
        let record = Retirement::new(retirements::DISPOSED_AT, [0; 32], retired, BTreeSet::new());
        retirements::record(store, inc, &record).await
    }

    fn next_disposal_pass(&self) -> Timestamp {
        Timestamp((self.options.clock)().0.saturating_add(micros(self.options.disposal_pace)))
    }

    /// When to look at the disposed `inc`'s registry again, or `None` once it has gone: it stays while a disposal is
    /// still deregistering its live roots or a fork child still needs a pin.
    async fn disposal_pending(&self, inc: Uuid) -> Result<Option<Timestamp>> {
        let store = self.store.as_ref();
        let Some(current) = read_registry(store, inc).await? else { return Ok(None) };
        if current.live.is_empty() && current.pins.is_empty() {
            registry(inc).remove(store).await?;
            return Ok(None);
        }
        Ok(Some(self.next_disposal_pass()))
    }

    async fn disposed_incarnations(&self) -> Result<Vec<Uuid>> {
        Ok(self.store.list(Some(&ObjectKey::new(DISPOSED)?)).await?.into_iter()
            .filter_map(|object| object.key.as_str().rsplit('/').next().and_then(|inc| Uuid::try_parse(inc).ok()))
            .collect())
    }

    /// Deletes what lies under the disposed `inc`'s own prefixes and no current root of its lineage reaches,
    /// re-checking before each deletion that `inc` is still disposed. Returns how many it deleted and whether nothing
    /// is left.
    async fn sweep_disposed(&self, family: &mut Family<'_>, inc: Uuid) -> Result<(usize, bool)> {
        let store = self.store.as_ref();
        let incarnation: String = crate::head::incarnation(inc).0.iter().map(|byte| format!("{byte:02x}")).collect();
        let prefixes = [
            format!("{PAGES}/{incarnation}"), format!("~rtdb-v1/{}", inc.simple()), format!("db/{inc}"),
            format!("data/{}/ledger/{}", self.domain.as_str(), inc.simple()), super::unrooted::manifest_prefix(inc),
            super::tags::prefix(inc), retirements::records_prefix(inc),
        ];
        let (mut deleted, mut kept) = (0, false);
        for prefix in prefixes {
            for object in store.list(Some(&ObjectKey::new(prefix)?)).await? {
                family.refresh(inc).await?;
                if family.reaches(&object.key, None).await? {
                    kept = true;
                    continue;
                }
                if !super::disposed(store, inc).await? {
                    return Err(Anomaly::fault("rtdb/not-disposed", "A disposed incarnation is no longer marked disposed"));
                }
                delete_missing_ok(store, &object.key).await?;
                deleted += 1;
            }
        }
        Ok((deleted, !kept && registry(inc).read(store).await?.bytes.is_none()))
    }

    /// Removes the swept `inc` from its lineage: its manifest once it has no fork child, and its name from its
    /// parent's children, which in turn removes a disposed parent's manifest that this leaves childless.
    async fn forget_ended(&self, inc: Uuid) -> Result<()> {
        let store = self.store.as_ref();
        let mut ended = inc;
        loop {
            let lineage = super::lineage::lineage(store, ended).await?;
            if !lineage.children.is_empty() { return Ok(()); }
            super::lineage::remove(store, ended).await?;
            let Some(parent) = lineage.parent else { return Ok(()) };
            super::lineage::forget_child(store, parent, ended).await?;
            if !super::disposed(store, parent).await? || read_registry(store, parent).await?.is_some()
                || !store.list(Some(&ObjectKey::new(format!("db/{parent}"))?)).await?.is_empty()
            {
                return Ok(());
            }
            ended = parent;
        }
    }

    /// Deregisters the disposed `inc`'s roots, keeping only the pins a fork child still needs.
    pub(crate) async fn finish_disposal(&self, inc: Uuid) -> Result<()> {
        let store = self.store.as_ref();
        let Some(current) = read_registry(store, inc).await? else { return Ok(()) };
        let mut needed = Vec::new();
        for pin in &current.pins {
            if !super::disposed(store, pin.child).await? && !has_registered_root(store, pin.child).await? {
                needed.push(pin.clone());
            }
        }
        if !current.live.is_empty() || needed != current.pins {
            deregister_roots(store, inc, &needed).await?;
        }
        Ok(())
    }

    /// The incarnations with a lease register.
    async fn leased(&self) -> Result<BTreeSet<Uuid>> {
        let ledgers = format!("data/{}/ledger", self.domain.as_str());
        let mut leased = BTreeSet::new();
        for object in self.store.list(Some(&ObjectKey::new(ledgers.clone())?)).await? {
            let inc = object.key.as_str().strip_prefix(&ledgers).and_then(|rest| rest.split('/').nth(1));
            if let Some(inc) = inc.and_then(|inc| Uuid::try_parse(inc).ok()) {
                leased.insert(inc);
            }
        }
        Ok(leased)
    }

    /// Leases that expired at or before this time have lapsed on every node, whatever its clock.
    fn lease_expiry(&self) -> Timestamp {
        Timestamp((self.options.clock)().0.saturating_sub(self.options.drift_micros))
    }

    // part 4: key-ledger sessions go with keyring puncture; until then lapsed ones are pruned.
    /// Removes the sessions whose leases have lapsed from `db`'s lease register, if it has one.
    async fn prune_sessions(&self, db: Uuid) -> Result<()> {
        let register = format!("data/{}/ledger/{}", self.domain.as_str(), db.simple());
        if self.store.list(Some(&ObjectKey::new(register)?)).await?.is_empty() {
            return Ok(());
        }
        self.ledger(db).await?.prune_expired(self.lease_expiry()).await?;
        Ok(())
    }

    /// The pages and published files each root reaches.
    async fn reach(&self, roots: &[DbRoot], reachable: &mut BTreeSet<ObjectKey>) -> Result<()> {
        let cache = crate::multi::page_cache(self.options.cache_bytes, &self.options.memory);
        for DbRoot { db, root } in roots {
            let names = self.object_names(*db).await?;
            let pages = BoundedCatalog::reachable_pages(*root, &self.store, names.clone(), Arc::clone(&cache));
            futures::pin_mut!(pages);
            while let Some(key) = pages.next().await {
                reachable.insert(key?);
            }
            let catalog = BoundedCatalog::install(*root, &self.store, names, Arc::clone(&cache)).await?;
            // The summary counts each file and page by the incarnation that sealed it, inherited ones included.
            for key in catalog.fold().sealed_keys().chain(catalog.fold().page_keys()) {
                reachable.insert(unit_key_object(key)?);
            }
            let tables: Vec<_> = catalog.tables().cloned().collect();
            for table in tables {
                for descriptor in catalog.tries(&table).await?.descriptors() {
                    for name in descriptor.object_names() {
                        reachable.insert(ObjectKey::new(rtdb_format::keys::published_object_key(name)?)?);
                    }
                }
            }
        }
        Ok(())
    }

    /// The domain-wide audit: counts each database's pending retirement records and tenure tags and the disposed
    /// databases, and names the strays. It deletes nothing and starts no pass; a count that keeps growing names a
    /// database whose collection events are not firing.
    pub async fn audit(&self) -> Result<Audit> {
        let store = self.store.as_ref();
        let mut tagged = BTreeMap::new();
        for object in store.list(Some(&ObjectKey::new(super::tags::TAGS)?)).await? {
            if let Some(db) = object.key.as_str().split('/').nth(1).and_then(|db| Uuid::try_parse(db).ok()) {
                *tagged.entry(db).or_insert(0) += 1;
            }
        }
        let (strays, unreadable) = self.strays().await?;
        Ok(Audit {
            retirements: retirements::databases(store).await?,
            tagged,
            disposed: self.disposed_incarnations().await?.len(),
            strays,
            unreadable,
        })
    }

    /// The stored pages and published objects nothing accounts for. The objects are listed first and each candidate is
    /// read again last, so an upload that lands, or a deletion that settles, while the audit reads is never named.
    /// This is the one walk of every database's current roots that remains, and it runs only in the audit.
    async fn strays(&self) -> Result<(Vec<ObjectKey>, BTreeSet<Uuid>)> {
        let store = self.store.as_ref();
        let mut candidates = BTreeSet::new();
        for prefix in [OBJECTS, PAGES] {
            candidates.extend(store.list(Some(&ObjectKey::new(prefix)?)).await?.into_iter().map(|object| object.key));
        }
        if candidates.is_empty() {
            return Ok((Vec::new(), BTreeSet::new()));
        }
        let mut databases = BTreeSet::new();
        for prefix in [ROOTS, super::tags::TAGS, "lineage", "unrooted"] {
            for object in store.list(Some(&ObjectKey::new(prefix)?)).await? {
                databases.extend(object.key.as_str().split('/').nth(1).and_then(|db| Uuid::try_parse(db).ok()));
            }
        }
        databases.extend(retirements::databases(store).await?.into_keys());
        let (mut roots, mut births, mut unreadable) = (BTreeSet::new(), BTreeMap::new(), BTreeSet::new());
        for db in databases {
            let accounted: Result<BTreeSet<ObjectKey>> = async {
                let mut accounted: BTreeSet<ObjectKey> = super::tags::of(store, db).await?.into_keys().collect();
                for (_, record) in retirements::pending(store, db).await? {
                    accounted.extend(record.retired()?.into_iter().chain(record.added()?));
                }
                for entry in super::unrooted::entries(store, db).await? {
                    for object in entry.objects { accounted.insert(ObjectKey::new(object)?); }
                }
                let lineage = super::lineage::lineage(store, db).await?;
                current_roots(store, db, &lineage, &mut births, &mut roots).await?;
                Ok::<_, Anomaly>(accounted)
            }.await;
            match accounted {
                Ok(accounted) => candidates.retain(|key| !accounted.contains(key)),
                Err(_) => { unreadable.insert(db); }
            }
        }
        if !unreadable.is_empty() {
            return Ok((Vec::new(), unreadable));
        }
        let mut reach = BTreeSet::new();
        for (db, through, digest) in roots {
            if candidates.is_empty() { break; }
            if self.reach(&[db_root(db, through, digest)], &mut reach).await.is_err() {
                unreadable.insert(db);
                continue;
            }
            candidates.retain(|key| !reach.contains(key));
        }
        if !unreadable.is_empty() {
            return Ok((Vec::new(), unreadable));
        }
        let mut strays = Vec::new();
        for key in candidates {
            match store.head_fresh(&key).await {
                Ok(_) => strays.push(key),
                Err(rtdb_storage::Error::MissingObject(_)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok((strays, unreadable))
    }
}

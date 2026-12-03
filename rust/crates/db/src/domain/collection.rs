//! Collection: one reachability walk from every retained root in the domain, then deletion of what stayed
//! unreachable for the grace period. Several collectors may run at once.
//!
//! - Each holder registers its retained roots under `roots/<inc>`, before it announces a new one.
//! - A root that leaves the registry stays in it as a tombstone, which collection walks for the grace.
//! - The candidate ledger records when each unreachable object was first seen. Collectors merge into it by
//!   compare-and-swap, and a first-seen time only ever moves earlier.
//! - Just before each deletion the collector re-reads the registry and the session leases, and walks any root
//!   registered or leased since its walk.
//! - Both the grace and lease expiry are widened by the domain's clock drift, since another node's clock wrote them.
//! - Each pass prunes the sessions whose leases expired, so the lease registers stay bounded.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use futures::StreamExt;
use rtdb_index::catalog::{BoundedCatalog, root_name};
use rtdb_storage::sealing::unit_keys::{unit_key_generation, unit_key_object};
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_stream_journal::Epoch;
use rtdb_types::{Anomaly, Result, Timestamp, kernel::{Incarnation, KeyName, ObjectRef, Pos}};
use uuid::Uuid;

use super::{
    DomainStorage,
    versioned::{Versioned, delete_missing_ok},
};

mod condemned;

pub(crate) use condemned::{condemn_copies, copies_owed};

const ROOTS: &str = "roots";
const OBJECTS: &str = "~objects";
const PAGES: &str = "catalog";
const DISPOSED: &str = "disposed";

/// What one collection pass did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Collected {
    pub reachable: usize,
    pub deleted: usize,
    pub pending: usize,
    /// The key generations some registered root names; a generation absent here is needed by no registered root.
    pub named_generations: BTreeSet<KeyName>,
}

/// How far collecting a disposed incarnation has got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DisposalProgress {
    /// Something is left; `until` is the earliest instant more of it can go.
    Remaining { until: Timestamp },
    /// Its registry, its prefixes, its ledgers and its unit keys are all gone.
    Gone,
}

/// A registered root: the position it covers, its top digest and the key generations its announcement names.
pub(crate) type RegisteredRoot = (u64, [u8; 32], Vec<KeyName>);

/// How long the registry keeps a root collection walks from once its holder deregisters it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Retention {
    pub(crate) grace_micros: i64,
    pub(crate) drift_micros: i64,
}

impl Retention {
    pub(crate) fn new(grace: Duration, drift_micros: i64) -> Self {
        Self { grace_micros: micros(grace), drift_micros }
    }

    /// Whether a collector reading `now` still walks `tombstone`: `grace` past its deregistration, widened by the drift
    /// bound once, since another node's clock wrote it.
    fn walks(&self, tombstone: &Tombstone, now: i64) -> bool {
        now < tombstone.deregistered.saturating_add(self.grace_micros).saturating_add(self.drift_micros)
    }

    /// Whether a holder reading `now` may drop `tombstone`: only once every collector, whatever its clock, has stopped
    /// walking it.
    fn lapsed(&self, tombstone: &Tombstone, now: i64) -> bool {
        now >= self.lapse(tombstone)
    }

    fn lapse(&self, tombstone: &Tombstone) -> i64 {
        tombstone.deregistered.saturating_add(self.grace_micros).saturating_add(self.drift_micros.saturating_mul(2))
    }
}

pub(crate) fn micros(duration: Duration) -> i64 { i64::try_from(duration.as_micros()).unwrap_or(i64::MAX) }

/// A root its holder deregistered at `deregistered`, which collection still walks from for the grace.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Tombstone {
    root: RegisteredRoot,
    deregistered: i64,
}

/// A root of this incarnation that the fork child `child` starts from, registered by the parent's holder while its fold
/// pins it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegisteredPin {
    pub(crate) child: Uuid,
    pub(crate) root: RegisteredRoot,
}

/// One incarnation's registry: the tenure that wrote it, its registered roots, the roots its fork children pin, and the
/// tombstones of those it deregistered.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Registry {
    epoch: u64,
    live: Vec<RegisteredRoot>,
    pins: Vec<RegisteredPin>,
    tombstones: Vec<Tombstone>,
}

fn registry(inc: Uuid) -> Versioned {
    Versioned::new(format!("{ROOTS}/{}", inc.simple()))
}

/// Replaces `inc`'s registered roots, unless a holder under a later tenure registered first.
/// A root that leaves the registry becomes a tombstone in the same write, so no reader of the registry ever sees it
/// neither registered nor tombstoned while it still protects its files.
pub(crate) async fn register_roots(
    store: &dyn ObjectStore, inc: Uuid, epoch: Epoch, retention: Retention, now: i64,
    roots: impl IntoIterator<Item = RegisteredRoot>, pins: Vec<RegisteredPin>,
) -> Result<()> {
    let roots: Vec<RegisteredRoot> = roots.into_iter().collect();
    let registry = registry(inc);
    loop {
        let observed = registry.read(store).await?;
        let current = observed.bytes.as_ref().map(|bytes| decode_registry(bytes)).transpose()?.unwrap_or_default();
        if observed.bytes.is_some() && current.epoch > epoch.0 {
            return Ok(());
        }
        let next = current.replaced(epoch.0, &roots, &pins, retention, now);
        if registry.swap(store, &observed, encode_registry(&next)?).await? {
            return Ok(());
        }
    }
}

impl Registry {
    fn replaced(&self, epoch: u64, roots: &[RegisteredRoot], pins: &[RegisteredPin], retention: Retention, now: i64) -> Self {
        let kept = |root: &RegisteredRoot| roots.iter().chain(pins.iter().map(|pin| &pin.root)).any(|kept| same(kept, root));
        let deregistered = self.live.iter().chain(self.pins.iter().map(|pin| &pin.root)).filter(|root| !kept(root))
            .map(|root| Tombstone { root: root.clone(), deregistered: now });
        let tombstones = self.tombstones.iter().cloned()
            .filter(|tombstone| !kept(&tombstone.root))
            .chain(deregistered)
            .filter(|tombstone| !retention.lapsed(tombstone, now))
            .collect();
        Self { epoch, live: roots.to_vec(), pins: pins.to_vec(), tombstones }
    }

    /// The roots a collector reading `now` walks: every registered and pinned one and every tombstone not yet lapsed.
    fn walked(&self, retention: Retention, now: i64) -> impl Iterator<Item = &RegisteredRoot> {
        self.live.iter().chain(self.pins.iter().map(|pin| &pin.root)).chain(self.tombstones.iter()
            .filter(move |tombstone| retention.walks(tombstone, now))
            .map(|tombstone| &tombstone.root))
    }
}

fn same(a: &RegisteredRoot, b: &RegisteredRoot) -> bool { (a.0, a.1) == (b.0, b.1) }

/// The key generations every incarnation's walked roots name: registered roots and tombstones a collector reading `now`
/// still walks. A fork child's root names the parent's generations its inherited files and pages are sealed under.
pub(crate) async fn named_generations(store: &dyn ObjectStore, retention: Retention, now: i64) -> Result<BTreeSet<KeyName>> {
    let mut named = BTreeSet::new();
    for (_, registry) in registries(store).await? {
        named.extend(registry.walked(retention, now).flat_map(|(_, _, keys)| keys.iter().copied()));
    }
    Ok(named)
}

/// For each generation a registered or pinned root names, the incarnations whose registries hold such a root.
/// Tombstones are left out: they keep only reads already begun, for at most the grace.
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
    store: &Arc<dyn ObjectStore>, cache: Arc<rtdb_index::catalog::PageCache>, ancestor: Uuid, through: u64,
) -> Result<BTreeSet<Uuid>> {
    let mut laggards = BTreeSet::new();
    let links = crate::domain::lost_successors(store.as_ref()).await?;
    for (inc, registry) in registries(store.as_ref()).await? {
        if inc == ancestor { continue; }
        let Some((at, digest, _)) = registry.live.iter().max_by_key(|(at, _, _)| *at) else { continue };
        let catalog = BoundedCatalog::install(root_ref(inc, *at, *digest), store, Arc::clone(&cache)).await?;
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
    store: &Arc<dyn ObjectStore>, cache: Arc<rtdb_index::catalog::PageCache>, ancestor: Uuid, group: [u8; 16],
) -> Result<BTreeSet<Uuid>> {
    let mut readers = BTreeSet::new();
    for (inc, registry) in registries(store.as_ref()).await? {
        if inc == ancestor { continue; }
        let Some((at, digest, _)) = registry.live.iter().max_by_key(|(at, _, _)| *at) else { continue };
        let catalog = BoundedCatalog::install(root_ref(inc, *at, *digest), store, Arc::clone(&cache)).await?;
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
    store: &Arc<dyn ObjectStore>, cache: Arc<rtdb_index::catalog::PageCache>, domain: &str, inc: Uuid,
) -> Result<bool> {
    let Some(bytes) = registry(inc).read(store.as_ref()).await?.bytes else { return Ok(false) };
    let Some((at, digest, _)) = decode_registry(&bytes)?.live.into_iter().max_by_key(|(at, _, _)| *at) else { return Ok(false) };
    let catalog = BoundedCatalog::install(root_ref(inc, at, digest), store, cache).await?;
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

/// Deregisters every root of the disposed `inc` as a tombstone stamped `now`, so that a read begun before the
/// disposal keeps its files for the grace like any other deregistration.
pub(crate) async fn unregister_roots(store: &dyn ObjectStore, inc: Uuid, retention: Retention, now: i64) -> Result<()> {
    deregister_roots(store, inc, &[], retention, now).await
}

/// Deregisters every root of the disposed `inc` but the pins in `kept`, each leaving as a tombstone stamped `now`.
async fn deregister_roots(store: &dyn ObjectStore, inc: Uuid, kept: &[RegisteredPin], retention: Retention, now: i64) -> Result<()> {
    let registry = registry(inc);
    loop {
        let observed = registry.read(store).await?;
        let Some(bytes) = observed.bytes.as_ref() else { return Ok(()) };
        let current = decode_registry(bytes)?;
        let next = current.replaced(current.epoch, &[], kept, retention, now);
        if next.tombstones.is_empty() && next.pins.is_empty() {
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
    for tombstone in &registry.tombstones {
        bytes.extend_from_slice(&tombstone.deregistered.to_be_bytes());
        encode_root(&mut bytes, &tombstone.root)?;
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
    while !rest.is_empty() {
        let (deregistered, tail) = rest.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (root, tail) = decode_root(tail)?;
        registry.tombstones.push(Tombstone { root, deregistered: i64::from_be_bytes(*deregistered) });
        rest = tail;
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

/// A root, identified for the walked set; `ObjectRef` has no order.
fn identity(root: &ObjectRef) -> (Vec<u8>, u64, [u8; 32]) {
    (root.name.incarnation.0.to_vec(), root.name.seq, root.digest)
}

/// One pass, between its walk and its deletions.
pub(crate) struct Collection<'a> {
    storage: &'a DomainStorage,
    walked: BTreeSet<(Vec<u8>, u64, [u8; 32])>,
    reachable: BTreeSet<ObjectKey>,
    listed: BTreeSet<ObjectKey>,
}

impl DomainStorage {
    /// Whether `inc`'s root through `through` with top digest `digest` is still registered, so that collection walks from it.
    /// A reader leases a root first and checks this second: once both hold, collection can no longer take the root's files.
    pub async fn root_registered(&self, inc: Uuid, through: u64, digest: [u8; 32]) -> Result<bool> {
        Ok(registered_root(self.store.as_ref(), inc, through, digest).await?.is_some())
    }

    /// One collection pass.
    ///
    /// A file is deleted only after it has been continuously unreachable for `grace`.
    /// Unreachable means from every registered root and from every root tombstoned within the last `grace`.
    /// Reader leases count as roots too, a parent registers the roots its fork children pin with its own, and any pass
    /// that sees a file reachable clears its mark.
    /// A disposed incarnation's prefixes go in the pass that finds its last tombstone lapsed.
    /// An ancestor's copy an erase condemned goes from that erase's destroy time unless a live database outside the
    /// eraser's family reaches it.
    pub async fn collect(&self) -> Result<Collected> {
        self.prune_sessions().await?;
        self.finish_disposals().await?;
        let mut swept = self.erase_condemned(None).await?;
        let walk = self.walk().await?;
        for inc in self.disposed_incarnations().await? {
            if self.disposal_pending(inc).await?.is_none() {
                swept += self.sweep_disposed(inc, &walk).await?.0;
            }
        }
        let mut collected = walk.finish().await?;
        collected.deleted += swept;
        collected.named_generations = named_generations(self.store.as_ref(), self.retention(), (self.options.clock)().0).await?;
        Ok(collected)
    }

    /// Collects the disposed `inc` alone, for a control plane that finds no node holding it: once its tombstones have
    /// lapsed, deletes its registry, its catalog pages, its journal and database objects, its ledgers and its unit
    /// keys, keeping only what a live fork child still reaches. Its unreachable published files leave through `collect`.
    pub async fn collect_disposed(&self, inc: Uuid) -> Result<DisposalProgress> {
        if !super::disposed(self.store.as_ref(), inc).await? {
            return Err(Anomaly::incorrect("rtdb/not-disposed", "The incarnation is not disposed"));
        }
        self.finish_disposal(inc).await?;
        let walk = self.walk().await?;
        if let Some(until) = self.disposal_pending(inc).await? {
            return Ok(DisposalProgress::Remaining { until });
        }
        let (_, gone) = self.sweep_disposed(inc, &walk).await?;
        let now = (self.options.clock)().0;
        Ok(if gone { DisposalProgress::Gone } else {
            DisposalProgress::Remaining { until: Timestamp(now.saturating_add(micros(self.options.collection_grace))) }
        })
    }

    /// When the disposed `inc`'s registry can go, or `None` once it has: its last tombstone's lapse, or a grace from
    /// now while a disposal is still tombstoning its live roots or a fork child still needs a pin.
    async fn disposal_pending(&self, inc: Uuid) -> Result<Option<Timestamp>> {
        let Some(bytes) = registry(inc).read(self.store.as_ref()).await?.bytes else { return Ok(None) };
        let current = decode_registry(&bytes)?;
        let retention = self.retention();
        let now = (self.options.clock)().0;
        let until = if current.live.is_empty() && current.pins.is_empty() {
            current.tombstones.iter().map(|tombstone| retention.lapse(tombstone)).max().unwrap_or(now)
        } else {
            now.saturating_add(retention.grace_micros)
        };
        Ok(Some(Timestamp(until.max(now))))
    }

    async fn disposed_incarnations(&self) -> Result<Vec<Uuid>> {
        Ok(self.store.list(Some(&ObjectKey::new(DISPOSED)?)).await?.into_iter()
            .filter_map(|object| object.key.as_str().rsplit('/').next().and_then(|inc| Uuid::try_parse(inc).ok()))
            .collect())
    }

    /// Deletes what lies under the disposed `inc`'s own prefixes and no root of `walk` reaches, re-checking before each
    /// deletion that `inc` is still disposed. Returns how many it deleted and whether nothing is left.
    async fn sweep_disposed(&self, inc: Uuid, walk: &Collection<'_>) -> Result<(usize, bool)> {
        let store = self.store.as_ref();
        let incarnation: String = crate::head::incarnation(inc).0.iter().map(|byte| format!("{byte:02x}")).collect();
        let prefixes = [
            format!("{PAGES}/{incarnation}"), format!("~rtdb-v1/{}", inc.simple()), format!("db/{inc}"),
            format!("data/{}/ledger/{}", self.domain.as_str(), inc.simple()), super::lineage::manifest_prefix(inc),
            super::unrooted::manifest_prefix(inc), super::tags::prefix(inc),
        ];
        // Unit keys leave through `collect`'s marks, as unreachable published files do.
        let (mut deleted, mut kept) = (0, false);
        for prefix in prefixes {
            for object in store.list(Some(&ObjectKey::new(prefix)?)).await? {
                if walk.reaches(&object.key) {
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

    /// The drift bound collection widens every time bound by once, since another node's clock wrote it.
    /// A reader's monotonic deadline subtracts it from half the grace, so that the margin is not counted twice.
    pub fn drift(&self) -> Duration {
        Duration::from_micros(self.options.drift_micros.unsigned_abs())
    }

    pub(crate) fn retention(&self) -> Retention {
        Retention::new(self.options.collection_grace, self.options.drift_micros)
    }

    /// Deregisters each disposed incarnation's pins once the fork child each serves has a registered root of its own or
    /// has been disposed.
    async fn finish_disposals(&self) -> Result<()> {
        for inc in self.disposed_incarnations().await? {
            self.finish_disposal(inc).await?;
        }
        Ok(())
    }

    /// Deregisters the disposed `inc`'s roots, keeping only the pins a fork child still needs.
    pub(crate) async fn finish_disposal(&self, inc: Uuid) -> Result<()> {
        let store = self.store.as_ref();
        let Some(bytes) = registry(inc).read(store).await?.bytes else { return Ok(()) };
        let current = decode_registry(&bytes)?;
        let mut needed = Vec::new();
        for pin in &current.pins {
            if !super::disposed(store, pin.child).await? && !has_registered_root(store, pin.child).await? {
                needed.push(pin.clone());
            }
        }
        if !current.live.is_empty() || needed != current.pins {
            deregister_roots(store, inc, &needed, self.retention(), (self.options.clock)().0).await?;
        }
        Ok(())
    }

    /// Every incarnation's roots this pass walks: its registered roots and its tombstones not yet lapsed.
    async fn walked_roots(&self) -> Result<Vec<(Uuid, Vec<RegisteredRoot>)>> {
        let store = self.store.as_ref();
        let mut incs = BTreeSet::new();
        for object in store.list(Some(&ObjectKey::new(ROOTS)?)).await? {
            let mut parts = object.key.as_str().split('/');
            if let (Some(ROOTS), Some(inc)) = (parts.next(), parts.next())
                && let Ok(inc) = Uuid::try_parse(inc)
            {
                incs.insert(inc);
            }
        }
        let (retention, now) = (self.retention(), (self.options.clock)().0);
        let mut walked = Vec::new();
        for inc in incs {
            let Some(bytes) = registry(inc).read(store).await?.bytes else { continue };
            let current = decode_registry(&bytes)?;
            // Only a disposed incarnation's registry empties for good: no holder can register into it meanwhile.
            if current.live.is_empty() && current.pins.is_empty() && current.tombstones.iter().all(|tombstone| retention.lapsed(tombstone, now))
                && super::disposed(store, inc).await?
            {
                registry(inc).remove(store).await?;
                continue;
            }
            walked.push((inc, current.walked(retention, now).cloned().collect()));
        }
        Ok(walked)
    }

    async fn roots(&self) -> Result<Vec<ObjectRef>> {
        let mut roots = Vec::new();
        for (inc, registered) in self.walked_roots().await? {
            roots.extend(registered.into_iter().map(|(through, digest, _)| root_ref(inc, through, digest)));
        }
        let expired = self.lease_expiry();
        for inc in self.leased().await? {
            for root in self.ledger(inc).await?.leased_roots(expired).await? {
                roots.push(root_ref(root.inc, root.through, root.digest));
            }
        }
        for (parent, edges) in super::lineage::all_edges(self.store.as_ref()).await? {
            for edge in edges.values() {
                roots.extend(edge.pinned().map(|(at, digest)| root_ref(parent, *at, *digest)));
            }
        }
        for (db, root) in crate::multi::roots::current_roots(self.store.as_ref()).await? {
            roots.push(root_ref(db, root.announce.through.0, root.announce.root));
        }
        Ok(roots)
    }

    /// Whether every tenure `tags` name has ended: its database is disposed, or a later tenure has registered roots,
    /// which it can only do once it has fenced the earlier one. `ended` caches each database's answer for the pass.
    async fn tenures_ended(&self, tags: &[super::tags::Tag], ended: &mut BTreeMap<Uuid, u64>) -> Result<bool> {
        let store = self.store.as_ref();
        for tag in tags {
            let epoch = match ended.get(&tag.database) {
                Some(epoch) => *epoch,
                None => {
                    let epoch = if super::disposed(store, tag.database).await? {
                        u64::MAX
                    } else {
                        registry(tag.database).read(store).await?.bytes.as_ref()
                            .map(|bytes| decode_registry(bytes)).transpose()?.map_or(0, |registry| registry.epoch)
                    };
                    ended.insert(tag.database, epoch);
                    epoch
                }
            };
            if epoch <= tag.epoch {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The objects a database's log names beyond every root of it the pass walks, settling the entries one reaches.
    async fn unrooted(&self) -> Result<BTreeSet<ObjectKey>> {
        let store = self.store.as_ref();
        let mut newest: BTreeMap<Uuid, u64> = self.walked_roots().await?.into_iter()
            .filter_map(|(inc, roots)| roots.iter().map(|(through, _, _)| *through).max().map(|through| (inc, through)))
            .collect();
        for (db, root) in crate::multi::roots::current_roots(store).await? {
            let through = newest.entry(db).or_insert(root.announce.through.0);
            *through = (*through).max(root.announce.through.0);
        }
        let mut kept = BTreeSet::new();
        for (database, entries) in super::unrooted::all(store).await? {
            let through = newest.get(&database).copied();
            if let Some(through) = through && entries.iter().any(|entry| entry.at <= through) {
                super::unrooted::settle(store, database, through).await?;
            }
            for entry in entries.iter().filter(|entry| through.is_none_or(|through| entry.at > through)) {
                for object in &entry.objects {
                    kept.insert(ObjectKey::new(object.clone())?);
                }
            }
        }
        Ok(kept)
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

    /// Removes the sessions whose leases have lapsed from every lease register.
    async fn prune_sessions(&self) -> Result<()> {
        let expired = self.lease_expiry();
        for inc in self.leased().await? {
            self.ledger(inc).await?.prune_expired(expired).await?;
        }
        Ok(())
    }

    /// The pages and published files each root reaches.
    async fn reach(&self, roots: &[ObjectRef], reachable: &mut BTreeSet<ObjectKey>) -> Result<()> {
        let cache = crate::multi::page_cache(self.options.cache_bytes, &self.options.memory);
        for root in roots {
            let pages = BoundedCatalog::reachable_pages(*root, &self.store, Arc::clone(&cache));
            futures::pin_mut!(pages);
            while let Some(key) = pages.next().await {
                reachable.insert(key?);
            }
            let catalog = BoundedCatalog::install(*root, &self.store, Arc::clone(&cache)).await?;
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

    pub(crate) async fn walk(&self) -> Result<Collection<'_>> {
        let mut listed = BTreeSet::new();
        for prefix in [OBJECTS, PAGES] {
            listed.extend(self.store.list(Some(&ObjectKey::new(prefix)?)).await?.into_iter().map(|object| object.key));
        }
        // A unit key is a candidate once its incarnation is disposed or its generation destroyed, when it wraps nothing
        // readable; a live holder creates a generation's key before any root names it.
        let disposed: BTreeSet<Incarnation> = self.disposed_incarnations().await?.into_iter().map(crate::head::incarnation).collect();
        for object in self.store.list(Some(&ObjectKey::new("unit-keys")?)).await? {
            let Some(generation) = unit_key_generation(&object.key) else { continue };
            if disposed.contains(&generation.domain) || self.keys.destroyed(generation).await? {
                listed.insert(object.key);
            }
        }
        let roots = self.roots().await?;
        let mut reachable = BTreeSet::new();
        self.reach(&roots, &mut reachable).await?;
        reachable.extend(self.unrooted().await?);
        Ok(Collection { storage: self, walked: roots.iter().map(identity).collect(), reachable, listed })
    }
}

impl Collection<'_> {
    pub(crate) fn reaches(&self, key: &ObjectKey) -> bool {
        self.reachable.contains(key)
    }

    /// Deletes every listed object no root reaches, unless its tenure tag still protects it (SPEC r4 §6.3): a tag
    /// whose tenure may still be its database's writer keeps the object, and an object a `Publish` names keeps it
    /// through `unrooted` until a root reaches that record. A tag whose object a root reaches goes.
    pub(crate) async fn finish(mut self) -> Result<Collected> {
        let store = self.storage.store.as_ref();
        let tagged = super::tags::all(store).await?;
        for (key, tags) in &tagged {
            if self.reachable.contains(key) {
                super::tags::untag(store, tags).await?;
            }
        }
        let unreachable: Vec<ObjectKey> = self.listed.difference(&self.reachable).cloned().collect();
        let mut ended = BTreeMap::new();
        let (mut deleted, mut pending) = (0, 0);
        for key in unreachable {
            let tags = tagged.get(&key).map_or(&[][..], Vec::as_slice);
            // The fence is read before the catch-up reads `unrooted`: a `Publish` the fenced tenure appended recorded
            // its entry before the fence, so the catch-up sees it.
            if !self.storage.tenures_ended(tags, &mut ended).await? {
                pending += 1;
                continue;
            }
            self.catch_up().await?;
            if self.reachable.contains(&key) {
                continue;
            }
            delete_missing_ok(store, &key).await?;
            super::tags::untag(store, tags).await?;
            deleted += 1;
        }
        Ok(Collected { reachable: self.reachable.len(), deleted, pending, named_generations: BTreeSet::new() })
    }

    /// Walks every root registered since this pass last looked.
    async fn catch_up(&mut self) -> Result<()> {
        let fresh: Vec<ObjectRef> = self.storage.roots().await?.into_iter()
            .filter(|root| !self.walked.contains(&identity(root))).collect();
        self.storage.reach(&fresh, &mut self.reachable).await?;
        self.walked.extend(fresh.iter().map(identity));
        self.reachable.extend(self.storage.unrooted().await?);
        Ok(())
    }
}

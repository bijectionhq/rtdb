//! Collection (IDEAL §5): one database at a time, driven by the events that retire its files, never by a pass over
//! the domain. Several collectors may run for one database at once; no clock and no grace decide a deletion, and a
//! history pin stops protecting root objects once a keeper witness the collector fetched passes its expiry.
//!
//! - Each writer registers its retained roots under `roots/<db_id>`, before it publishes a new one, and records what
//!   each root retires under `collection/retired/<db_id>` ([`retirements`]) before its `RootPublish`.
//! - A pass over database `D` reads `D`'s retirement records and upload tags, and deletes a retired or orphaned
//!   object only once no current root of `D`'s lineage reaches it: `D`'s ancestors and every descendant, ended ones
//!   included, found through the lineage manifests and bounded by fork depth and fan-out.
//! - A root of `D` at or past the position a record names reaches nothing the record retires, since a retired file
//!   never reappears; a record waits while `D` still has a current root before that position.
//! - Just before each deletion the collector re-reads the lineage's registries and manifests, and walks any root that
//!   appeared since.
//! - A root that leaves the registry is no longer walked; a read still on it restarts on its database's newest root
//!   once a file it needs has gone.
//! - Each object a pass deletes has every page punctured in its publication keyring, so no copy of it opens once the
//!   keyring's leases end, and a keyring goes once nothing it covers is left (IDEAL §5, GC step 5).

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use futures::StreamExt;
use rtdb_index::catalog::{BoundedCatalog, root_name};
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_log::db_log::Epoch;
use rtdb_storage::Error as StorageError;
use rtdb_types::{Anomaly, LineageKeys, LineageSecrets, ObjectNameKey, Result, Timestamp, kernel::{KeyringId, ObjectRef, Pos, UnitSeal}};
use uuid::Uuid;

use super::{
    Collector,
    versioned::{Versioned, delete_missing_ok, framed, unframed},
};

mod retirements;
mod root_objects;

pub(crate) use retirements::{Retirement, record as record_retirement};


const ROOTS: &str = "roots";
/// The root registry's format; a node refuses a registry of another (L8).
const REGISTRY_FORMAT: u8 = 1;
const PAGES: &str = "catalog";
const OBJECTS: &str = "~objects";

/// The most fork children one database may have: a fork past it is refused, so with
/// [`MAX_FORK_DEPTH`](rtdb_index::fold_meta::MAX_FORK_DEPTH) it bounds the
/// lineage a collection pass reads. A pass that finds more refuses, and deletes nothing.
pub const MAX_FORK_FANOUT: usize = 256;

/// What one collection pass of a database did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Collected {
    pub deleted: usize,
    /// Retirement records and orphaned uploads a later event has to come back for.
    pub pending: usize,
}

/// What the audit of one lineage tree found. It reads only the members' own records and prefixes, and never deletes,
/// nor starts a pass.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Audit {
    /// Every database of the tree, ended ones included: a driver auditing several databases skips the rest of these.
    pub members: BTreeSet<Uuid>,
    /// Each member's pending retirement records.
    pub retirements: BTreeMap<Uuid, usize>,
    /// Each member's upload tags: uploads no root has yet been seen to reach.
    pub tagged: BTreeMap<Uuid, usize>,
    /// Disposed members whose tombstone remains.
    pub disposed: usize,
    /// Stored pages and published objects under the members' prefixes that nothing accounts for: no upload tag, no
    /// retirement record and no `unrooted` entry names them, and no current root reaches them. Every upload is tagged
    /// before it is written, so each one is an incident to investigate; the audit deletes none.
    pub strays: Vec<ObjectKey>,
    /// Members whose records, tags, manifests or roots the audit could not read. While any is listed the audit names
    /// no stray, since what it could not read may account for one.
    pub unreadable: BTreeSet<Uuid>,
}

/// How far collecting a disposed database id has got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DisposalProgress {
    /// Something is left; `until` is the earliest instant more of it can go.
    Remaining { until: Timestamp },
    /// Its registry, its prefixes, its erase ledger and its erasure patches are all gone.
    Gone,
}

/// What one sweep of a disposed database's prefixes did.
struct Swept {
    deleted: usize,
    /// Whether nothing is left.
    gone: bool,
    /// The earliest `erase_by` of an erase that condemned a file the sweep kept.
    condemned: Option<Timestamp>,
    /// The condemned files a live database still reaches past that deadline.
    incidents: Vec<super::ErasureIncident>,
}

/// A registered root: the position it covers and its top digest.
pub(crate) type RegisteredRoot = (u64, [u8; 32]);

pub(crate) fn micros(duration: Duration) -> i64 { i64::try_from(duration.as_micros()).unwrap_or(i64::MAX) }

/// A root of this database id that the fork child `child` starts from, registered by the parent's writer while its fold
/// pins it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegisteredPin {
    pub(crate) child: Uuid,
    pub(crate) root: RegisteredRoot,
}

/// One database id's registry: the writer epoch that wrote it, its registered roots and the roots its fork children pin.
/// `pending` names the registered root, if any, whose `RootPublish` was not yet appended when it was registered; every
/// other root in `live` is published.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Registry {
    epoch: u64,
    live: Vec<RegisteredRoot>,
    pins: Vec<RegisteredPin>,
    pending: Vec<(u64, [u8; 32])>,
}

fn disposal_sealed(db_id: Uuid) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("collection/disposal-sealed/{}", db_id.simple()))?)
}

fn registry(db_id: Uuid) -> Versioned {
    Versioned::new(format!("{ROOTS}/{}", db_id.simple()))
}

/// Replaces `db_id`'s registered roots, unless a writer under a later writer epoch registered first: `roots` are published, and
/// `pending` is about to be.
pub(crate) async fn register_roots(
    store: &dyn ObjectStore, db_id: Uuid, epoch: Epoch, roots: impl IntoIterator<Item = RegisteredRoot>,
    pending: Option<RegisteredRoot>, pins: Vec<RegisteredPin>,
) -> Result<()> {
    let mut roots: Vec<RegisteredRoot> = roots.into_iter().collect();
    let mut unpublished = Vec::new();
    if let Some(pending) = pending
        && !roots.contains(&pending)
    {
        unpublished.push((pending.0, pending.1));
        roots.push(pending);
    }
    let registry = registry(db_id);
    loop {
        let observed = registry.read(store).await?;
        let current = observed.bytes.as_ref().map(|bytes| decode_registry(bytes)).transpose()?.unwrap_or_default();
        if observed.bytes.is_some() && current.epoch > epoch.0 {
            return Ok(());
        }
        let next = Registry { epoch: epoch.0, live: roots.clone(), pins: pins.clone(), pending: unpublished.clone() };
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

    /// The registered roots whose `RootPublish` was appended before they were registered.
    fn root_published(&self) -> impl Iterator<Item = (u64, [u8; 32])> + '_ {
        self.live.iter().copied().filter(|root| !self.pending.contains(root))
    }
}

/// The writer epoch `db_id`'s registry was last written under, zero for one with no registry.
pub(crate) async fn registered_epoch(store: &dyn ObjectStore, db_id: Uuid) -> Result<u64> {
    Ok(read_registry(store, db_id).await?.map_or(0, |registry| registry.epoch))
}

/// Every root `db_id`'s registry names, registered or pinned, and every root its open fork edges pin for a child not
/// yet born; read only.
pub(crate) async fn named_roots(store: &dyn ObjectStore, db_id: Uuid) -> Result<Vec<ObjectRef>> {
    let mut named: BTreeSet<(u64, [u8; 32])> = super::lineage::lineage(store, db_id).await?.edges.values()
        .flat_map(|edge| edge.pinned().copied()).collect();
    if let Some(registry) = read_registry(store, db_id).await? {
        named.extend(registry.walked().copied());
    }
    Ok(named.into_iter().map(|(through, digest)| root_ref(db_id, through, digest)).collect())
}

/// `db_id`'s registry, if it has one.
async fn read_registry(store: &dyn ObjectStore, db_id: Uuid) -> Result<Option<Registry>> {
    registry(db_id).read(store).await?.bytes.map(|bytes| decode_registry(&bytes)).transpose()
}


/// Whether `db_id`'s root through `through` with top digest `digest` is registered.
pub(crate) async fn registered_root(store: &dyn ObjectStore, db_id: Uuid, through: u64, digest: [u8; 32]) -> Result<bool> {
    let Some(bytes) = registry(db_id).read(store).await?.bytes else { return Ok(false) };
    Ok(decode_registry(&bytes)?.live.contains(&(through, digest)))
}

/// Deregisters every root of the disposed `db_id` but the pins in `kept`.
async fn deregister_roots(store: &dyn ObjectStore, db_id: Uuid, kept: &[RegisteredPin]) -> Result<()> {
    let registry = registry(db_id);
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

/// Whether `db_id` has registered at least one root of its own.
pub(crate) async fn has_registered_root(store: &dyn ObjectStore, db_id: Uuid) -> Result<bool> {
    let Some(bytes) = registry(db_id).read(store).await?.bytes else { return Ok(false) };
    Ok(!decode_registry(&bytes)?.live.is_empty())
}

/// Removes `db_id`'s registry outright, as though it had never registered a root.
#[cfg(test)]
pub(crate) async fn forget_roots(store: &dyn ObjectStore, db_id: Uuid) -> Result<()> {
    registry(db_id).remove(store).await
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
    Ok(framed(REGISTRY_FORMAT, &bytes))
}

fn encode_root(bytes: &mut Vec<u8>, (through, digest): &RegisteredRoot) -> Result<()> {
    bytes.extend_from_slice(&through.to_be_bytes());
    bytes.extend_from_slice(digest);
    Ok(())
}

fn decode_registry(bytes: &[u8]) -> Result<Registry> {
    let bytes = unframed(bytes, REGISTRY_FORMAT, "rtdb/root-registry-format", "A root registry")?;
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
    Ok(((u64::from_be_bytes(*through), *digest), tail))
}

fn root_ref(db_id: Uuid, through: u64, digest: [u8; 32]) -> ObjectRef {
    ObjectRef { name: root_name(rtdb_log::head::database_id(db_id), Pos(through)), digest }
}

/// The key `db_id`'s catalog top pages are named under, from its lineage secret.
pub(crate) async fn object_names(secrets: &dyn LineageSecrets, db_id: Uuid) -> Result<ObjectNameKey> {
    Ok(LineageKeys::of(&*secrets.of(*db_id.as_bytes())).await?.object_names().clone())
}

/// A root with the database whose lineage names its top page, which a walk of it has to know.
#[derive(Clone, Copy, Debug)]
struct DbRoot {
    db: Uuid,
    root: ObjectRef,
}

fn db_root(db: Uuid, through: u64, digest: [u8; 32]) -> DbRoot { DbRoot { db, root: root_ref(db, through, digest) } }

/// A current root of a lineage member: the database whose root it is, its published position and its top digest.
type Root = (Uuid, u64, [u8; 32]);

/// The lineage a pass over one database protects: the database's ancestors and every descendant, ended ones included,
/// with the current roots of each, and what the roots walked so far reach.
struct Family<'a> {
    collector: &'a Collector,
    disposed: BTreeSet<Uuid>,
    /// The roots each member's `ForkRoot` is born on, read once per member: a child records itself in the lineage
    /// before it writes one.
    births: BTreeMap<Uuid, Option<Root>>,
    roots: BTreeSet<Root>,
    walked: BTreeSet<Root>,
    reach: BTreeSet<ObjectKey>,
}

impl<'a> Family<'a> {
    async fn of(collector: &'a Collector, db: Uuid) -> Result<Self> {
        let mut family = Self {
            collector, disposed: BTreeSet::new(), births: BTreeMap::new(),
            roots: BTreeSet::new(), walked: BTreeSet::new(), reach: BTreeSet::new(),
        };
        family.refresh(db).await?;
        Ok(family)
    }

    /// Re-reads the lineage from `db` and every member's registry, manifest and birth root.
    async fn refresh(&mut self, db: Uuid) -> Result<()> {
        let store = self.collector.storage.store.as_ref();
        let (mut roots, mut disposed) = (BTreeSet::new(), BTreeSet::new());
        for (member, lineage) in super::lineage::tree(store, db).await? {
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
    /// The live member whose own roots, or the root it was born on, reach `key`: the database an incident names.
    async fn live_reader(&self, key: &ObjectKey) -> Result<Option<Uuid>> {
        for (member, birth) in &self.births {
            if self.disposed.contains(member) { continue; }
            let mut roots: Vec<DbRoot> = self.roots.iter().filter(|(owner, _, _)| owner == member)
                .map(|(db, through, digest)| db_root(*db, *through, *digest)).collect();
            roots.extend(birth.map(|(db, through, digest)| db_root(db, through, digest)));
            let mut reach = BTreeSet::new();
            self.collector.reach(&roots, &mut reach).await?;
            if reach.contains(key) { return Ok(Some(*member)); }
        }
        Ok(None)
    }

    async fn reaches(&mut self, key: &ObjectKey, except: Option<Uuid>) -> Result<bool> {
        let fresh: Vec<Root> = self.roots.iter()
            .filter(|root| Some(root.0) != except && !self.walked.contains(*root)).copied().collect();
        for root @ (db, through, digest) in fresh {
            if self.reach.contains(key) { break; }
            self.collector.reach(&[db_root(db, through, digest)], &mut self.reach).await?;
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
        roots.extend(registry.walked().map(|(through, digest)| (member, *through, *digest)));
    }
    if super::disposed(store, member).await? {
        return Ok(true);
    }
    if let std::collections::btree_map::Entry::Vacant(entry) = births.entry(member) {
        let birth = match crate::multi::roots::newest_cold(store, member).await? {
            Some(crate::ColdRoot::Fork(fork)) => Some((fork.parent, fork.at, fork.root)),
            Some(crate::ColdRoot::Root(root)) => Some((member, root.root_publish.through.0, root.root_publish.root)),
            Some(crate::ColdRoot::Empty { .. }) | None => None,
        };
        entry.insert(birth);
    }
    roots.extend(births[&member]);
    Ok(false)
}

impl Collector {
    /// Whether `db_id`'s root through `through` with top digest `digest` is still registered, so that collection walks from it.
    /// A reader leases a root first and checks this second: once both hold, collection can no longer take the root's files.
    pub async fn root_registered(&self, db_id: Uuid, through: u64, digest: [u8; 32]) -> Result<bool> {
        registered_root(self.storage.store.as_ref(), db_id, through, digest).await
    }

    /// One collection pass of `db` (IDEAL §5), run by each event that may let one of its files go: a root cut's
    /// `Collect` item, an epoch trim, a fork edge closing or a pin released (for the parent), a writer epoch ending, and a
    /// disposal.
    ///
    /// - Each retirement record of `db` whose objects no current root of its lineage reaches is carried out and deleted.
    /// - Each object `db` uploaded under an ended writer epoch and no current root reaches is deleted, unless a `Publish` that
    ///   names it waits for a root.
    /// - `db`'s superseded root objects are retired.
    /// - A disposed `db` is collected as [`Self::collect_disposed`] does.
    pub async fn collect_db(&self, db: Uuid) -> Result<Collected> {
        if super::disposed(self.storage.store.as_ref(), db).await? {
            return Ok(self.dispose_pass(db).await?.0);
        }
        self.discharge_custody_destroys(db).await?;
        let mut family = Family::of(self, db).await?;
        let mut collected = self.settle_records(&mut family, db).await?;
        collected.deleted += self.collect_orphans(&mut family, db).await?;
        let cache = crate::multi::page_cache(self.storage.options.cache_bytes, &self.storage.options.memory);
        collected.deleted += root_objects::retire_root_objects(&self.storage.store, self.storage.object_names(db).await?, cache, db, self.witnessed_lower(db).await).await?;
        Ok(collected)
    }

    /// A keeper-witnessed lower bound on now over a fresh challenge, from a query round of this collector's own, which
    /// judges whether `db`'s history pins have expired without waking it. `None` where no witness source is wired or
    /// the round fails: only the database's folded witness judges its pins then, which retires late, never early.
    async fn witnessed_lower(&self, db: Uuid) -> Option<Timestamp> {
        let witnesses = self.storage.collection_witnesses.as_ref().or(self.storage.time_witnesses.as_ref())?;
        match rtdb_log::signed_time::fresh(witnesses.as_ref()).await {
            Ok(witnessed) => Some(witnessed.lower),
            Err(error) => {
                tracing::debug!(database = %db, code = %error.code, "No keeper witness for collection; pins are judged by the folded one");
                None
            }
        }
    }

    /// Carries out `db`'s retirement records: for each, in root order, deletes every object it retires that no current
    /// root of the lineage reaches, then the record once none is left. Untags first what a root of `db` that was
    /// published adds, since reachability governs it from then on.
    async fn settle_records(&self, family: &mut Family<'_>, db: Uuid) -> Result<Collected> {
        let store = self.storage.store.as_ref();
        let records = retirements::pending(store, db).await?;
        if records.is_empty() {
            return Ok(Collected::default());
        }
        let landed = self.landed_roots(db, &records).await?;
        let tags = super::tags::of(store, db).await?;
        for (_, record) in records.iter().filter(|(_, record)| landed.contains(&(record.at, record.root))) {
            for key in record.added()? {
                if let Some(tags) = tags.get(&key) { super::tags::untag(store, tags).await?; }
            }
        }
        let mut collected = Collected::default();
        for (record_key, record) in records {
            if family.holds_before(db, record.at) {
                collected.pending += 1;
                continue;
            }
            let recorded = record.retired()?;
            let seals = retirements::seals(store, &record_key, async {
                self.seals_of(&super::erasure::with_successors(store, &self.storage.units, recorded.clone()).await?).await
            }).await?;
            // The successors an erase named for a retired file go with it: listed first, since the stored seals are where
            // a later pass finds them once the file is gone.
            let mut retired: Vec<ObjectKey> = seals.iter().map(|(key, _)| key.clone()).filter(|key| !recorded.contains(key)).collect();
            retired.extend(recorded);
            let mut left = false;
            let mut deleted = BTreeSet::new();
            for key in retired {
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
                deleted.insert(key);
            }
            collected.deleted += deleted.len();
            // Settling punctures every object the record retires, not only this pass's deletions: an earlier pass may
            // have deleted some and failed before puncturing them.
            let punctured: Vec<(ObjectKey, Option<UnitSeal>)> = seals.into_iter()
                .filter(|(key, _)| !left || deleted.contains(key))
                .map(|(key, seal)| (key, Some(seal))).collect();
            let punctured = self.unshared(family, db, punctured).await?;
            self.puncture_retired(db, &punctured, BTreeSet::new()).await?;
            if left {
                collected.pending += 1;
            } else {
                retirements::remove_seals(store, &record_key).await?;
                delete_missing_ok(store, &record_key).await?;
            }
        }
        Ok(collected)
    }

    /// The roots of `db`'s retirement `records` whose `RootPublish` landed: those its registry records as published, and
    /// each one a cut's record retires the top page of. A cut names as superseded only the newest root its state has
    /// folded, so the naming is evidence that root landed even where the naming cut's own did not.
    async fn landed_roots(&self, db: Uuid, records: &[(ObjectKey, Retirement)]) -> Result<BTreeSet<(u64, [u8; 32])>> {
        let mut landed: BTreeSet<(u64, [u8; 32])> =
            read_registry(self.storage.store.as_ref(), db).await?.iter().flat_map(Registry::root_published).collect();
        let superseded: BTreeSet<&str> = records.iter()
            .filter(|(_, record)| record.at != retirements::DISPOSED_AT)
            .flat_map(|(_, record)| record.retired.iter().map(String::as_str)).collect();
        let names = self.storage.object_names(db).await?;
        for (_, record) in records.iter().filter(|(_, record)| record.at != retirements::DISPOSED_AT) {
            let top = rtdb_index::catalog::pages::root_key(&root_ref(db, record.at, record.root), &names)?;
            if superseded.contains(top.as_str()) {
                landed.insert((record.at, record.root));
            }
        }
        Ok(landed)
    }

    /// The seals of those of `keys` stored and sealed under a keyring.
    async fn seals_of(&self, keys: &[ObjectKey]) -> Result<Vec<(ObjectKey, UnitSeal)>> {
        let mut seals = Vec::new();
        for key in keys {
            if let Some(seal) = self.seal_of(key).await? {
                seals.push((key.clone(), seal));
            }
        }
        Ok(seals)
    }

    /// The seal of `key` while it is stored, read before the collector deletes it: `None` for an object sealed under
    /// no keyring, or one already gone.
    async fn seal_of(&self, key: &ObjectKey) -> Result<Option<UnitSeal>> {
        if !rtdb_storage::sealing::unit_store::is_unit(key) {
            return Ok(None);
        }
        match self.storage.units.seal_of(key).await {
            Ok(seal) => Ok(Some(seal)),
            Err(StorageError::MissingObject(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// The keyring step of IDEAL §5 GC: punctures, in its keyring, every page of each object this pass deleted, so that
    /// no copy of it opens once the keyring's leases end; then retires each keyring those objects, or the tags in
    /// `tagged`, name once nothing it covers is left.
    /// A published keyring names its objects, and is retired once none of them is stored. One that names none is
    /// retired once no tag of `db` names it, since no root reaches its objects and only `db`'s writers tag with it.
    /// A keyring the key home no longer holds, or never held, is passed over.
    /// `deleted`, less each object whose keyring entry the keyring records under another name that a current root of
    /// the lineage reaches: puncturing that entry would make the reachable object unreadable. Each ordinal of a
    /// publication keyring is assigned to one name and every in-store copy re-seals, so only a verbatim byte copy under
    /// another name could share an entry; this guards against one rather than relying on that.
    async fn unshared(
        &self, family: &mut Family<'_>, db: Uuid, deleted: Vec<(ObjectKey, Option<UnitSeal>)>,
    ) -> Result<Vec<(ObjectKey, Option<UnitSeal>)>> {
        let mut names: BTreeMap<KeyringId, Option<BTreeMap<u32, String>>> = BTreeMap::new();
        let mut kept = Vec::with_capacity(deleted.len());
        for (key, seal) in deleted {
            if let Some(seal) = seal {
                let ring = seal.ring();
                if let std::collections::btree_map::Entry::Vacant(entry) = names.entry(ring) {
                    entry.insert(self.storage.units.keys().named_objects(ring).await?);
                }
                let named = names[&ring].as_ref().and_then(|named| named.get(&u32::from(seal.object)))
                    .filter(|named| named.as_str() != key.as_str()).cloned();
                if let Some(named) = named {
                    let named = ObjectKey::new(named)?;
                    family.refresh(db).await?;
                    if family.reaches(&named, None).await? {
                        tracing::warn!(metric = "rtdb_collection_shared_puncture_skipped", %db, object = %key, named = %named,
                            "A deleted object's keyring entry names an object a current root reaches; it is not punctured");
                        continue;
                    }
                }
            }
            kept.push((key, seal));
        }
        Ok(kept)
    }

    async fn puncture_retired(
        &self, db: Uuid, deleted: &[(ObjectKey, Option<UnitSeal>)], tagged: BTreeSet<KeyringId>,
    ) -> Result<()> {
        let keys = self.storage.units.keys();
        let mut rings: BTreeMap<KeyringId, Vec<(&ObjectKey, UnitSeal)>> = tagged.into_iter().map(|ring| (ring, Vec::new())).collect();
        for (key, seal) in deleted {
            if let Some(seal) = seal {
                rings.entry(seal.ring()).or_default().push((key, *seal));
            }
        }
        if rings.is_empty() {
            return Ok(());
        }
        let mut remaining_tags = None;
        for (ring, objects) in rings {
            let Some(named) = keys.recorded_objects(ring).await? else { continue };
            for (key, seal) in objects {
                match self.storage.units.puncture_object(key, seal).await {
                    Ok(()) | Err(StorageError::KeyPunctured { .. }) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            let emptied = if named.is_empty() {
                if remaining_tags.is_none() {
                    remaining_tags = Some(super::tags::of(self.storage.store.as_ref(), db).await?);
                }
                !remaining_tags.iter().flat_map(|tags| tags.values()).flatten().any(|tag| tag.ring == Some(ring))
            } else {
                let mut emptied = true;
                for name in named {
                    match self.storage.store.head_fresh(&ObjectKey::new(name)?).await {
                        Err(StorageError::MissingObject(_)) => {}
                        Ok(_) => { emptied = false; break; }
                        Err(error) => return Err(error.into()),
                    }
                }
                emptied
            };
            if emptied {
                keys.retire(ring).await?;
            }
        }
        Ok(())
    }

    /// Deletes what `db` uploaded under a writer epoch that has ended, and what its erase job uploaded and named, that no
    /// current root of the lineage reaches, keeping what a `Publish` beyond `db`'s newest root names. An object a root
    /// reaches loses its tag instead. An erase upload not yet named stays until `db` is disposed: the job's keyring
    /// swap may still name it.
    /// Reads `db`'s own tags only, so a database whose writer epochs have not changed costs one listing.
    async fn collect_orphans(&self, family: &mut Family<'_>, db: Uuid) -> Result<usize> {
        let store = self.storage.store.as_ref();
        let tags = super::tags::of(store, db).await?;
        let disposed = family.disposed.contains(&db);
        let registered = read_registry(store, db).await?.map_or(0, |registry| registry.epoch);
        let collectable = |tag: &super::tags::Tag| disposed || match tag.db_writer {
            super::tags::TagWriter::Epoch(epoch) => epoch < registered,
            super::tags::TagWriter::EraseNamed => true,
            super::tags::TagWriter::ErasePending => false,
        };
        let ended: Vec<(&ObjectKey, &Vec<super::tags::Tag>)> = tags.iter()
            .filter(|(_, tags)| tags.iter().all(collectable)).collect();
        if ended.is_empty() {
            return Ok(0);
        }
        let kept = self.unrooted(db).await?;
        let ended: Vec<_> = ended.into_iter().filter(|(key, _)| !kept.contains(*key)).collect();
        let candidates: Vec<ObjectKey> = ended.iter().map(|(key, _)| (*key).clone()).collect();
        let seals: BTreeMap<ObjectKey, UnitSeal> = self.seals_of(&candidates).await?.into_iter().collect();
        let (mut deleted, mut rings) = (Vec::new(), BTreeSet::new());
        for (key, tags) in ended {
            family.refresh(db).await?;
            if family.reaches(key, None).await? || self.is_current_root_object(family, db, key).await? {
                super::tags::untag(store, tags).await?;
                continue;
            }
            let punctured = self.puncture_then_delete(family, db, key, seals.get(key).copied()).await?;
            super::tags::untag(store, tags).await?;
            rings.extend(tags.iter().filter_map(|tag| tag.ring));
            deleted.push((key.clone(), punctured));
        }
        let count = deleted.len();
        self.puncture_retired(db, &deleted, rings).await?;
        Ok(count)
    }

    /// Deletes `key`, which no current root of the lineage reaches, after puncturing it under `seal` (IDEAL §5, GC
    /// step 4): a pass that stops in between leaves a punctured object no root reaches, which the next pass deletes, so
    /// no deleted object is ever left open and no record of the pass is needed. Answers the seal it punctured, `None`
    /// where the keyring entry is shared with an object a current root reaches ([`Self::unshared`]).
    async fn puncture_then_delete(
        &self, family: &mut Family<'_>, db: Uuid, key: &ObjectKey, seal: Option<UnitSeal>,
    ) -> Result<Option<UnitSeal>> {
        let punctured = match seal {
            Some(seal) => self.unshared(family, db, vec![(key.clone(), Some(seal))]).await?.into_iter().next().and(Some(seal)),
            None => None,
        };
        if let Some(seal) = punctured {
            match self.storage.units.puncture_object(key, seal).await {
                Ok(()) | Err(StorageError::KeyPunctured { .. } | StorageError::UnitKeyMissing { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
        delete_missing_ok(self.storage.store.as_ref(), key).await?;
        Ok(punctured)
    }

    /// Whether `key` is the object of a root of `db` that is current: one root retirement, not its tag, governs.
    async fn is_current_root_object(&self, family: &Family<'_>, db: Uuid, key: &ObjectKey) -> Result<bool> {
        if !key.as_str().starts_with(&format!("db/{db}/roots/")) {
            return Ok(false);
        }
        let bytes = match self.storage.store.get_fresh(key).await {
            Ok(bytes) => bytes,
            Err(rtdb_storage::Error::MissingObject(_)) => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        Ok(match crate::multi::roots::RootObject::decode(&bytes)?.image()?.decode()? {
            crate::ColdRoot::Root(root) => family.roots.contains(&(db, root.root_publish.through.0, root.root_publish.root)),
            crate::ColdRoot::Fork(_) | crate::ColdRoot::Empty { .. } => true,
        })
    }

    /// The objects `db`'s log names beyond its newest root, settling the entries a root reaches.
    async fn unrooted(&self, db: Uuid) -> Result<BTreeSet<ObjectKey>> {
        let store = self.storage.store.as_ref();
        let registered = read_registry(store, db).await?
            .and_then(|registry| registry.live.iter().map(|(through, _)| *through).max());
        let cut = crate::multi::roots::newest_root(store, db).await?.map(|root| root.root_publish.through.0);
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

    /// Collects the disposed `db_id`, for the node its `dispose` item fires on: carries out its retirement records, the
    /// last of which retires everything its roots reached, deletes what it uploaded that nothing reaches, and once no
    /// fork child needs one of its pins sweeps its own prefixes, keeping what a member of its lineage still reaches.
    /// Its lineage manifest stays while it has fork children, which the last of them removes.
    pub async fn collect_disposed(&self, db_id: Uuid) -> Result<DisposalProgress> {
        if !super::disposed(self.storage.store.as_ref(), db_id).await? {
            return Err(Anomaly::incorrect("rtdb/not-disposed", "The database id is not disposed"));
        }
        Ok(self.dispose_pass(db_id).await?.1)
    }

    async fn dispose_pass(&self, db_id: Uuid) -> Result<(Collected, DisposalProgress)> {
        let store = self.storage.store.as_ref();
        self.discharge_custody_destroys(db_id).await?;
        self.seal_disposal(db_id).await?;
        self.finish_disposal(db_id).await?;
        let mut family = Family::of(self, db_id).await?;
        let mut collected = self.settle_records(&mut family, db_id).await?;
        collected.deleted += self.collect_orphans(&mut family, db_id).await?;
        if collected.pending > 0 {
            // The disposal record waits on the objects a live database still reaches, condemned ones among them.
            let kept: Vec<ObjectKey> = retirements::pending(store, db_id).await?.into_iter()
                .filter(|(_, record)| record.at == retirements::DISPOSED_AT)
                .map(|(_, record)| record.retired()).collect::<Result<Vec<_>>>()?.into_iter().flatten().collect();
            let (condemned, incidents) = self.condemned_kept(&mut family, db_id, kept).await?;
            if !incidents.is_empty() {
                return Err(super::ErasureIncident::failure(&incidents));
            }
            let until = condemned.map_or_else(|| self.next_disposal_pass(), |condemned| condemned.min(self.next_disposal_pass()));
            return Ok((collected, DisposalProgress::Remaining { until }));
        }
        if let Some(until) = self.disposal_pending(db_id).await? {
            return Ok((collected, DisposalProgress::Remaining { until }));
        }
        let swept = self.sweep_disposed(&mut family, db_id).await?;
        collected.deleted += swept.deleted;
        if !swept.incidents.is_empty() {
            return Err(super::ErasureIncident::failure(&swept.incidents));
        }
        if !swept.gone {
            let until = swept.condemned.map_or_else(|| self.next_disposal_pass(), |condemned| condemned.min(self.next_disposal_pass()));
            return Ok((collected, DisposalProgress::Remaining { until }));
        }
        let parent = super::lineage::lineage(store, db_id).await?.parent();
        self.forget_ended(db_id).await?;
        let mut ancestor = parent;
        while let Some(live) = ancestor {
            if !super::disposed(store, live).await? {
                collected.deleted += Box::pin(self.collect_db(live)).await?.deleted;
            }
            ancestor = super::lineage::lineage(store, live).await?.parent();
        }
        Ok((collected, DisposalProgress::Gone))
    }

    /// Writes the disposed `db_id`'s last retirement record, at [`retirements::DISPOSED_AT`]: everything its own current
    /// roots reach and every object its log names beyond them. Written once, while its root objects remain, before
    /// its registry is deregistered.
    ///
    /// `collection/disposal-sealed/<db_id>` records that the record was written, and outlives it: settling the record
    /// deletes it and the pages its roots reach, but the root objects stay until the sweep, so a repeat that recomputed
    /// the record from them would fail on the deleted pages.
    pub(crate) async fn seal_disposal(&self, db_id: Uuid) -> Result<()> {
        let store = self.storage.store.as_ref();
        let sealed = disposal_sealed(db_id)?;
        match store.get_fresh(&sealed).await {
            Ok(_) => return Ok(()),
            Err(StorageError::MissingObject(_)) => {}
            Err(error) => return Err(error.into()),
        }
        if !retirements::pending(store, db_id).await?.iter().any(|(_, record)| record.at == retirements::DISPOSED_AT) {
            self.write_disposal_record(db_id).await?;
        }
        Ok(store.put(&sealed, Bytes::new()).await?)
    }

    async fn write_disposal_record(&self, db_id: Uuid) -> Result<()> {
        let store = self.storage.store.as_ref();
        let mut roots: BTreeSet<(u64, [u8; 32])> = BTreeSet::new();
        if let Some(registry) = read_registry(store, db_id).await? {
            roots.extend(registry.live.iter().copied());
        }
        if let Some(root) = crate::multi::roots::newest_root(store, db_id).await? {
            roots.insert((root.root_publish.through.0, root.root_publish.root));
        }
        let mut retired = BTreeSet::new();
        let refs: Vec<DbRoot> = roots.iter().map(|(through, digest)| db_root(db_id, *through, *digest)).collect();
        self.reach(&refs, &mut retired).await?;
        for entry in super::unrooted::entries(store, db_id).await? {
            for object in entry.objects {
                retired.insert(ObjectKey::new(object)?);
            }
        }
        let record = Retirement::new(retirements::DISPOSED_AT, [0; 32], retired, BTreeSet::new());
        retirements::record(store, db_id, &record).await
    }

    fn next_disposal_pass(&self) -> Timestamp {
        Timestamp((self.storage.options.clock)().0.saturating_add(micros(self.storage.options.disposal_pace)))
    }

    /// When to look at the disposed `db_id`'s registry again, or `None` once it has gone: it stays while a disposal is
    /// still deregistering its live roots or a fork child still needs a pin.
    async fn disposal_pending(&self, db_id: Uuid) -> Result<Option<Timestamp>> {
        let store = self.storage.store.as_ref();
        let Some(current) = read_registry(store, db_id).await? else { return Ok(None) };
        if current.live.is_empty() && current.pins.is_empty() {
            registry(db_id).remove(store).await?;
            return Ok(None);
        }
        Ok(Some(self.next_disposal_pass()))
    }

    /// Deletes what lies under the disposed `db_id`'s own prefixes and no current root of its lineage reaches,
    /// re-checking before each deletion that `db_id` is still disposed.
    ///
    /// A file an erase condemned that a live database still reaches is kept, and the sweep reports the earliest such
    /// erase's `erase_by` so that the next pass runs by then (IDEAL §7 Disposal). Past it, each such file raises an
    /// [`super::ErasureIncident::ReachedPastDeadline`] naming the live database that reaches it.
    async fn sweep_disposed(&self, family: &mut Family<'_>, db_id: Uuid) -> Result<Swept> {
        let store = self.storage.store.as_ref();
        let database_id: String = rtdb_log::head::database_id(db_id).0.iter().map(|byte| format!("{byte:02x}")).collect();
        let mut prefixes = vec![
            format!("{PAGES}/{database_id}"), format!("~rtdb-v1/{}", db_id.simple()), format!("db/{db_id}"),
            super::unrooted::manifest_prefix(db_id),
            super::tags::prefix(db_id), retirements::records_prefix(db_id), retirements::seals_prefix(db_id),
        ];
        // A descendant reads `db_id`'s erase ledger by reference and follows the successors that name its patches; every
        // descendant hangs under a fork child that the lineage manifest still lists.
        let ledger_kept = !super::lineage::lineage(store, db_id).await?.children.is_empty();
        if !ledger_kept {
            prefixes.extend(super::erase_ledger::prefixes(self.storage.domain.as_str(), db_id));
            prefixes.push(super::erasure::patch_prefix(self.storage.domain.as_str(), db_id));
        }
        let mut listed = Vec::new();
        for prefix in prefixes {
            listed.extend(store.list(Some(&ObjectKey::new(prefix)?)).await?.into_iter().map(|object| object.key));
        }
        let seals: BTreeMap<ObjectKey, UnitSeal> = self.seals_of(&listed).await?.into_iter().collect();
        let (mut deleted, mut kept) = (Vec::new(), ledger_kept);
        let mut reached = Vec::new();
        for key in listed {
            family.refresh(db_id).await?;
            if family.reaches(&key, None).await? {
                kept = true;
                reached.push(key);
                continue;
            }
            if !super::disposed(store, db_id).await? {
                return Err(Anomaly::fault("rtdb/not-disposed", "A disposed database id is no longer marked disposed"));
            }
            let punctured = self.puncture_then_delete(family, db_id, &key, seals.get(&key).copied()).await?;
            deleted.push((key, punctured));
        }
        let count = deleted.len();
        self.puncture_retired(db_id, &deleted, BTreeSet::new()).await?;
        let gone = !kept && registry(db_id).read(store).await?.bytes.is_none();
        let (condemned, incidents) = self.condemned_kept(family, db_id, reached).await?;
        Ok(Swept { deleted: count, gone, condemned, incidents })
    }

    /// Of `keys`, which the disposed `db_id` keeps for the live databases that reach them, the earliest `erase_by` of an
    /// erase that condemned one, and a raised [`super::ErasureIncident::ReachedPastDeadline`] for each a live database
    /// still reaches past it.
    async fn condemned_kept(&self, family: &mut Family<'_>, db_id: Uuid, keys: Vec<ObjectKey>)
        -> Result<(Option<Timestamp>, Vec<super::ErasureIncident>)>
    {
        let store = self.storage.store.as_ref();
        let (mut condemned, mut incidents) = (None::<Timestamp>, Vec::new());
        // Asked once, and only once a condemned file is still reached. With no witness nothing is judged past its
        // deadline: the file is kept, so the next pass, which runs by the earliest `erase_by`, judges it again.
        let mut witnessed: Option<Option<Timestamp>> = None;
        for key in keys {
            if self.seal_of(&key).await?.is_none() { continue; }
            family.refresh(db_id).await?;
            if !family.reaches(&key, None).await? { continue; }
            let Some(erase_by) = super::erasure::condemned_until(store, &self.storage.units, self.storage.domain.as_str(), &key).await? else { continue };
            let lower = match witnessed {
                Some(lower) => lower,
                None => *witnessed.insert(self.witnessed_lower(db_id).await),
            };
            if lower.is_none() {
                tracing::warn!(database = %db_id, object = %key,
                    "No keeper witness judges whether a condemned file is reached past its erase_by; the next pass judges it");
            }
            if lower.is_some_and(|lower| lower > erase_by)
                && let Some(reader) = family.live_reader(&key).await?
            {
                let incident = super::ErasureIncident::ReachedPastDeadline { object: key.clone(), erase_by, reader };
                incident.raise();
                incidents.push(incident);
            }
            condemned = Some(condemned.map_or(erase_by, |until| until.min(erase_by)));
        }
        Ok((condemned, incidents))
    }

    /// Removes the swept `db_id` from its lineage: its manifest and its birth record once it has no fork child, and its
    /// name from its parent's children, which in turn removes a disposed parent's that this leaves childless.
    /// A birth record goes only with the manifest, since a live descendant finds its family's lineage key by walking
    /// the birth records of every ancestor up to the founder.
    async fn forget_ended(&self, db_id: Uuid) -> Result<()> {
        let store = self.storage.store.as_ref();
        let mut ended = db_id;
        loop {
            let lineage = super::lineage::lineage(store, ended).await?;
            if !lineage.children.is_empty() { return Ok(()); }
            super::lineage::remove(store, ended).await?;
            super::lineage_secrets::forget_birth(store, ended).await?;
            // The founder goes last, once every member below it has gone with its birth record: its family is over.
            let Some(parent) = lineage.parent() else {
                self.discharge_family_destroys(ended).await?;
                if !super::custody_due::owed(store, ended).await?.is_empty() {
                    return Err(Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb/custody-destroy-owed",
                        "The fork family still owes a custody key destroy its masking marks do not name yet; its lineage key stays"));
                }
                return self.storage.families.destroy(ended).await;
            };
            super::lineage::forget_child(store, parent, ended).await?;
            if !super::disposed(store, parent).await? || read_registry(store, parent).await?.is_some()
                || !store.list(Some(&ObjectKey::new(format!("db/{parent}"))?)).await?.is_empty()
            {
                return Ok(());
            }
            ended = parent;
        }
    }

    /// Deregisters the disposed `db_id`'s roots, keeping only the pins a fork child still needs.
    pub(crate) async fn finish_disposal(&self, db_id: Uuid) -> Result<()> {
        let store = self.storage.store.as_ref();
        let Some(current) = read_registry(store, db_id).await? else { return Ok(()) };
        let mut needed = Vec::new();
        for pin in &current.pins {
            if !super::disposed(store, pin.child).await? && !has_registered_root(store, pin.child).await? {
                needed.push(pin.clone());
            }
        }
        if !current.live.is_empty() || needed != current.pins {
            deregister_roots(store, db_id, &needed).await?;
        }
        Ok(())
    }

    /// The pages and published files each root reaches.
    async fn reach(&self, roots: &[DbRoot], reachable: &mut BTreeSet<ObjectKey>) -> Result<()> {
        let cache = crate::multi::page_cache(self.storage.options.cache_bytes, &self.storage.options.memory);
        for DbRoot { db, root } in roots {
            let names = self.storage.object_names(*db).await?;
            let pages = BoundedCatalog::reachable_pages(*root, &self.storage.store, names.clone(), Arc::clone(&cache));
            futures::pin_mut!(pages);
            while let Some(key) = pages.next().await {
                reachable.insert(key?);
            }
            let catalog = BoundedCatalog::install(*root, &self.storage.store, names, Arc::clone(&cache)).await?;
            let tables: Vec<_> = catalog.tables().cloned().collect();
            for table in tables {
                for descriptor in catalog.tries(&table).await?.descriptors() {
                    for name in descriptor.object_names() {
                        reachable.insert(ObjectKey::new(rtdb_format::keys::published_object_key(name)?)?);
                    }
                    reachable.extend(super::erasure::successor_objects(self.storage.store.as_ref(), self.storage.units.keys(), descriptor).await?);
                }
            }
        }
        Ok(())
    }

    /// The audit of `db`'s lineage tree: counts each member's pending retirement records and upload tags and the
    /// disposed members, and names the strays. It reads the tree through its manifests, never the domain (L9), deletes
    /// nothing and starts no pass; a count that keeps growing names a database whose collection events are not firing.
    pub async fn audit(&self, db: Uuid) -> Result<Audit> {
        let store = self.storage.store.as_ref();
        let tree = super::lineage::tree(store, db).await?;
        let mut audit = Audit { members: tree.iter().map(|(member, _)| *member).collect(), ..Audit::default() };
        for (member, _) in &tree {
            let retirements = retirements::pending(store, *member).await?.len();
            if retirements > 0 { audit.retirements.insert(*member, retirements); }
            let tagged = super::tags::of(store, *member).await?.len();
            if tagged > 0 { audit.tagged.insert(*member, tagged); }
            if super::disposed(store, *member).await? { audit.disposed += 1; }
        }
        (audit.strays, audit.unreadable) = self.strays(&audit.members).await?;
        Ok(audit)
    }

    /// The stored pages and published objects under `members`' prefixes that nothing accounts for: each member's page
    /// prefix, and each object allocation a member's records, tags or roots name. The candidates are listed after a
    /// first read finds those allocations, every record is read again after the listing and each candidate is read
    /// again last, so an upload that lands, or a deletion that settles, while the audit reads is never named.
    async fn strays(&self, members: &BTreeSet<Uuid>) -> Result<(Vec<ObjectKey>, BTreeSet<Uuid>)> {
        let store = self.storage.store.as_ref();
        let (first, unreadable) = self.accounted(members).await;
        if !unreadable.is_empty() {
            return Ok((Vec::new(), unreadable));
        }
        let (accounted, roots) = first;
        let mut reach = BTreeSet::new();
        let mut walked = BTreeSet::new();
        let mut unreadable = BTreeSet::new();
        for root @ (db, through, digest) in roots {
            if self.reach(&[db_root(db, through, digest)], &mut reach).await.is_err() { unreadable.insert(db); }
            walked.insert(root);
        }
        if !unreadable.is_empty() {
            return Ok((Vec::new(), unreadable));
        }
        let mut prefixes: BTreeSet<String> = members.iter().map(|member| {
            let database_id: String = rtdb_log::head::database_id(*member).0.iter().map(|byte| format!("{byte:02x}")).collect();
            format!("{PAGES}/{database_id}")
        }).collect();
        prefixes.extend(accounted.iter().chain(&reach).filter_map(allocation_prefix));
        let mut candidates = BTreeSet::new();
        for prefix in prefixes {
            candidates.extend(store.list(Some(&ObjectKey::new(prefix)?)).await?.into_iter().map(|object| object.key));
        }
        let (again, unreadable) = self.accounted(members).await;
        if !unreadable.is_empty() {
            return Ok((Vec::new(), unreadable));
        }
        let (accounted, roots) = again;
        candidates.retain(|key| !accounted.contains(key) && !reach.contains(key));
        for (db, through, digest) in roots.into_iter().filter(|root| !walked.contains(root)) {
            if candidates.is_empty() { break; }
            if self.reach(&[db_root(db, through, digest)], &mut reach).await.is_err() {
                return Ok((Vec::new(), BTreeSet::from([db])));
            }
            candidates.retain(|key| !reach.contains(key));
        }
        let mut strays = Vec::new();
        for key in candidates {
            match store.head_fresh(&key).await {
                // A sealed family's head reads the unit header, so an object that is no unit is present but corrupt.
                Ok(_) | Err(rtdb_storage::Error::InvalidRange { .. } | rtdb_storage::Error::CorruptUnit { .. }) => strays.push(key),
                Err(rtdb_storage::Error::MissingObject(_)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok((strays, BTreeSet::new()))
    }

    /// What `members`' upload tags, retirement records and `unrooted` entries name, and their current roots; or the
    /// members whose state could not be read.
    async fn accounted(&self, members: &BTreeSet<Uuid>) -> ((BTreeSet<ObjectKey>, BTreeSet<Root>), BTreeSet<Uuid>) {
        let store = self.storage.store.as_ref();
        let (mut accounted, mut roots, mut births, mut unreadable) = (BTreeSet::new(), BTreeSet::new(), BTreeMap::new(), BTreeSet::new());
        for db in members.iter().copied() {
            let read: Result<()> = async {
                accounted.extend(super::tags::of(store, db).await?.into_keys());
                for (_, record) in retirements::pending(store, db).await? {
                    accounted.extend(record.retired()?.into_iter().chain(record.added()?));
                }
                for entry in super::unrooted::entries(store, db).await? {
                    for object in entry.objects { accounted.insert(ObjectKey::new(object)?); }
                }
                let lineage = super::lineage::lineage(store, db).await?;
                current_roots(store, db, &lineage, &mut births, &mut roots).await?;
                Ok(())
            }.await;
            if read.is_err() { unreadable.insert(db); }
        }
        ((accounted, roots), unreadable)
    }
}

/// The `~objects/<allocation>` prefix `key` lies under, if it is a published object.
fn allocation_prefix(key: &ObjectKey) -> Option<String> {
    let mut parts = key.as_str().splitn(3, '/');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(OBJECTS), Some(allocation), Some(_)) => Some(format!("{OBJECTS}/{allocation}")),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use rtdb_types::AnomalyCategory;

    use super::*;

    #[test]
    fn a_root_registry_of_an_unknown_format_is_refused() {
        let registry = Registry {
            epoch: 3,
            live: vec![(9, [1; 32])],
            pins: vec![RegisteredPin { child: Uuid::from_u128(2), root: (4, [2; 32]) }],
            pending: vec![(9, [1; 32])],
        };
        let bytes = encode_registry(&registry).unwrap();
        assert_eq!(decode_registry(&bytes).unwrap(), registry);

        let mut other = bytes.to_vec();
        other[0] = REGISTRY_FORMAT + 1;
        let refused = decode_registry(&other).unwrap_err();
        assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Unsupported, "rtdb/root-registry-format"));
    }
}

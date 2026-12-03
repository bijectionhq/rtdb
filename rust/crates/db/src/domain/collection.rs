//! Collection: one reachability walk from every retained root in the domain, then deletion of what stayed
//! unreachable for the grace period. Several collectors may run at once.
//!
//! - Each holder registers its retained roots under `roots/<inc>`, before it announces a new one.
//! - The candidate ledger records when each unreachable object was first seen. Collectors merge into it by
//!   compare-and-swap, and a first-seen time only ever moves earlier.
//! - Just before each deletion the collector re-reads the registry and the session leases, and walks any root
//!   registered or leased since its walk.
//! - Both the grace and lease expiry are widened by the domain's clock drift, since another node's clock wrote them.
//! - Each pass prunes the sessions whose leases expired, so the lease registers stay bounded.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use bytes::Bytes;
use futures::StreamExt;
use rtdb_index::catalog::{BoundedCatalog, pages::page_key, root_name};
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_stream_journal::Epoch;
use rtdb_types::{Anomaly, Result, kernel::{Incarnation, KeyName, ObjectRef, Pos}};
use uuid::Uuid;

use super::{
    DomainStorage,
    versioned::{Versioned, delete_missing_ok},
};
use crate::multi::fork::ForkMarker;

const ROOTS: &str = "roots";
const OBJECTS: &str = "~objects";
const PAGES: &str = "catalog";
const CANDIDATES: &str = "collection/candidates";

/// What one collection pass did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Collected {
    pub reachable: usize,
    pub deleted: usize,
    pub pending: usize,
    /// The key generations some registered root names; a generation absent here is needed by no registered root.
    pub named_generations: BTreeSet<KeyName>,
}

/// A registered root: the position it covers, its top digest and the key generations its announcement names.
pub(crate) type RegisteredRoot = (u64, [u8; 32], Vec<KeyName>);

fn registry(inc: Uuid) -> Versioned {
    Versioned::new(format!("{ROOTS}/{}", inc.simple()))
}

/// Replaces `inc`'s registered roots, unless a holder under a later tenure registered first.
pub(crate) async fn register_roots(
    store: &dyn ObjectStore, inc: Uuid, epoch: Epoch, roots: impl IntoIterator<Item = RegisteredRoot>,
) -> Result<()> {
    let mut bytes = epoch.0.to_be_bytes().to_vec();
    for (through, digest, keys) in roots {
        bytes.extend_from_slice(&through.to_be_bytes());
        bytes.extend_from_slice(&digest);
        let count = u16::try_from(keys.len()).map_err(|_| Anomaly::fault("rtdb/root-registry", "A root names too many keys"))?;
        bytes.extend_from_slice(&count.to_be_bytes());
        for key in keys {
            bytes.extend_from_slice(&key.domain.0);
            bytes.extend_from_slice(&key.generation.to_be_bytes());
        }
    }
    let bytes = Bytes::from(bytes);
    let registry = registry(inc);
    loop {
        let observed = registry.read(store).await?;
        if let Some(current) = &observed.bytes
            && decode_roots(current)?.0 > epoch.0
        {
            return Ok(());
        }
        if registry.swap(store, &observed, bytes.clone()).await? {
            return Ok(());
        }
    }
}

/// The keys `inc`'s registered root through `through` with top digest `digest` names, or `None` when it is not registered.
pub(crate) async fn registered_root(store: &dyn ObjectStore, inc: Uuid, through: u64, digest: [u8; 32]) -> Result<Option<Vec<KeyName>>> {
    let Some(bytes) = registry(inc).read(store).await?.bytes else { return Ok(None) };
    Ok(decode_roots(&bytes)?.1.into_iter()
        .find(|(registered, top, _)| (*registered, *top) == (through, digest))
        .map(|(_, _, keys)| keys))
}

pub(crate) async fn unregister_roots(store: &dyn ObjectStore, inc: Uuid) -> Result<()> {
    registry(inc).remove(store).await
}

fn decode_roots(bytes: &[u8]) -> Result<(u64, Vec<RegisteredRoot>)> {
    let malformed = || Anomaly::fault("rtdb/root-registry", "A root registry is malformed");
    let (epoch, mut rest) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
    let mut roots = Vec::new();
    while !rest.is_empty() {
        let (through, tail) = rest.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (digest, tail) = tail.split_first_chunk::<32>().ok_or_else(malformed)?;
        let (count, mut tail) = tail.split_first_chunk::<2>().ok_or_else(malformed)?;
        let mut keys = Vec::new();
        for _ in 0..u16::from_be_bytes(*count) {
            let (domain, after) = tail.split_first_chunk::<32>().ok_or_else(malformed)?;
            let (generation, after) = after.split_first_chunk::<8>().ok_or_else(malformed)?;
            keys.push(KeyName { domain: Incarnation(*domain), generation: u64::from_be_bytes(*generation) });
            tail = after;
        }
        roots.push((u64::from_be_bytes(*through), *digest, keys));
        rest = tail;
    }
    Ok((u64::from_be_bytes(*epoch), roots))
}

fn root_ref(inc: Uuid, through: u64, digest: [u8; 32]) -> ObjectRef {
    ObjectRef { name: root_name(crate::head::incarnation(inc), Pos(through)), digest }
}

/// A root, identified for the walked set; `ObjectRef` has no order.
fn identity(root: &ObjectRef) -> (Vec<u8>, u64, [u8; 32]) {
    (root.name.incarnation.0.to_vec(), root.name.seq, root.digest)
}

fn decode_ledger(bytes: Option<&Bytes>) -> Result<BTreeMap<String, i64>> {
    let Some(bytes) = bytes else { return Ok(BTreeMap::new()) };
    let malformed = || Anomaly::fault("rtdb/collection", "The candidate ledger is malformed");
    std::str::from_utf8(bytes).map_err(|_| malformed())?.lines().map(|line| {
        let (since, key) = line.split_once(' ').ok_or_else(malformed)?;
        Ok((key.to_owned(), since.parse().map_err(|_| malformed())?))
    }).collect()
}

fn encode_ledger(ledger: &BTreeMap<String, i64>) -> Bytes {
    ledger.iter().map(|(key, since)| format!("{since} {key}\n")).collect::<String>().into()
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

    /// One collection pass: an object no registered or pinned root reaches is deleted once it has stayed
    /// unreachable for `collection_grace`.
    pub async fn collect(&self) -> Result<Collected> {
        self.prune_sessions().await?;
        let mut collected = self.walk().await?.finish().await?;
        collected.named_generations = self.registered().await?.into_iter()
            .flat_map(|(_, roots)| roots.into_iter().flat_map(|(_, _, keys)| keys))
            .collect();
        Ok(collected)
    }

    /// Every incarnation's registered roots.
    async fn registered(&self) -> Result<Vec<(Uuid, Vec<RegisteredRoot>)>> {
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
        let mut registered = Vec::new();
        for inc in incs {
            if let Some(bytes) = registry(inc).read(store).await?.bytes {
                registered.push((inc, decode_roots(&bytes)?.1));
            }
        }
        Ok(registered)
    }

    async fn roots(&self) -> Result<Vec<ObjectRef>> {
        let store = self.store.as_ref();
        let mut roots = Vec::new();
        for (inc, registered) in self.registered().await? {
            roots.extend(registered.into_iter().map(|(through, digest, _)| root_ref(inc, through, digest)));
        }
        let expired = self.lease_expiry();
        for inc in self.leased().await? {
            for root in self.ledger(inc).await?.leased_roots(expired).await? {
                roots.push(root_ref(root.inc, root.through, root.digest));
            }
        }
        for (child, marker) in ForkMarker::all(&self.store).await? {
            // A fork that raced the child's disposal leaves a marker nothing will remove.
            if super::disposed(store, child).await? {
                ForkMarker::remove(store, child).await?;
                continue;
            }
            roots.push(root_ref(marker.parent, marker.pin.at, marker.pin.root));
        }
        Ok(roots)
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
    fn lease_expiry(&self) -> rtdb_types::Timestamp {
        rtdb_types::Timestamp((self.options.clock)().0.saturating_sub(self.options.drift_micros))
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
            while let Some(name) = pages.next().await {
                reachable.insert(page_key(&name?)?);
            }
            let catalog = BoundedCatalog::install(*root, &self.store, Arc::clone(&cache)).await?;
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
        let roots = self.roots().await?;
        let mut reachable = BTreeSet::new();
        self.reach(&roots, &mut reachable).await?;
        Ok(Collection { storage: self, walked: roots.iter().map(identity).collect(), reachable, listed })
    }
}

impl Collection<'_> {
    pub(crate) fn reaches(&self, key: &ObjectKey) -> bool {
        self.reachable.contains(key)
    }

    pub(crate) async fn finish(mut self) -> Result<Collected> {
        let store = self.storage.store.as_ref();
        let now = (self.storage.options.clock)().0;
        let grace = i64::try_from(self.storage.options.collection_grace.as_micros()).unwrap_or(i64::MAX)
            .saturating_add(self.storage.options.drift_micros);
        let ledger = Versioned::new(CANDIDATES);
        let unreachable: Vec<ObjectKey> = self.listed.difference(&self.reachable).cloned().collect();
        let due = loop {
            let observed = ledger.read(store).await?;
            let mut merged = decode_ledger(observed.bytes.as_ref())?;
            merged.retain(|key, since| {
                let key = ObjectKey::new(key.clone()).ok();
                match key {
                    Some(key) if self.reachable.contains(&key) => false,
                    Some(key) if self.listed.contains(&key) => true,
                    _ => now.saturating_sub(*since) < grace.saturating_mul(2),
                }
            });
            for key in &unreachable {
                merged.entry(key.as_str().to_owned()).and_modify(|since| *since = (*since).min(now)).or_insert(now);
            }
            let due: Vec<ObjectKey> = unreachable.iter()
                .filter(|key| merged.get(key.as_str()).is_some_and(|since| now.saturating_sub(*since) >= grace))
                .cloned().collect();
            if ledger.swap(store, &observed, encode_ledger(&merged)).await? {
                break due;
            }
        };
        let mut deleted = BTreeSet::new();
        for key in due {
            self.catch_up().await?;
            if self.reachable.contains(&key) {
                continue;
            }
            delete_missing_ok(store, &key).await?;
            deleted.insert(key.as_str().to_owned());
        }
        let pending = loop {
            let observed = ledger.read(store).await?;
            let mut merged = decode_ledger(observed.bytes.as_ref())?;
            merged.retain(|key, _| !deleted.contains(key));
            let pending = merged.len();
            if deleted.is_empty() || ledger.swap(store, &observed, encode_ledger(&merged)).await? {
                break pending;
            }
        };
        Ok(Collected { reachable: self.reachable.len(), deleted: deleted.len(), pending })
    }

    /// Walks every root registered since this pass last looked.
    async fn catch_up(&mut self) -> Result<()> {
        let fresh: Vec<ObjectRef> = self.storage.roots().await?.into_iter()
            .filter(|root| !self.walked.contains(&identity(root))).collect();
        self.storage.reach(&fresh, &mut self.reachable).await?;
        self.walked.extend(fresh.iter().map(identity));
        Ok(())
    }
}

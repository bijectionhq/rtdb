//! The key home as the unit store reaches it (IDEAL §6.1): one keyring per publication, sealed under its fork family's
//! lineage key.
//!
//! - [`UnitKeyrings`] resolves the keyring a unit's header names, and keeps it for at most [`L_KEY`] on the boot-time
//!   lease clock, checked before every use, so a puncture or a retired keyring stops opening on every node within it.
//! - [`PublicationKeys`] is one publication's keyring as its writer fills it: created, create-only, before the first
//!   object it covers is uploaded, with each object's ordinal assigned in upload order, and every name recorded in
//!   one keyring update when the publication is published.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use keyhome::{BootClock, Key32, KeyBucket, KeyHome, Keyring, KeyringName, Keyrings, Leaf, LineageSecrets, MemoryKeyBucket, MemoryKms};
pub use keyhome::{L_KEY, LeaseClock, Successor};
use rtdb_types::kernel::{KeyringId, LineageId, UnitSeal};

use crate::{Error, ObjectKey, Result};

/// `error`, met while sealing or opening `object`, as a storage error.
pub(crate) fn key_error(object: &ObjectKey, error: keyhome::Error) -> Error {
    let key = object.to_string();
    match error {
        keyhome::Error::Punctured | keyhome::Error::Destroyed => Error::KeyPunctured { key },
        keyhome::Error::Unavailable(message) | keyhome::Error::Busy(message) => Error::Remote { key, message },
        keyhome::Error::Conflict => Error::Remote { key, message: "the key home changed under a write".into() },
        keyhome::Error::Corrupt(reason) | keyhome::Error::Unsupported(reason) => Error::CorruptUnit { key, reason },
        error @ (keyhome::Error::Versioned(_) | keyhome::Error::Invalid(_)) => Error::Task(format!("{key}: {error}")),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The key home's name for the fork family `lineage`: keyhome holds no rtdb type, so the two meet here.
fn home(lineage: LineageId) -> keyhome::LineageId {
    keyhome::LineageId(lineage.0)
}

fn keyring_name(id: [u8; 16]) -> KeyringName {
    KeyringName::new(hex(&id)).expect("32 hex digits are a keyring name")
}

struct Lease {
    keyring: Arc<Keyring>,
    until: Duration,
}

/// Passive: the keyrings this node's units open under.
pub struct UnitKeyrings {
    lineages: Arc<LineageSecrets>,
    keyrings: Keyrings,
    clock: Arc<dyn LeaseClock>,
    leases: parking_lot::Mutex<HashMap<(LineageId, [u8; 16]), Lease>>,
    lineages_known: parking_lot::Mutex<HashSet<LineageId>>,
}

impl UnitKeyrings {
    pub fn new(lineages: Arc<LineageSecrets>) -> Self {
        Self::with_clock(lineages, Arc::new(BootClock))
    }

    /// Keyrings leased on `clock`, which `lineages` should share.
    pub fn with_clock(lineages: Arc<LineageSecrets>, clock: Arc<dyn LeaseClock>) -> Self {
        Self {
            keyrings: Keyrings::new(Arc::clone(&lineages)),
            lineages,
            clock,
            leases: parking_lot::Mutex::default(),
            lineages_known: parking_lot::Mutex::default(),
        }
    }

    /// Keyrings in a key home held in memory under a KMS held in memory, for tests and single-process tools.
    pub async fn memory(clock: Arc<dyn LeaseClock>) -> Result<Arc<Self>> {
        let (primary, secondary): (Arc<dyn KeyBucket>, Arc<dyn KeyBucket>) =
            (Arc::new(MemoryKeyBucket::new("primary")), Arc::new(MemoryKeyBucket::new("secondary")));
        let home = KeyHome::open("memory", primary, secondary).await
            .map_err(|error| Error::Task(format!("The memory key home does not open: {error}")))?;
        let kms = Arc::new(MemoryKms::new(Key32::random().map_err(|error| Error::Task(error.to_string()))?));
        let lineages = Arc::new(LineageSecrets::with_clock(Arc::new(home), kms, Arc::clone(&clock)));
        Ok(Arc::new(Self::with_clock(lineages, clock)))
    }

    /// [`Self::memory`] on the boot clock, for a caller that cannot await: a key home in memory opens without I/O.
    pub fn in_memory() -> Arc<Self> {
        futures::executor::block_on(Self::memory(Arc::new(BootClock))).expect("a key home in memory opens")
    }

    pub fn lineages(&self) -> &Arc<LineageSecrets> {
        &self.lineages
    }

    /// The time on the lease clock.
    pub fn now(&self) -> Duration {
        self.clock.now()
    }

    /// The lease clock, for what else this node leases for at most [`L_KEY`].
    pub fn clock(&self) -> &Arc<dyn LeaseClock> {
        &self.clock
    }

    /// The keyring `seal` names, and the end of its lease on the lease clock: the copy read within [`L_KEY`], else one
    /// read afresh. `object` names the unit in an error; a keyring the key home does not hold refuses
    /// `rtdb/unit-key-missing`, and one it retired, `rtdb/unit-unreadable`.
    pub async fn lease(
        &self,
        object: &ObjectKey,
        seal: UnitSeal,
    ) -> Result<(Arc<Keyring>, Duration)> {
        let at = (seal.lineage, seal.keyring);
        let mut retried_expiry = false;
        loop {
            let started = {
                let leases = self.leases.lock();
                let now = self.clock.now();
                if let Some(lease) = leases.get(&at).filter(|lease| now < lease.until) {
                    return Ok((Arc::clone(&lease.keyring), lease.until));
                }
                now
            };
            let keyring = self
                .keyrings
                .read(home(at.0), &keyring_name(seal.keyring))
                .await
                .map_err(|error| key_error(object, error))?
                .ok_or_else(|| Error::UnitKeyMissing {
                    key: object.to_string(),
                })?;
            let until = started + L_KEY;
            let mut leases = self.leases.lock();
            let now = self.clock.now();
            if now >= until {
                if retried_expiry {
                    return Err(Error::Remote {
                        key: object.to_string(),
                        message: "The provider did not open the keyring within its serving lease"
                            .into(),
                    });
                }
                retried_expiry = true;
                continue;
            }
            let keyring = Arc::new(keyring);
            leases.retain(|_, lease| now < lease.until);
            leases.insert(
                at,
                Lease {
                    keyring: Arc::clone(&keyring),
                    until,
                },
            );
            return Ok((keyring, until));
        }
    }

    /// Punctures every page of the object `seal` names in its keyring: this node stops opening it at once, and every
    /// other node once its lease ends.
    pub async fn puncture_object(&self, object: &ObjectKey, seal: UnitSeal) -> Result<()> {
        self.keyrings.update(home(seal.lineage), &keyring_name(seal.keyring), |keyring| keyring.puncture_object(u32::from(seal.object)))
            .await.map_err(|error| key_error(object, error))?;
        self.leases.lock().remove(&(seal.lineage, seal.keyring));
        Ok(())
    }

    /// Applies `edits`, every one of them to an object of `ring`, in one compare-and-swap of that keyring: each
    /// records its pages' successors, and punctures the leaves its [`Puncture`] names, which it may only where its
    /// successors' scope covers every database that reads the object. A successor or puncture already recorded is
    /// kept, so a retried erase job writes nothing new.
    pub async fn erase(&self, ring: KeyringId, edits: &[ObjectErasure]) -> Result<()> {
        if edits.is_empty() {
            return Ok(());
        }
        if let Some(stray) = edits.iter().find(|edit| (edit.seal.lineage, edit.seal.keyring) != (ring.lineage, ring.keyring)) {
            return Err(Error::Task(format!("{} is not an object of keyring {}", stray.object, hex(&ring.keyring))));
        }
        self.keyrings
            .update(home(ring.lineage), &keyring_name(ring.keyring), |keyring| {
                for edit in edits {
                    let object = u32::from(edit.seal.object);
                    for (page, successor) in &edit.successors {
                        keyring.add_successor(Leaf { object, page: *page }, successor.clone())?;
                    }
                    match &edit.puncture {
                        Puncture::Keep => {}
                        Puncture::Pages(pages) => {
                            for page in pages {
                                keyring.puncture_page(Leaf { object, page: *page })?;
                            }
                        }
                        Puncture::Whole => keyring.puncture_object(object)?,
                    }
                }
                Ok(())
            })
            .await
            .map(drop)
            .map_err(|error| Error::Task(format!("Keyring {} does not record an erasure: {error}", hex(&ring.keyring))))?;
        self.leases.lock().remove(&(ring.lineage, ring.keyring));
        Ok(())
    }

    /// The successor a database reads in place of page `page` of the object `seal` names: the nearest of `lineage`'s
    /// (the reading database, then its ancestors nearest first), through the leased keyring.
    pub async fn successor(&self, object: &ObjectKey, seal: UnitSeal, page: u32, lineage: &[[u8; 16]]) -> Result<Option<Successor>> {
        let (keyring, _) = self.lease(object, seal).await?;
        Ok(keyring.successor_for(Leaf { object: u32::from(seal.object), page }, lineage).cloned())
    }

    /// The successor a database reads in place of the object `seal` names, of `pages` pages: the one, on any of its
    /// pages, recorded for the nearest of `lineage`, at the lowest page that nearest scope names.
    pub async fn object_successor(
        &self, object: &ObjectKey, seal: UnitSeal, pages: u32, lineage: &[[u8; 16]],
    ) -> Result<Option<(u32, Successor)>> {
        let (keyring, _) = self.lease(object, seal).await?;
        let leaves = (0..pages.max(1)).map(|page| Leaf { object: u32::from(seal.object), page });
        Ok(lineage.iter().find_map(|database| leaves.clone().find_map(|leaf| {
            keyring.successors(leaf).find(|successor| successor.scope == *database).map(|successor| (leaf.page, successor.clone()))
        })))
    }

    /// Every successor recorded on any of the `pages` pages of the object `seal` names, in any scope, read from the
    /// key home past every lease, as [`Self::fresh_successors`] reads one page's.
    pub async fn fresh_object_successors(&self, object: &ObjectKey, seal: UnitSeal, pages: u32) -> Result<Vec<(u32, Successor)>> {
        let keyring = self.keyrings.read(home(seal.lineage), &keyring_name(seal.keyring)).await
            .map_err(|error| key_error(object, error))?
            .ok_or_else(|| Error::UnitKeyMissing { key: object.to_string() })?;
        Ok((0..pages.max(1)).flat_map(|page| {
            keyring.successors(Leaf { object: u32::from(seal.object), page }).cloned().map(move |successor| (page, successor))
        }).collect())
    }

    /// The pages of the `pages`-page object `seal` names that are punctured with no successor to read in their place,
    /// neither on the page nor on the object's first page: rows no reader can reach again. Read from the key home past
    /// every lease.
    pub async fn lost_pages(&self, object: &ObjectKey, seal: UnitSeal, pages: u32) -> Result<BTreeSet<u32>> {
        let keyring = self.keyrings.read(home(seal.lineage), &keyring_name(seal.keyring)).await
            .map_err(|error| key_error(object, error))?
            .ok_or_else(|| Error::UnitKeyMissing { key: object.to_string() })?;
        let leaf = |page| Leaf { object: u32::from(seal.object), page };
        if keyring.successors(leaf(0)).next().is_some() {
            return Ok(BTreeSet::new());
        }
        Ok((0..pages.max(1)).filter(|page| keyring.is_punctured(leaf(*page)) && keyring.successors(leaf(*page)).next().is_none()).collect())
    }

    /// Every successor recorded for page `page` of the object `seal` names, in any scope, read from the key home past
    /// every lease: what collection decides reachability from, since a lease up to [`L_KEY`] old can miss a successor
    /// recorded since and so a patch it names.
    pub async fn fresh_successors(&self, object: &ObjectKey, seal: UnitSeal, page: u32) -> Result<Vec<Successor>> {
        let keyring = self.keyrings.read(home(seal.lineage), &keyring_name(seal.keyring)).await
            .map_err(|error| key_error(object, error))?
            .ok_or_else(|| Error::UnitKeyMissing { key: object.to_string() })?;
        Ok(keyring.successors(Leaf { object: u32::from(seal.object), page }).cloned().collect())
    }

    /// The object names `ring` records, or `None` where the key home holds no such keyring: none before its publication
    /// is published, and every object it sealed after.
    pub async fn recorded_objects(&self, ring: KeyringId) -> Result<Option<Vec<String>>> {
        Ok(self.held(ring).await?.map(|keyring| keyring.objects().map(|(_, name)| name.to_owned()).collect()))
    }

    /// The object name `ring` records for each ordinal, or `None` where the key home holds no such keyring.
    pub async fn named_objects(&self, ring: KeyringId) -> Result<Option<BTreeMap<u32, String>>> {
        Ok(self.held(ring).await?.map(|keyring| keyring.objects().map(|(object, name)| (object, name.to_owned())).collect()))
    }

    /// `ring` as the key home holds it: `None` before it is published, and once it is retired.
    async fn held(&self, ring: KeyringId) -> Result<Option<Keyring>> {
        match self.keyrings.read(home(ring.lineage), &keyring_name(ring.keyring)).await {
            Ok(keyring) => Ok(keyring),
            Err(keyhome::Error::Punctured) => Ok(None),
            Err(error) => Err(Error::Task(format!("Keyring {} does not read: {error}", hex(&ring.keyring)))),
        }
    }

    /// Retires `ring` once collection has deleted every object it covers, so that no copy of them opens again.
    pub async fn retire(&self, ring: KeyringId) -> Result<()> {
        self.keyrings.retire(home(ring.lineage), &keyring_name(ring.keyring)).await
            .map_err(|error| Error::Task(format!("Keyring {} does not retire: {error}", hex(&ring.keyring))))?;
        self.leases.lock().remove(&(ring.lineage, ring.keyring));
        Ok(())
    }

    /// Creates `lineage`'s key unless this process already saw it exist.
    async fn ensure_lineage(&self, lineage: LineageId) -> keyhome::Result<()> {
        if self.lineages_known.lock().contains(&lineage) {
            return Ok(());
        }
        self.lineages.create(home(lineage)).await?;
        self.lineages_known.lock().insert(lineage);
        Ok(())
    }
}

/// One object's part in an erase: the successors recorded on its pages, and which of its leaves are punctured.
#[derive(Clone, Debug)]
pub struct ObjectErasure {
    pub object: ObjectKey,
    pub seal: UnitSeal,
    pub successors: Vec<(u32, Successor)>,
    /// Other than [`Puncture::Keep`] only where every database that reads the object is in its successors' scope, or
    /// it reads the object no more.
    pub puncture: Puncture,
}

/// Which leaves of an object an erase punctures (IDEAL §6.2 step 4): a puncture is per leaf.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Puncture {
    Keep,
    /// The pages named; the erase job punctures none this way until a successor can patch an object page by page.
    Pages(std::collections::BTreeSet<u32>),
    /// Every page: what the erase job punctures of each object of a file it replaces.
    Whole,
}

#[derive(Default)]
struct Objects {
    created: bool,
    ordinals: BTreeMap<String, u16>,
}

/// Passive: one publication's keyring, as its writer fills it.
///
/// The keyring is created, create-only, at the first upload; ordinals are assigned in upload order and travel in each
/// unit's header; the ordinal -> name map is written into the keyring by one update when the publication is published
/// ([`Self::publish`]). An object uploaded and never published is never named: GC finds it by its upload tag.
pub struct PublicationKeys {
    keyrings: Arc<UnitKeyrings>,
    lineage: LineageId,
    id: [u8; 16],
    objects: tokio::sync::Mutex<Objects>,
}

impl PublicationKeys {
    /// The keyring of a new publication of the fork family `lineage`; nothing is written until its first object is.
    pub fn new(keyrings: Arc<UnitKeyrings>, lineage: LineageId) -> Self {
        Self { keyrings, lineage, id: *uuid::Uuid::new_v4().as_bytes(), objects: tokio::sync::Mutex::default() }
    }

    pub fn lineage(&self) -> LineageId {
        self.lineage
    }

    pub fn keyring(&self) -> [u8; 16] {
        self.id
    }

    /// This publication's keyring, which an upload tag names before the keyring exists.
    pub fn ring(&self) -> KeyringId {
        KeyringId { lineage: self.lineage, keyring: self.id }
    }

    /// The seal `object` is written under and the keyring holding its page keys. An object this publication already
    /// sealed keeps its ordinal; a new one takes the next, and the first creates the keyring.
    ///
    /// Every object after the first leases the keyring as a read does, so a keyring retired or a lineage destroyed
    /// while the publication runs refuses the next object it would seal, within [`L_KEY`].
    pub(crate) async fn assign(&self, object: &ObjectKey) -> Result<(UnitSeal, Arc<Keyring>)> {
        let mut objects = self.objects.lock().await;
        let name = object.as_str();
        let ordinal = match objects.ordinals.get(name) {
            Some(ordinal) => *ordinal,
            None => u16::try_from(objects.ordinals.len())
                .map_err(|_| Error::Task(format!("Publication keyring {} covers no more objects", hex(&self.id))))?,
        };
        let keyring = if objects.created {
            self.keyrings.lease(object, self.seal(ordinal)).await?.0
        } else {
            let failed = |error| key_error(object, error);
            self.keyrings.ensure_lineage(self.lineage).await.map_err(failed)?;
            let keyring = Keyring::new().map_err(failed)?;
            self.keyrings.keyrings.create(home(self.lineage), &keyring_name(self.id), &keyring).await.map_err(failed)?;
            objects.created = true;
            Arc::new(keyring)
        };
        objects.ordinals.insert(name.to_owned(), ordinal);
        Ok((self.seal(ordinal), keyring))
    }

    /// Records the name of every object `assign` sealed under this keyring, in one keyring update. Its writer calls it
    /// once every object is uploaded and before its `Publish` is appended, so that every published object is named.
    /// A publication that sealed nothing writes nothing.
    pub async fn publish(&self) -> Result<()> {
        let objects = self.objects.lock().await;
        if !objects.created {
            return Ok(());
        }
        let ring = keyring_name(self.id);
        self.keyrings.keyrings
            .update(home(self.lineage), &ring, |keyring| {
                objects.ordinals.iter().try_for_each(|(name, ordinal)| keyring.name_object(u32::from(*ordinal), name))
            })
            .await
            .map(drop)
            .map_err(|error| Error::Task(format!("Publication keyring {} does not record its objects: {error}", hex(&self.id))))
    }

    fn seal(&self, object: u16) -> UnitSeal {
        UnitSeal { lineage: self.lineage, keyring: self.id, object }
    }
}

/// A lease clock a test moves by hand.
#[derive(Default)]
pub struct ManualClock(parking_lot::Mutex<Duration>);

impl ManualClock {
    pub fn advance(&self, by: Duration) {
        *self.0.lock() += by;
    }
}

impl LeaseClock for ManualClock {
    fn now(&self) -> Duration {
        *self.0.lock()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bytes::Bytes;
    use futures::future::BoxFuture;
    use keyhome::{Precondition, Tag, Versioning};
    use tokio::sync::Notify;

    use super::*;

    struct PausedBucket {
        inner: MemoryKeyBucket,
        remaining: AtomicUsize,
        opened: Notify,
        resume: Notify,
    }

    impl KeyBucket for PausedBucket {
        fn name(&self) -> &str {
            self.inner.name()
        }

        fn versioning(&self) -> BoxFuture<'_, keyhome::Result<Versioning>> {
            self.inner.versioning()
        }

        fn get<'a>(
            &'a self,
            path: &'a str,
        ) -> BoxFuture<'a, keyhome::Result<Option<(Bytes, Tag)>>> {
            Box::pin(async move {
                let stored = self.inner.get(path).await?;
                if path.contains("/keyrings/")
                    && self
                        .remaining
                        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                            count.checked_sub(1)
                        })
                        .is_ok()
                {
                    self.opened.notify_one();
                    self.resume.notified().await;
                }
                Ok(stored)
            })
        }

        fn put<'a>(
            &'a self,
            path: &'a str,
            bytes: Bytes,
            condition: Option<Precondition>,
        ) -> BoxFuture<'a, keyhome::Result<Tag>> {
            self.inner.put(path, bytes, condition)
        }
    }

    async fn pausing_keyring_reads(
        count: usize,
    ) -> (
        Arc<UnitKeyrings>,
        Arc<ManualClock>,
        Arc<PausedBucket>,
        ObjectKey,
        UnitSeal,
    ) {
        let clock = Arc::new(ManualClock::default());
        let bucket = Arc::new(PausedBucket {
            inner: MemoryKeyBucket::new("primary"),
            remaining: AtomicUsize::new(0),
            opened: Notify::new(),
            resume: Notify::new(),
        });
        let home = Arc::new(
            KeyHome::open(
                "test",
                bucket.clone(),
                Arc::new(MemoryKeyBucket::new("secondary")),
            )
            .await
            .unwrap(),
        );
        let kms = Arc::new(MemoryKms::new(Key32::new([7; 32])));
        let lineages = Arc::new(LineageSecrets::with_clock(home, kms, clock.clone()));
        let keyrings = Arc::new(UnitKeyrings::with_clock(lineages, clock.clone()));
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([2; 16]));
        let object = ObjectKey::new("~objects/leased/0").unwrap();
        let (seal, _) = publication.assign(&object).await.unwrap();
        publication.publish().await.unwrap();
        bucket.remaining.store(count, Ordering::Relaxed);
        (keyrings, clock, bucket, object, seal)
    }

    #[tokio::test]
    async fn a_provider_reply_at_the_lease_cutoff_observes_keyring_retirement() {
        let (keyrings, clock, bucket, object, seal) = pausing_keyring_reads(1).await;
        let opening = tokio::spawn({
            let keyrings = Arc::clone(&keyrings);
            async move { keyrings.lease(&object, seal).await }
        });
        bucket.opened.notified().await;
        keyrings
            .keyrings
            .retire(home(seal.lineage), &keyring_name(seal.keyring))
            .await
            .unwrap();
        clock.advance(L_KEY);
        bucket.resume.notify_one();

        assert!(matches!(
            opening.await.unwrap(),
            Err(Error::KeyPunctured { .. })
        ));
        assert!(keyrings.leases.lock().is_empty());
    }

    #[tokio::test]
    async fn two_expired_keyring_reads_return_a_retryable_provider_error() {
        let (keyrings, clock, bucket, object, seal) = pausing_keyring_reads(2).await;
        let mut opening = tokio::spawn({
            let keyrings = Arc::clone(&keyrings);
            async move { keyrings.lease(&object, seal).await }
        });
        for _ in 0..2 {
            tokio::select! {
                _ = bucket.opened.notified() => {}
                _ = &mut opening => panic!("The caller resolved before reading the keyring twice"),
            }
            clock.advance(L_KEY);
            bucket.resume.notify_one();
        }

        assert!(matches!(opening.await.unwrap(), Err(Error::Remote { .. })));
        assert!(keyrings.leases.lock().is_empty());
    }

    #[tokio::test]
    async fn a_retired_keyring_records_no_objects() {
        let keyrings = UnitKeyrings::memory(Arc::new(ManualClock::default())).await.unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([1; 16]));
        let (seal, _) = publication.assign(&ObjectKey::new("~objects/a/0").unwrap()).await.unwrap();
        publication.publish().await.unwrap();
        assert_eq!(keyrings.recorded_objects(seal.ring()).await.unwrap(), Some(vec!["~objects/a/0".to_owned()]));

        keyrings.retire(seal.ring()).await.unwrap();
        assert_eq!(keyrings.recorded_objects(seal.ring()).await.unwrap(), None);
        assert_eq!(keyrings.named_objects(seal.ring()).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_publication_names_its_objects_in_upload_order_only_once_published() {
        let keyrings = UnitKeyrings::memory(Arc::new(ManualClock::default())).await.unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([1; 16]));
        let (first, second) = (ObjectKey::new("~objects/a/0").unwrap(), ObjectKey::new("~objects/a/1").unwrap());
        let (seal, _) = publication.assign(&first).await.unwrap();
        assert_eq!(seal, UnitSeal { lineage: LineageId([1; 16]), keyring: publication.keyring(), object: 0 });
        assert_eq!(publication.assign(&second).await.unwrap().0.object, 1);
        assert_eq!(publication.assign(&first).await.unwrap().0.object, 0, "a retried upload keeps its ordinal");
        let (lineage, ring) = (home(seal.lineage), keyring_name(seal.keyring));
        let stored = keyrings.keyrings.read(lineage, &ring).await.unwrap().unwrap();
        assert_eq!(stored.objects().count(), 0, "no name is written before the publication is");

        publication.publish().await.unwrap();
        let stored = keyrings.keyrings.read(lineage, &ring).await.unwrap().unwrap();
        assert_eq!(stored.objects().collect::<Vec<_>>(), [(0, "~objects/a/0"), (1, "~objects/a/1")]);
    }

    #[tokio::test]
    async fn a_publication_refuses_its_next_object_once_its_keyring_is_retired() {
        let keyrings = UnitKeyrings::memory(Arc::new(ManualClock::default())).await.unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([4; 16]));
        let (seal, _) = publication.assign(&ObjectKey::new("~objects/a/0").unwrap()).await.unwrap();
        publication.assign(&ObjectKey::new("~objects/a/1").unwrap()).await.unwrap();
        keyrings.retire(seal.ring()).await.unwrap();

        assert!(matches!(publication.assign(&ObjectKey::new("~objects/a/2").unwrap()).await, Err(Error::KeyPunctured { .. })));
        assert!(matches!(publication.assign(&ObjectKey::new("~objects/a/0").unwrap()).await, Err(Error::KeyPunctured { .. })),
            "a retried upload is refused too");
    }

    #[tokio::test]
    async fn a_publication_refuses_its_next_object_once_its_lineage_is_destroyed() {
        let keyrings = UnitKeyrings::memory(Arc::new(ManualClock::default())).await.unwrap();
        let lineage = LineageId([5; 16]);
        let publication = PublicationKeys::new(Arc::clone(&keyrings), lineage);
        publication.assign(&ObjectKey::new("~objects/a/0").unwrap()).await.unwrap();
        keyrings.lineages().delete(home(lineage)).await.unwrap();

        assert!(matches!(publication.assign(&ObjectKey::new("~objects/a/1").unwrap()).await, Err(Error::KeyPunctured { .. })));
    }

    #[tokio::test]
    async fn a_publication_that_sealed_nothing_publishes_no_keyring() {
        let keyrings = UnitKeyrings::memory(Arc::new(ManualClock::default())).await.unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([3; 16]));
        publication.publish().await.unwrap();
        assert_eq!(keyrings.keyrings.read(home(LineageId([3; 16])), &keyring_name(publication.keyring())).await.unwrap(), None);
    }

    #[tokio::test]
    async fn an_erase_records_its_successor_and_puncture_in_one_update_that_a_retry_repeats_harmlessly() {
        let keyrings = UnitKeyrings::memory(Arc::new(ManualClock::default())).await.unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([5; 16]));
        let object = ObjectKey::new("~objects/c/0").unwrap();
        let (seal, _) = publication.assign(&object).await.unwrap();
        publication.publish().await.unwrap();
        let (issuer, child, stranger) = ([1; 16], [2; 16], [3; 16]);
        let successor = Successor { patch: "data/test/patches/p".into(), page: 0, scope: issuer, segment: 1 };
        let edit = ObjectErasure { object: object.clone(), seal, successors: vec![(0, successor.clone())], puncture: Puncture::Whole };
        keyrings.erase(publication.ring(), std::slice::from_ref(&edit)).await.unwrap();
        keyrings.erase(publication.ring(), &[edit]).await.unwrap();

        assert_eq!(keyrings.successor(&object, seal, 0, &[child, issuer]).await.unwrap(), Some(successor),
            "a descendant follows its ancestor's successor");
        assert_eq!(keyrings.successor(&object, seal, 0, &[stranger]).await.unwrap(), None, "a database outside the scope does not");
        let (keyring, _) = keyrings.lease(&object, seal).await.unwrap();
        assert!(keyring.is_punctured(Leaf { object: 0, page: 0 }), "the old page no longer opens");
    }

    #[tokio::test]
    async fn a_successor_on_one_page_replaces_the_object_and_a_sparse_puncture_leaves_its_other_pages() {
        let keyrings = UnitKeyrings::memory(Arc::new(ManualClock::default())).await.unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([7; 16]));
        let object = ObjectKey::new("~objects/d/0").unwrap();
        let (seal, _) = publication.assign(&object).await.unwrap();
        publication.publish().await.unwrap();
        let (issuer, child, parent) = ([1; 16], [2; 16], [4; 16]);
        let nearer = Successor { patch: "data/test/patches/near".into(), page: 0, scope: issuer, segment: 1 };
        let farther = Successor { patch: "data/test/patches/far".into(), page: 0, scope: parent, segment: 1 };
        let edit = ObjectErasure {
            object: object.clone(), seal, successors: vec![(3, nearer.clone()), (1, farther.clone())],
            puncture: Puncture::Pages([3].into()),
        };
        keyrings.erase(publication.ring(), &[edit]).await.unwrap();

        assert_eq!(keyrings.object_successor(&object, seal, 5, &[child, issuer, parent]).await.unwrap(), Some((3, nearer.clone())),
            "the nearest scope's successor wins whichever page records it");
        assert_eq!(keyrings.object_successor(&object, seal, 3, &[issuer]).await.unwrap(), None, "a page past the object's is not read");
        assert_eq!(keyrings.fresh_object_successors(&object, seal, 5).await.unwrap(), vec![(1, farther), (3, nearer)]);
        let (keyring, _) = keyrings.lease(&object, seal).await.unwrap();
        assert!(keyring.is_punctured(Leaf { object: 0, page: 3 }), "the reached page no longer opens");
        assert!(!keyring.is_punctured(Leaf { object: 0, page: 2 }), "the object's other pages still open");
    }

    #[tokio::test]
    async fn fresh_successors_name_a_successor_another_node_recorded_within_the_lease() {
        let clock = Arc::new(ManualClock::default());
        let reader = UnitKeyrings::memory(clock.clone()).await.unwrap();
        let writer = Arc::new(UnitKeyrings::with_clock(Arc::clone(reader.lineages()), clock));
        let publication = PublicationKeys::new(Arc::clone(&reader), LineageId([6; 16]));
        let object = ObjectKey::new("~objects/a/0").unwrap();
        let (seal, _) = publication.assign(&object).await.unwrap();
        publication.publish().await.unwrap();
        let issuer = [9; 16];
        assert_eq!(reader.successor(&object, seal, 0, &[issuer]).await.unwrap(), None, "the reader leases the keyring");

        let successor = Successor { patch: "data/test/patches/q".into(), page: 0, scope: issuer, segment: 1 };
        let edit = ObjectErasure { object: object.clone(), seal, successors: vec![(0, successor.clone())], puncture: Puncture::Keep };
        writer.erase(publication.ring(), &[edit]).await.unwrap();

        assert_eq!(reader.successor(&object, seal, 0, &[issuer]).await.unwrap(), None, "the lease still serves its copy");
        assert_eq!(reader.fresh_successors(&object, seal, 0).await.unwrap(), vec![successor],
            "a fresh read sees the successor the lease hides");
    }

    #[tokio::test]
    async fn a_keyring_is_read_again_once_its_lease_ends() {
        let clock = Arc::new(ManualClock::default());
        let keyrings = UnitKeyrings::memory(clock.clone()).await.unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([2; 16]));
        let object = ObjectKey::new("~objects/b/0").unwrap();
        let (seal, _) = publication.assign(&object).await.unwrap();
        let (_, until) = keyrings.lease(&object, seal).await.unwrap();
        assert_eq!(until, L_KEY);
        keyrings.keyrings.update(home(seal.lineage), &keyring_name(seal.keyring), |keyring| keyring.puncture_object(0))
            .await.unwrap();
        assert!(!keyrings.lease(&object, seal).await.unwrap().0.is_punctured(keyhome::Leaf { object: 0, page: 0 }),
            "the leased copy serves until its lease ends");
        clock.advance(L_KEY);
        assert!(keyrings.lease(&object, seal).await.unwrap().0.is_punctured(keyhome::Leaf { object: 0, page: 0 }));
    }
}

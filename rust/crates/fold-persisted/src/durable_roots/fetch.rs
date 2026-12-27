//! The one way from the cut that a head or a checkpoint states to the root there. Passive: a read runs on its caller's task.
//!
//! A head holds the digest of its root and no byte of it, so whoever opens or continues a log reads the object here. The
//! object answers only for the whole cut: its position, its chain and the digest of its bytes. A decoded image also stands
//! on a basis that agrees with them ([`ColdImage::decode`]).
//!
//! [`RootReadBack`] is stricter. What it gives is the proof under which a checkpoint is confirmed and records are
//! released, so it reads the store each time, and gives a root only where the database cut it itself.

#[path = "fetch_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fetch_step;
#[path = "fetch_w39_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fetch_w39_step;
use fetch_w39_step::Fault;

use std::{
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use futures::future::BoxFuture;
use rtdb_budget::lru::Lru;
use rtdb_domain::placement::DbRef;
use rtdb_log::physical::{Checkpoint, EvidenceVerifier, Head, Refusal, SealedCut, Versioned};
use rtdb_log::{head_annex::HeadAnnex, log_address, log_error, proven_root::{RootReadBack, StoredRoot}};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result, Retry};
use async_lock::Semaphore;
use logkeeper_effects::Monotonic;
use uuid::Uuid;

use super::root_evidence::reads_again;
use super::{ColdImage, RootNamed, malformed, object_keys_at, position_prefix, select_image};

const ROOT_CACHE_BYTES: usize = 64 * 1024 * 1024;
const MAX_READS: usize = 16;
const READ_BOUND: Duration = Duration::from_secs(10);
const RETRY_DELAY: Duration = Duration::from_millis(50);

/// The roots of a node's storage domain. It keeps the images that it read, and never a proof.
pub struct ParentRoots {
    cached: Mutex<Lru<(Uuid, SealedCut), ColdImage>>,
    /// Checks the checkpoint in the basis of each object that is read.
    verifier: Option<Arc<dyn EvidenceVerifier>>,
    /// The domain's object store, which root objects are read from once it is given.
    objects: OnceLock<Arc<UnitStore>>,
    reads: Semaphore,
}

impl ParentRoots {
    /// Reads the store that [`ParentRoots::read_objects`] gives it, and leaves the evidence of a basis to its caller.
    pub fn cached() -> Self {
        Self {
            cached: Mutex::new(Lru::new(ROOT_CACHE_BYTES)),
            verifier: None,
            objects: OnceLock::new(),
            reads: Semaphore::new(MAX_READS),
        }
    }

    /// Also checks the checkpoint in the basis of each object under `verifier`, the cell CA's.
    pub fn reading(verifier: Arc<dyn EvidenceVerifier>) -> Self {
        Self { verifier: Some(verifier), ..Self::cached() }
    }

    /// Bind once before serving. Clones share this store and its remembered roots.
    /// A replacement store must start with its own empty cache, even during an in-flight read.
    pub fn read_objects(&self, store: Arc<UnitStore>) -> Result<()> {
        self.objects.set(store).map_err(|_| Anomaly::from_code(
            crate::errors::ROOT_STORE_BOUND, "The parent root cache already belongs to a storage domain",
        ))
    }

    /// The root of `db` at `cut`. `None`: no object of `db` is that root.
    pub async fn image(&self, db: &DbRef, cut: &SealedCut) -> Result<Option<ColdImage>> {
        let key = (db.db, *cut);
        if let Some(image) = self.remembered(&key) { return Ok(Some(image)); }
        let read = self.read(db.db, cut).await?;
        if let Some(image) = &read { self.insert(key, image.clone()); }
        Ok(read)
    }

    /// The root that `head`, the head of `db`, stands on. `None`: the log is open, or it ended without a root.
    pub async fn image_of_head(&self, db: &DbRef, head: &Versioned<Head>) -> Result<Option<ColdImage>> {
        if let Some(verifier) = &self.verifier {
            head.value.check_basis(&log_address::log_ref(db), verifier.as_ref()).map_err(log_error)?;
        }
        let Some(cut) = named_cut(&head.value) else { return Ok(None) };
        under_head(db.db, head, cut, self.image(db, cut).await?).map(Some)
    }

    fn remembered(&self, key: &(Uuid, SealedCut)) -> Option<ColdImage> {
        self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).get_mut(key).cloned()
    }

    fn insert(&self, key: (Uuid, SealedCut), image: ColdImage) {
        let basis = image.basis.own_checkpoint().or(image.basis.parent()).map_or(0, |checkpoint| checkpoint.bytes().len());
        let weight = fetch_step::cache_weight(image.root.len(), basis);
        self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).insert(key, image, weight);
    }

    async fn read(&self, db: Uuid, cut: &SealedCut) -> Result<Option<ColdImage>> {
        // Saturation is a refusal, never an unbounded waiter queue.
        let Some(_permit) = self.reads.try_acquire() else { return Err(unavailable("Too many root reads are in flight")) };
        let store = self.objects.get().ok_or_else(|| unavailable("The parent root cache has no store to search yet"))?;
        let clock = store.keys().monotonic().as_ref();
        let mut made = 1;
        loop {
            match bounded(clock, self.read_once(store, db, cut)).await {
                Ok(Ok(image)) => return Ok(image),
                Ok(Err(error)) => {
                    tracing::warn!(code = %error.code.name, "Root read failed");
                    let Some(delay) = read_delay(made, &error) else { return Err(error) };
                    clock.sleep(delay).await;
                }
                Err(_) if reads_again(made, true) => clock.sleep(RETRY_DELAY).await,
                Err(_) => return Err(unavailable("A root read passed its bound")),
            }
            made += 1;
        }
    }

    async fn read_once(&self, store: &UnitStore, db: Uuid, cut: &SealedCut) -> Result<Option<ColdImage>> {
        let image = stored(store, db, cut).await?;
        if let Some(verifier) = &self.verifier
            && let Some(checkpoint) = image.as_ref().and_then(|image| image.basis.own_checkpoint().or(image.basis.parent()))
        {
            checkpoint.verify(verifier.as_ref()).map_err(|error| log_error(Refusal::from(error)))?;
        }
        Ok(image)
    }
}

async fn bounded<T>(clock: &dyn Monotonic, read: impl Future<Output = T>) -> std::result::Result<T, ()> {
    use futures::future::{Either, select};

    match select(std::pin::pin!(read), clock.sleep(READ_BOUND)).await {
        Either::Left((answer, _)) => Ok(answer),
        Either::Right(_) => Err(()),
    }
}

fn unavailable(detail: &'static str) -> Anomaly { Anomaly::from_code(crate::errors::ROOT_FETCH_UNAVAILABLE, detail) }

fn read_delay(made: u32, error: &Anomaly) -> Option<Duration> {
    let again = reads_again(made, error.retry() == Retry::Later);
    let requested = error.retry_after().unwrap_or_default();
    match fetch_step::retry_pause(again, requested.as_nanos(), RETRY_DELAY.as_nanos(), READ_BOUND.as_nanos()) {
        fetch_step::Pause::Stop => None,
        fetch_step::Pause::Minimum => Some(RETRY_DELAY),
        fetch_step::Pause::Requested => Some(requested),
    }
}

impl RootReadBack for ParentRoots {
    fn read_back<'a>(&'a self, db: &'a DbRef, cut: &'a SealedCut) -> BoxFuture<'a, std::result::Result<Option<StoredRoot>, Refusal>> {
        Box::pin(async move { proof(db.db, self.read(db.db, cut).await) })
    }
}

/// The roots a domain's store holds, for a caller that keeps no cache.
pub struct StoredRoots<'a>(pub &'a UnitStore);

impl StoredRoots<'_> {
    /// [`ParentRoots::image`], from the store itself.
    pub async fn image(&self, db: &DbRef, cut: &SealedCut) -> Result<Option<ColdImage>> {
        let read = bounded(self.0.keys().monotonic().as_ref(), stored(self.0, db.db, cut)).await;
        read.unwrap_or_else(|_| Err(unavailable("A root read passed its bound")))
    }

    /// [`ParentRoots::image_of_head`], from the store itself.
    pub async fn image_of_head(&self, db: &DbRef, head: &Versioned<Head>) -> Result<Option<ColdImage>> {
        let Some(cut) = named_cut(&head.value) else { return Ok(None) };
        under_head(db.db, head, cut, self.image(db, cut).await?).map(Some)
    }
}

impl RootReadBack for StoredRoots<'_> {
    fn read_back<'a>(&'a self, db: &'a DbRef, cut: &'a SealedCut) -> BoxFuture<'a, std::result::Result<Option<StoredRoot>, Refusal>> {
        Box::pin(async move { proof(db.db, self.image(db, cut).await) })
    }
}

/// The cut whose root `head` names.
fn named_cut(head: &Head) -> Option<&SealedCut> {
    head.cut().filter(|cut| Checkpoint::names_root(&cut.opaque_root_digest))
}

/// `image`, which was read at the cut of `head`, with the masking frontier that the annex of `head` states.
fn under_head(db: Uuid, head: &Versioned<Head>, cut: &SealedCut, image: Option<ColdImage>) -> Result<ColdImage> {
    let image = match image {
        Some(image) => image,
        None => return Err(rtdb_blob::error::Error::MissingObject(position_prefix(db, cut.through)?.as_str().to_owned()).into()),
    };
    let annex = HeadAnnex::decode(&head.annex).ok_or_else(|| malformed("the annex of its head does not decode"))?;
    image.masked_through(annex.last_masking)
}

async fn stored(store: &UnitStore, db: Uuid, cut: &SealedCut) -> Result<Option<ColdImage>> {
    let keys = object_keys_at(store, db, cut.through).await?;
    select_image(store, db, keys, Some(RootNamed::Cut(cut))).await
}

/// What `read` proves of a checkpoint of `db`. A birth root is the root of another history, or of none.
fn proof(db: Uuid, read: Result<Option<ColdImage>>) -> std::result::Result<Option<StoredRoot>, Refusal> {
    let Some(image) = read.map_err(refusal)? else { return Ok(None) };
    if !fetch_w39_step::confirms(image.basis.own_checkpoint().is_some(), image.is_owned_by(db)) { return Err(Refusal::Corrupted); }
    Ok(Some(StoredRoot { through: image.through, chain: image.chain(), reference: image.root }))
}

fn refusal(error: Anomaly) -> Refusal {
    let damaged = [crate::errors::ROOT_MALFORMED, crate::errors::ROOT_MISMATCH].contains(&error.code);
    // Another build may read it.
    let foreign = [crate::errors::ROOT_FORMAT, crate::errors::FOLD_ENCODER].contains(&error.code);
    match fetch_w39_step::fault(damaged, foreign) {
        Fault::Corrupted => Refusal::Corrupted,
        Fault::Unsupported => Refusal::FormatUnsupported,
        Fault::Unreachable => Refusal::Unreachable,
    }
}

#[cfg(test)]
mod tests {
    use rtdb_log::ProvenRoot;
    use rtdb_log::physical::{DurablePoint, HeadVersion, Lsn, root_digest};

    use super::*;
    use crate::durable_roots::{checkpoint_cut, put_birth_root, tests::births};

    #[test]
    fn the_supplied_clock_bounds_a_stalled_fetch_and_does_not_delay_a_ready_one() {
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

        let runtime = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let effects = runtime.effects();
        let clock = effects.monotonic().as_ref();
        runtime.block_on(async {
            let start = clock.now();
            assert_eq!(bounded(clock, std::future::ready(7)).await, Ok(7));
            assert_eq!(clock.now(), start);
            assert_eq!(bounded(clock, std::future::pending::<()>()).await, Err(()));
            assert!(clock.now().saturating_duration_since(start) >= READ_BOUND);
        });
    }

    async fn refused(roots: &dyn RootReadBack, db: &DbRef, cut: SealedCut) -> Refusal {
        ProvenRoot::read_back(roots, db, cut).await.unwrap_err()
    }

    #[tokio::test]
    async fn a_root_of_another_digest_chain_or_position_is_refused_before_a_confirm() {
        let (db, store, image) = births::stored_root(7).await;
        let cut = image.cut();
        let roots = ParentRoots::cached();
        roots.read_objects(Arc::clone(&store)).unwrap();
        for roots in [&StoredRoots(store.as_ref()) as &dyn RootReadBack, &roots] {
            assert_eq!(*ProvenRoot::read_back(roots, &db, cut).await.unwrap().cut(), cut);
            let mut chain = cut.chain;
            chain[0] ^= 1;
            for wrong in [
                SealedCut { opaque_root_digest: [9; 32], ..cut },
                SealedCut { chain, ..cut },
                SealedCut { through: Lsn(6), ..cut },
                SealedCut { through: Lsn(8), ..cut },
            ] {
                assert!(matches!(refused(roots, &db, wrong).await, Refusal::NotFound), "{wrong:?}");
            }
            let other = DbRef { db: Uuid::from_u128(99), ..db.clone() };
            assert!(matches!(refused(roots, &other, cut).await, Refusal::NotFound));
        }
        assert_eq!(cut, checkpoint_cut(image.basis.own_checkpoint().unwrap()));
    }

    /// A birth root covers no record of its database, so no record goes on its proof.
    #[tokio::test]
    async fn a_birth_root_opens_a_database_and_confirms_no_checkpoint_of_it() {
        let store = rtdb_unit_store::memory::writer();
        let db = births::db_ref(Uuid::from_u128(1));
        let birth = births::empty();
        put_birth_root(store.as_ref(), db.db, &birth, None).await.unwrap();
        let roots = StoredRoots(store.as_ref());
        assert_eq!(roots.image(&db, &birth.cut()).await.unwrap(), Some(birth.clone()));
        assert!(matches!(refused(&roots, &db, birth.cut()).await, Refusal::Corrupted));

        let owner = log_address::log_ref(&db).owner;
        let head = Head::Sealed { cut: birth.cut(), proof: DurablePoint::Empty };
        let head = Versioned { value: head, version: HeadVersion(1), annex: bytes::Bytes::new(), owner };
        assert_eq!(roots.image_of_head(&db, &head).await.unwrap(), Some(birth));
        let other = SealedCut::empty(root_digest(b"other"));
        let head = Versioned { value: Head::Sealed { cut: other, proof: DurablePoint::Empty }, ..head };
        assert!(roots.image_of_head(&db, &head).await.unwrap_err()
            .is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)));
    }

    #[tokio::test]
    async fn a_remembered_image_is_no_proof_once_its_object_is_gone() {
        let (units, db, store, image) = births::retirable_root(7).await;
        let roots = ParentRoots::cached();
        roots.read_objects(Arc::clone(&store)).unwrap();
        assert_eq!(roots.image(&db, &image.cut()).await.unwrap(), Some(image.clone()));
        for key in object_keys_at(store.as_ref(), db.db, image.through).await.unwrap() { units.retire(&key).await.unwrap(); }
        assert_eq!(roots.image(&db, &image.cut()).await.unwrap(), Some(image.clone()));
        assert!(matches!(refused(&roots, &db, image.cut()).await, Refusal::NotFound));
    }

    #[tokio::test]
    async fn a_read_without_a_store_or_a_permit_is_never_an_absent_root() {
        let db = births::db_ref(Uuid::from_u128(1));
        let cut = births::empty().cut();
        assert_eq!(ParentRoots::cached().image(&db, &cut).await.unwrap_err().code, crate::errors::ROOT_FETCH_UNAVAILABLE);
        let full = ParentRoots { reads: Semaphore::new(0), ..ParentRoots::cached() };
        full.read_objects(rtdb_unit_store::memory::writer()).unwrap();
        assert_eq!(full.image(&db, &cut).await.unwrap_err().code, crate::errors::ROOT_FETCH_UNAVAILABLE);
        assert!(full.read_objects(rtdb_unit_store::memory::writer()).is_err());
        full.reads.add_permits(1);
        assert_eq!(full.image(&db, &cut).await.unwrap(), None);
        assert!(full.reads.try_acquire().is_some());
    }

    #[tokio::test]
    async fn the_least_recently_read_image_leaves_a_full_cache() {
        let image = births::empty();
        let weight = fetch_step::cache_weight(image.root.len(), 0);
        let bounded = ParentRoots { cached: Mutex::new(Lru::new(2 * weight)), ..ParentRoots::cached() };
        let key = |db| (Uuid::from_u128(db), image.cut());
        bounded.insert(key(1), image.clone());
        bounded.insert(key(2), image.clone());
        assert!(bounded.remembered(&key(1)).is_some());
        bounded.insert(key(3), image.clone());
        assert_eq!([1, 2, 3].map(|db| bounded.remembered(&key(db)).is_some()), [true, false, true]);
    }
}

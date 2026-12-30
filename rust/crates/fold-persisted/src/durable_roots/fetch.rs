//! The one way from the root that a log names to its object. Passive: a read runs on its caller's task.
//!
//! The log holds the position and the digest of its root and no byte of it, so whoever opens or continues a log reads the
//! object here. The object answers only for both. A decoded image also stands on a basis that agrees with them
//! ([`ColdImage::decode`]).
//!
//! [`RootReadBack`] is stricter. What it gives is the evidence on which a log is trimmed and records are
//! released, so it reads the store each time, and gives a root only where the database cut it itself.

#[path = "fetch_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fetch_step;
#[path = "fetch_w39_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fetch_w39_step;

use std::{
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use rtdb_reclaim_ledger::collection::RootReadBack;
use rtdb_storage_encoding::coord::Lsn;
use rtdb_budget::lru::Lru;
use rtdb_log::DurableRoot;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result, Retry};
use async_lock::Semaphore;
use bijection_effects::Monotonic;
use uuid::Uuid;

use fetch_step::{ReadFailure, bounded_read_step};
use super::root_evidence::reads_again;
use super::{ColdImage, RootCut, RootNamed, malformed, object_keys_at, position_prefix, select_image};

const ROOT_CACHE_BYTES: usize = 64 * 1024 * 1024;
const MAX_READS: usize = 16;
const READ_BOUND: Duration = Duration::from_secs(10);
const RETRY_DELAY: Duration = Duration::from_millis(50);

/// The roots of a node's storage domain. It keeps the images that it read, and never a proof.
pub struct ParentRoots {
    cached: Mutex<Lru<RootCut, ColdImage>>,
    /// The domain's object store, which root objects are read from once it is given.
    objects: OnceLock<Arc<UnitStore>>,
    reads: Semaphore,
}

impl Default for ParentRoots {
    /// Reads the store that [`ParentRoots::read_objects`] gives it.
    fn default() -> Self {
        Self {
            cached: Mutex::new(Lru::new(ROOT_CACHE_BYTES)),
            objects: OnceLock::new(),
            reads: Semaphore::new(MAX_READS),
        }
    }
}

impl ParentRoots {
    /// Bind once before serving. Clones share this store and its remembered roots.
    /// A replacement store must start with its own empty cache, even during an in-flight read.
    pub fn read_objects(&self, store: Arc<UnitStore>) -> Result<()> {
        self.objects.set(store).map_err(|_| Anomaly::from_code(
            crate::errors::ROOT_STORE_BOUND, "The parent root cache already belongs to a storage domain",
        ))
    }

    /// The root at `cut`. `None`: no object of its database is that root.
    pub async fn image(&self, cut: &RootCut) -> Result<Option<ColdImage>> {
        if let Some(image) = self.remembered(cut) { return Ok(Some(image)); }
        let read = self.read(cut).await?;
        if let Some(image) = &read { self.insert(*cut, image.clone()); }
        Ok(read)
    }

    /// The image of the root that the log of `database` goes on from. `None`: the log names no root bytes.
    pub async fn image_of_root(&self, database: Uuid, root: &DurableRoot) -> Result<Option<ColdImage>> {
        let Some(cut) = named_cut(database, root)? else { return Ok(None) };
        required(&cut, self.image(&cut).await?).map(Some)
    }

    fn remembered(&self, key: &RootCut) -> Option<ColdImage> {
        self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).get_mut(key).cloned()
    }

    fn insert(&self, key: RootCut, image: ColdImage) {
        let weight = fetch_step::cache_weight(image.root.len(), size_of::<ColdImage>());
        self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).insert(key, image, weight);
    }

    async fn read(&self, cut: &RootCut) -> Result<Option<ColdImage>> {
        // Saturation is a refusal, never an unbounded waiter queue.
        let Some(_permit) = self.reads.try_acquire() else { return Err(unavailable("Too many root reads are in flight")) };
        let store = self.objects.get().ok_or_else(|| unavailable("The parent root cache has no store to search yet"))?;
        let clock = store.keys().monotonic().as_ref();
        let mut made = 1;
        loop {
            let delay = match bounded_read_step(bounded(clock, stored(store, cut)).await) {
                Ok(image) => return Ok(image),
                Err(failure) => retry_delay(made, failure)?,
            };
            clock.sleep(delay).await;
            made += 1;
        }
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

fn read_error(failure: ReadFailure<Anomaly>) -> Anomaly {
    match failure {
        ReadFailure::Store(error) => error,
        ReadFailure::TimedOut => unavailable("A root read passed its bound"),
    }
}

fn retry_delay(made: u32, failure: ReadFailure<Anomaly>) -> Result<Duration> {
    let delay = match &failure {
        ReadFailure::Store(error) => {
            tracing::warn!(code = %error.code.name, "Root read failed");
            read_delay(made, error)
        }
        ReadFailure::TimedOut => reads_again(made, true).then_some(RETRY_DELAY),
    };
    delay.ok_or_else(|| read_error(failure))
}

fn read_delay(made: u32, error: &Anomaly) -> Option<Duration> {
    let again = reads_again(made, error.retry() == Retry::Later);
    let requested = error.retry_after().unwrap_or_default();
    let pause = fetch_step::retry_pause(again, requested.as_nanos(), RETRY_DELAY.as_nanos(), READ_BOUND.as_nanos());
    fetch_step::pause_duration(pause, RETRY_DELAY, requested)
}

#[async_trait::async_trait]
impl RootReadBack for ParentRoots {
    async fn read_back(&self, db: Uuid, through: Lsn, digest: [u8; 32]) -> Result<Option<bytes::Bytes>> {
        let store = self.objects.get().ok_or_else(|| unavailable("The root store is unbound"))?;
        let _permit = self.reads.try_acquire().ok_or_else(|| unavailable("All root reads are occupied"))?;
        StoredRoots(store.as_ref()).read_back(db, through, digest).await
    }
}

/// The roots a domain's store holds, for a caller that keeps no cache.
pub struct StoredRoots<'a>(pub &'a UnitStore);

impl StoredRoots<'_> {
    /// [`ParentRoots::image`], from the store itself.
    pub async fn image(&self, cut: &RootCut) -> Result<Option<ColdImage>> {
        let read = bounded(self.0.keys().monotonic().as_ref(), stored(self.0, cut)).await;
        bounded_read_step(read).map_err(read_error)
    }

    /// [`ParentRoots::image_of_root`], from the store itself.
    pub async fn image_of_root(&self, database: Uuid, root: &DurableRoot) -> Result<Option<ColdImage>> {
        let Some(cut) = named_cut(database, root)? else { return Ok(None) };
        required(&cut, self.image(&cut).await?).map(Some)
    }
}

#[async_trait::async_trait]
impl RootReadBack for StoredRoots<'_> {
    async fn read_back(&self, db: Uuid, through: Lsn, digest: [u8; 32]) -> Result<Option<bytes::Bytes>> {
        let read = async {
            let keys = object_keys_at(self.0, db, through).await?;
            let Some(image) = select_image(self.0, db, keys, Some(RootNamed::Object(digest))).await? else {
                return Ok(None);
            };
            if !fetch_step::readback_matches(image.through.0, through.0, image.is_owned_by(db)) {
                return Err(malformed("the selected root belongs to another database or position"));
            }
            Ok(Some(image.root))
        };
        bounded_read_step(bounded(self.0.keys().monotonic().as_ref(), read).await).map_err(read_error)
    }
}

/// The cut whose root bytes `root` names. A root of another log is refused.
fn named_cut(database: Uuid, root: &DurableRoot) -> Result<Option<RootCut>> {
    let cut = RootCut::installed(root);
    fetch_step::named_checkpoint(database.as_u128(), cut.database.as_u128(), cut.digest == [0; 32], cut)
        .map_err(|()| malformed("the installed root belongs to another database"))
}

/// A missing named object is a storage error. Masking information belongs to the decoded image.
fn required(cut: &RootCut, image: Option<ColdImage>) -> Result<ColdImage> {
    match image {
        Some(image) => Ok(image),
        None => Err(rtdb_unit_contract::error::Error::MissingObject(position_prefix(cut.database, cut.through)?.as_str().to_owned()).into()),
    }
}

async fn stored(store: &UnitStore, cut: &RootCut) -> Result<Option<ColdImage>> {
    let keys = object_keys_at(store, cut.database, cut.through).await?;
    select_image(store, cut.database, keys, Some(RootNamed::Object(cut.digest))).await
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use rtdb_log::root_digest;

    use super::*;
    use crate::durable_roots::{put_birth_root, tests::births};

    #[test]
    fn only_a_completed_empty_read_reports_an_absent_root() {
        let classify = bounded_read_step::<u8, u8>;
        assert_eq!(classify(Ok(Ok(Some(7)))), Ok(Some(7)));
        assert_eq!(classify(Ok(Ok(None))), Ok(None));
        assert_eq!(classify(Ok(Err(9))), Err(ReadFailure::Store(9)));
        assert_eq!(classify(Err(())), Err(ReadFailure::TimedOut));
    }

    #[test]
    fn root_read_exhaustion_preserves_the_store_error_and_limits_timeouts() {
        assert_eq!(retry_delay(1, ReadFailure::TimedOut).unwrap(), RETRY_DELAY);
        assert_eq!(retry_delay(2, ReadFailure::TimedOut).unwrap_err().code, crate::errors::ROOT_FETCH_UNAVAILABLE);
        let error = malformed("invalid root");
        assert_eq!(retry_delay(2, ReadFailure::Store(error.clone())).unwrap_err(), error);
    }

    #[test]
    fn a_zero_digest_only_omits_a_checkpoint_of_the_requested_database() {
        assert_eq!(fetch_step::named_checkpoint(1, 2, true, 7), Err(()));
        assert_eq!(fetch_step::named_checkpoint(1, 1, true, 7), Ok(None));
        assert_eq!(fetch_step::named_checkpoint(1, 1, false, 7), Ok(Some(7)));
    }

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

    #[tokio::test]
    async fn read_back_requires_the_exact_owner_position_and_digest() {
        let (db, store, image) = births::stored_root(7).await;
        let roots = ParentRoots::default();
        roots.read_objects(Arc::clone(&store)).unwrap();
        let digest = root_digest(&image.root);
        for roots in [&StoredRoots(store.as_ref()) as &dyn RootReadBack, &roots] {
            assert_eq!(roots.read_back(db, image.through, digest).await.unwrap(), Some(image.root.clone()));
            for (id, through, hash) in [(db, Lsn(6), digest), (db, Lsn(8), digest),
                (db, image.through, [9; 32]), (Uuid::from_u128(99), image.through, digest)] {
                assert!(!matches!(roots.read_back(id, through, hash).await, Ok(Some(_))));
            }
        }
    }

    /// A birth root covers no record of its database, so no record goes on its proof.
    #[tokio::test]
    async fn a_birth_root_opens_a_database_and_confirms_no_cut_of_it() {
        let store = rtdb_unit_store::memory::writer();
        let db = Uuid::from_u128(1);
        let birth = births::empty();
        put_birth_root(store.as_ref(), db, &birth, None).await.unwrap();
        let roots = StoredRoots(store.as_ref());
        let named = births::cut_of(db, &birth);
        assert_eq!(roots.image(&named).await.unwrap(), Some(birth.clone()));
        assert!(!matches!(roots.read_back(db, birth.through, birth.digest()).await, Ok(Some(_))));

        let missing = RootCut { digest: root_digest(b"other"), ..named };
        assert_eq!(roots.image(&missing).await.unwrap(), None);
        assert!(required(&missing, None).unwrap_err().has_detail(public::MISSING_OBJECT));
    }

    #[tokio::test]
    async fn a_remembered_image_is_no_proof_once_its_object_is_gone() {
        let (units, db, store, image) = births::retirable_root(7).await;
        let roots = ParentRoots::default();
        roots.read_objects(Arc::clone(&store)).unwrap();
        assert_eq!(roots.image(&births::cut_of(db, &image)).await.unwrap(), Some(image.clone()));
        for key in object_keys_at(store.as_ref(), db, image.through).await.unwrap() { units.retire(&key).await.unwrap(); }
        assert_eq!(roots.image(&births::cut_of(db, &image)).await.unwrap(), Some(image.clone()));
        assert!(!matches!(roots.read_back(db, image.through, image.digest()).await, Ok(Some(_))));
    }

    #[tokio::test]
    async fn a_read_without_a_store_or_a_permit_is_never_an_absent_root() {
        let cut = births::cut_of(Uuid::from_u128(1), &births::empty());
        assert_eq!(ParentRoots::default().image(&cut).await.unwrap_err().code, crate::errors::ROOT_FETCH_UNAVAILABLE);
        let full = ParentRoots { reads: Semaphore::new(0), ..ParentRoots::default() };
        full.read_objects(rtdb_unit_store::memory::writer()).unwrap();
        assert_eq!(full.image(&cut).await.unwrap_err().code, crate::errors::ROOT_FETCH_UNAVAILABLE);
        assert!(full.read_objects(rtdb_unit_store::memory::writer()).is_err());
        full.reads.add_permits(1);
        assert_eq!(full.image(&cut).await.unwrap(), None);
        assert!(full.reads.try_acquire().is_some());
    }

    #[tokio::test]
    async fn the_least_recently_read_image_leaves_a_full_cache() {
        let image = births::empty();
        let weight = fetch_step::cache_weight(image.root.len(), size_of::<ColdImage>());
        let bounded = ParentRoots { cached: Mutex::new(Lru::new(2 * weight)), ..ParentRoots::default() };
        let key = |db| births::cut_of(Uuid::from_u128(db), &image);
        bounded.insert(key(1), image.clone());
        bounded.insert(key(2), image.clone());
        assert!(bounded.remembered(&key(1)).is_some());
        bounded.insert(key(3), image.clone());
        assert_eq!([1, 2, 3].map(|db| bounded.remembered(&key(db)).is_some()), [true, false, true]);
    }
}

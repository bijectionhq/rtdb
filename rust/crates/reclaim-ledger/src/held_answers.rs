//! Immutable custody of the range evidence addressed by a recorded-answer handle.
//!
//! Hosted readers issue only self-contained whole records. No writer can publish a part, a manifest or
//! an adopted copy via a separate path. Purge removes any unrecognised fragment in the scanned scope.
//! Publication uses a payload-free reservation followed by validation and an exact-tag replacement.
//! Every body is a read witness in ephemeral custody (`rtdb_unit_store::unit_name::Custody::Ephemeral`): an instance of
//! Logkeeper's `Lease` (`logkeeper_law::Lease`, Lean `Logkeeper.Lease`) fenced just past its cut. The floor advance ends
//! it (`Lease::expire`), and so does its loss (`Lease::observe` of a decided `Lost`): a crash that drops an unsynced body,
//! a torn body that no longer hashes to its address, or a purge that retired it. An ended witness is never usable
//! (`ended_not_usable`), so its redeemer refuses `InvalidReadWitness`, and the read is retried. That is why a witness is
//! held without a barrier, while the floor that ends it is a durable Settlement fact
//! ([`CollectionRecords::raise_held_answer_floor`]).

use rtdb_unit_store::{ephemeral::{ANSWER_SEAL_BYTES, AnswerHome, WitnessAdmission, WitnessBatch}, unit_store::UnitStore};

use rtdb_blob::{error::Error, key::ObjectKey};
use rtdb_keys::lineage::ObjectNameKey;
use rtdb_index::read_token::{AnswerHandle, AnswerReadToken, TokenPayload};
use rtdb_store::StoredObject;
use rtdb_value::{error::Result, lapse::{Lease, Verdict, WitnessedTime}};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended;
use ended::{Fate, Redemption};
#[path = "held_answers_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_answers_step;
use crate::collection::CollectionRecords;
use rtdb_unit_store::{ephemeral::EphemeralCustody, retirement::ObjectRetirement, scoped_path::ScopedObjectPath};

/// How many ended answers a pass deletes at a time.
const RETIRED_AT_ONCE: usize = 16;

const MAX_HELD_ANSWER_BYTES: usize = 256 * 1024 * 1024;
const MAX_STORED_ANSWER_BYTES: usize = MAX_HELD_ANSWER_BYTES + ANSWER_SEAL_BYTES;

/// How a read witness's lease ended: the floor passed its cut, or its custody lost it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WitnessEnd {
    Lapsed,
    Lost,
}

/// Whether the witness held at cut `position` is usable under `floor`, given whether its body was `found` intact: the
/// lease fenced just past its cut (`Lease::pending_at`), expired at the floor (`Lease::expire`: ended once
/// `position < floor`), ended by its loss (`Lease::observe` of a decided `Lost`), judged at its own cut (`Lease::usable`,
/// which is its end's half there: `usable_pending_iff`). A cut past the lease's fence range is refused, never clamped.
fn witness_usable(position: u64, floor: u64, found: bool) -> bool {
    let Some((at, fence, lower)) = ended::lease_times(position, floor) else { return false };
    let lease = Lease::<WitnessEnd>::pending_at(fence)
        .expire(WitnessedTime::at_least(lower), WitnessEnd::Lapsed);
    let lease = if found { lease } else { lease.observe(Verdict::Decided(WitnessEnd::Lost)) };
    lease.usable(WitnessedTime::at_most(at))
}

/// The cut that a listed name writes before its first slash.
fn listed_cut(name: &str) -> Option<u64> {
    let end = held_answers_step::cut_end(name.as_bytes())?;
    rtdb_value::ordered_hex::parse_u64_hex16(name.get(..end)?)
}

/// A database's read witnesses, in ephemeral custody. It holds no durable write: the floor it is judged at is raised by
/// its durable owner, [`CollectionRecords::raise_held_answer_floor`], and its bodies leave only through an
/// [`ObjectRetirement`] its caller holds.
#[derive(Clone)]
pub struct HeldAnswers {
    custody: EphemeralCustody,
    home: AnswerHome,
}

impl HeldAnswers {
    /// `names` is the object-name key of `database`'s lineage.
    pub fn new(custody: EphemeralCustody, database: Uuid, names: ObjectNameKey) -> Self {
        Self { custody, home: AnswerHome::new(database, names) }
    }

    pub fn prefix(database: Uuid) -> Result<ScopedObjectPath> {
        Ok(AnswerHome::directory(database)?)
    }

    fn directory(&self) -> Result<ObjectKey> {
        Ok(Self::prefix(self.home.database())?.into_key())
    }

    fn key(&self, handle: AnswerHandle) -> Result<ObjectKey> {
        Ok(self.home.key(handle)?)
    }

    pub async fn admit(&self) -> Result<WitnessAdmission> {
        Ok(self.custody.admit(self.home.database()).await?)
    }

    pub async fn reserve(
        &self, admission: WitnessAdmission, handles: std::collections::BTreeSet<AnswerHandle>,
    ) -> Result<WitnessBatch> {
        self.custody.reserve(admission, &self.home, handles).await
    }

    pub async fn hold(&self, admission: &mut WitnessBatch, handle: AnswerHandle, body: Vec<u8>) -> Result<()> {
        if !ended::may_hold(body.len(), MAX_HELD_ANSWER_BYTES, witness_usable(handle.position, admission.floor(), true)) {
            return Err(AnswerReadToken::invalid());
        }
        self.custody.hold(admission, &self.home, handle, body.into()).await
    }

    pub async fn confirm(&self, batch: &WitnessBatch) -> Result<()> {
        self.custody.confirm(batch, self.home.database()).await
    }

    pub async fn get(&self, handle: AnswerHandle) -> Result<bytes::Bytes> {
        let before = self.custody.fence(self.home.database()).await?;
        self.redeem_since(handle, before).await
    }

    /// The first fence can rule out a cut without opening any body. Only a
    /// second fence after the read can authorize returning the observed bytes.
    /// Every caller got the handle from a seal that it opened, so the refusal may name the floor.
    async fn redeem_since(
        &self, handle: AnswerHandle, before: rtdb_unit_store::ephemeral::WitnessFence,
    ) -> Result<bytes::Bytes> {
        let ended = |floor: u64| AnswerReadToken::invalid().with_answer_floor(floor);
        if let Some(floor) = ended::ended_at(handle.position, before.floor) { return Err(ended(floor)); }
        let key = self.key(handle)?;
        let size = stored_size(self.custody.head_fresh(&key).await)?;
        let body = match self.custody.read_exact(&key, size).await {
            Ok(stored) => self.home.open(&key, &stored).and_then(|body| {
                ended::addressed(AnswerHandle::from_body(handle.position, &body) == handle, body)
            }),
            Err(Error::MissingObject(_) | Error::CorruptUnit { .. }) => None,
            Err(error) => return Err(error.into()),
        };
        let fence = self.custody.fence(self.home.database()).await?;
        let usable = witness_usable(handle.position, fence.floor, body.is_some());
        match ended::redeem(handle.position, fence.floor, before.generation, fence.generation, usable, body) {
            Redemption::Ended(floor) => Err(ended(floor)),
            Redemption::Invalid => Err(AnswerReadToken::invalid()),
            Redemption::Return(body) => Ok(body),
        }
    }

    async fn floor(&self) -> Result<u64> {
        Ok(self.custody.fence(self.home.database()).await?.floor)
    }

    pub async fn collect_retired(&self, retirement: &ObjectRetirement) -> Result<usize> {
        if !retirement.covers_custody(&self.custody) { return Err(AnswerReadToken::invalid()); }
        let floor = self.floor().await?;
        if !held_answers_step::ends_any(floor) { return Ok(0); }
        self.retire(retirement, floor, None::<fn(AnswerHandle, &[u8]) -> Result<bool>>).await
    }

    /// Advance before the first page. Every earlier validated writer already has a listed
    /// reservation or a body. Deleting the former also revokes a delayed conditional fill.
    pub async fn purge_matching(
        &self, store: &UnitStore, retirement: &ObjectRetirement, matches: impl Fn(AnswerHandle, &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let matches = ended::authorize_purge(
            self.custody.same_provider(&store.ephemeral_custody()), retirement.covers_custody(&self.custody), matches,
        ).ok_or_else(AnswerReadToken::invalid)?;
        CollectionRecords::new(store).fence_purge(self.home.database()).await?;
        let floor = self.floor().await?;
        self.retire(retirement, floor, Some(matches)).await.map(drop)
    }

    async fn remove(&self, key: &ObjectKey, position: u64, size: u64, matches: &impl Fn(AnswerHandle, &[u8]) -> Result<bool>) -> Result<bool> {
        let Some(size) = ended::read_size(size, MAX_STORED_ANSWER_BYTES) else { return Ok(true) };
        let stored = match self.custody.read_exact(key, size).await {
            Ok(stored) => stored,
            Err(Error::MissingObject(_) | Error::CorruptUnit { .. }) => return Ok(true),
            Err(error) => return Err(error.into()),
        };
        // A digest is only meaningful at the exact name the issuer constructs.
        // Never interpret fragments, aliases, torn bytes or pending markers. None of them opens under its name.
        let Some(body) = self.home.open(key, &stored) else { return Ok(true) };
        let address = AnswerHandle::from_body(position, &body);
        if &self.key(address)? != key { return Ok(true); }
        matches(address, &body)
    }

    /// A page has no cut order. Judge every name, even after a retained answer.
    async fn retirement_keys(
        &self, directory: &ObjectKey, entries: Vec<rtdb_blob::BlobMeta>, floor: u64,
        matches: &Option<impl Fn(AnswerHandle, &[u8]) -> Result<bool>>,
    ) -> Result<Vec<ObjectKey>> {
        let mut old = Vec::new();
        for object in entries {
            let key = object.key;
            let suffix = key.strip_prefix(directory).ok_or_else(AnswerReadToken::invalid)?;
            let position = listed_cut(suffix.as_str());
            match ended::fate(position, floor, matches.as_ref()) {
                Fate::Retire => {}
                Fate::Ask(cut, judge) => if !self.remove(&key, cut, object.size, judge).await? { continue; },
                Fate::Keep => continue,
                // No usable lease maps to a fragment. A floor pass cannot
                // infer its cut, but a full purge retires it unconditionally.
                Fate::Leave => {
                    tracing::warn!(database = %self.home.database(), object = %key, "Leaving an unrecognised held-answer object to the next purge");
                    continue;
                }
            }
            old.push(key);
        }
        Ok(old)
    }

    /// Retire the selected names of each page before requesting its continuation.
    async fn retire(
        &self, retirement: &ObjectRetirement, floor: u64,
        matches: Option<impl Fn(AnswerHandle, &[u8]) -> Result<bool>>,
    ) -> Result<usize> {
        let directory = self.directory()?;
        let mut walk = rtdb_blob::ListingWalk::begin();
        let mut deleted = 0;
        while let Some(after) = walk.asks() {
            let page = self.custody.list_page(&directory, after, 128).await?;
            walk.advance(page.next, Some(&directory))?;
            let old = self.retirement_keys(&directory, page.entries, floor, &matches).await?;
            for keys in old.chunks(RETIRED_AT_ONCE) {
                for retired in futures::future::join_all(keys.iter().map(|key| retirement.retire_lease(&self.custody, key))).await {
                    retired?;
                    deleted += 1;
                }
            }
        }
        Ok(deleted)
    }
}

/// The size to read of a held answer. One that is not there any more is refused like one that has ended.
fn stored_size(head: std::result::Result<StoredObject, Error>) -> Result<usize> {
    let head = match head {
        Ok(head) => head,
        Err(Error::MissingObject(_)) => return Err(AnswerReadToken::invalid()),
        Err(error) => return Err(error.into()),
    };
    ended::read_size(head.size, MAX_STORED_ANSWER_BYTES).ok_or_else(AnswerReadToken::invalid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use rtdb_unit_store::unit_store::UnitStore;

    #[test]
    fn a_positive_lease_verdict_alone_cannot_return_an_answer() {
        assert!(matches!(ended::redeem(7, 7, 2, 2, true, None::<ended::Addressed<Vec<u8>>>), Redemption::Invalid));
        assert!(matches!(ended::redeem(7, 7, 2, 2, true, ended::addressed(false, vec![3, 5])), Redemption::Invalid));
        assert!(matches!(ended::redeem(7, 7, 2, 2, true, ended::addressed(true, vec![3, 5])), Redemption::Return(body) if body == [3, 5]));
        assert!(matches!(ended::redeem(7, 7, 2, 3, true, ended::addressed(true, vec![3, 5])), Redemption::Invalid));
        assert!(matches!(ended::redeem(7, 9, 2, 3, false, None::<ended::Addressed<Vec<u8>>>), Redemption::Ended(9)));
    }

    #[test]
    fn read_size_preserves_the_sealed_limit_and_refuses_larger_lengths() {
        let limit = MAX_STORED_ANSWER_BYTES;
        assert_eq!(ended::read_size(limit as u64, limit), Some(limit));
        assert_eq!(ended::read_size(limit as u64 + 1, limit), None);
        assert_eq!(ended::read_size(u64::MAX, limit), None);
    }

    fn home_of(custody: EphemeralCustody, database: Uuid) -> HeldAnswers {
        HeldAnswers::new(custody, database, rtdb_keys::memory::object_name_key())
    }

    fn answer_store() -> (Arc<UnitStore>, ObjectRetirement) {
        use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
        use rtdb_unit_store::unit_store::PlaintextTier;

        let leaf = MemoryBlobStore::new("held-answer-test");
        let (opened, retirement) = leaf.open_with_retirement(&StorageRoot::root()).unwrap();
        let (store, _) = UnitStore::open_provider(opened, rtdb_keys::memory::boot_clock_keyrings(), PlaintextTier::Off).unwrap();
        (Arc::new(store), ObjectRetirement::new(Arc::new(retirement)))
    }

    #[tokio::test]
    async fn even_an_exactly_addressed_marker_cannot_be_a_body() {
        use rtdb_blob::{BlobStore, memory::MemoryBlobStore};
        use rtdb_unit_store::unit_name::stored_key;

        let leaf = MemoryBlobStore::content_tagged("marker-body");
        let store = rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let home = home_of(store.ephemeral_custody(), Uuid::nil());
        let marker = [b"rtdb.pending-witness\0".as_slice(), &[0; 32]].concat();
        let handle = AnswerHandle::from_body(1, &marker);
        let key = stored_key(&home.key(handle).unwrap()).unwrap();
        leaf.create(&key, marker.clone().into()).await.unwrap();
        let mut batch = home.reserve(home.admit().await.unwrap(), [handle].into()).await.unwrap();
        assert!(home.hold(&mut batch, handle, marker).await.is_err());
        assert!(home.confirm(&batch).await.is_err());
        assert!(home.get(handle).await.is_err());
    }

    #[tokio::test]
    async fn only_the_issuing_database_can_reserve_and_confirm_its_batch() {
        let (store, retirement) = answer_store();
        let home = home_of(store.ephemeral_custody(), Uuid::nil());
        let other = home_of(store.ephemeral_custody(), Uuid::from_u128(1));
        let admission = home.admit().await.unwrap();
        let first = AnswerHandle::from_body(1, b"one");
        let last = AnswerHandle::from_body(2, b"two");
        assert!(other.reserve(admission.clone(), [first].into()).await.is_err());
        assert!(matches!(store.head_fresh(&home.key(first).unwrap()).await, Err(Error::MissingObject(_))));
        let mut batch = home.reserve(admission, [first, last].into()).await.unwrap();
        assert!(home.confirm(&batch).await.is_err());
        let mut rival = home.reserve(home.admit().await.unwrap(), [last].into()).await.unwrap();
        home.hold(&mut rival, last, b"two".to_vec()).await.unwrap();
        home.hold(&mut batch, first, b"one".to_vec()).await.unwrap();
        home.hold(&mut batch, first, b"one".to_vec()).await.unwrap();
        assert!(home.confirm(&batch).await.is_err());
        home.hold(&mut batch, last, b"two".to_vec()).await.unwrap();
        assert!(other.confirm(&batch).await.is_err());
        home.confirm(&batch).await.unwrap();
        home.purge_matching(&store, &retirement, |_, body| Ok(body == b"one")).await.unwrap();
        assert!(home.confirm(&batch).await.is_err());
        assert!(home.get(first).await.is_err());
        assert_eq!(home.get(last).await.unwrap().as_ref(), b"two");
    }

    #[tokio::test]
    async fn fills_do_not_read_the_register_but_redemption_requires_it() {
        use rtdb_blob::{BlobStore, memory::MemoryBlobStore};
        use rtdb_unit_store::{ephemeral::WitnessFence, unit_name::stored_key};

        let leaf = MemoryBlobStore::new("batch-fence");
        let store = rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let db = Uuid::nil();
        let holds = home_of(store.ephemeral_custody(), db);
        let handles = [1, 2].map(|cut| AnswerHandle::from_body(cut, b"body"));
        let mut batch = holds.reserve(holds.admit().await.unwrap(), handles.into()).await.unwrap();
        let key = stored_key(&WitnessFence::key(db).unwrap()).unwrap();
        leaf.create(&key, bytes::Bytes::from_static(b"corrupt")).await.unwrap();
        assert!(holds.floor().await.is_err());
        for handle in handles {
            holds.hold(&mut batch, handle, b"body".to_vec()).await.unwrap();
            assert!(holds.get(handle).await.is_err());
        }
        assert!(holds.confirm(&batch).await.is_err());
    }

    #[tokio::test]
    async fn a_torn_witness_is_lost_and_only_its_mount_can_retire_it() {
        use rtdb_blob::{BlobStore, StorageRoot, memory::MemoryBlobStore};
        use rtdb_unit_store::unit_name::stored_key;

        let leaf = MemoryBlobStore::new("torn-witness");
        let store = rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let (_, deletion) = leaf.open_with_retirement(&StorageRoot::root()).unwrap();
        let retirement = ObjectRetirement::new(Arc::new(deletion));
        let (_, wrong) = leaf.open_with_retirement(&StorageRoot::prefixed(ObjectKey::new("other").unwrap())).unwrap();
        let wrong = ObjectRetirement::new(Arc::new(wrong));
        let holds = home_of(store.ephemeral_custody(), Uuid::nil());
        assert!(holds.collect_retired(&wrong).await.is_err());
        assert!(holds.purge_matching(&store, &wrong, |_, _| Ok(true)).await.is_err());
        let (other, _) = answer_store();
        assert!(holds.purge_matching(&other, &retirement, |_, _| Ok(true)).await.is_err());
        assert_eq!(other.ephemeral_custody().fence(Uuid::nil()).await.unwrap().generation, 0);
        assert_eq!(holds.custody.fence(Uuid::nil()).await.unwrap().generation, 0);
        let handle = AnswerHandle::from_body(1, b"intact");
        let key = holds.key(handle).unwrap();
        leaf.create(&stored_key(&key).unwrap(), bytes::Bytes::from_static(b"torn")).await.unwrap();
        assert!(holds.get(handle).await.unwrap_err().is(&AnswerReadToken::invalid().kind));
        assert!(holds.hold(&mut holds.reserve(holds.admit().await.unwrap(), [handle].into()).await.unwrap(), handle, b"intact".to_vec()).await.is_err());
        assert!(holds.purge_matching(&store, &wrong, |_, _| panic!("judged torn bytes")).await.is_err());
        assert!(store.head_fresh(&key).await.is_ok());
        holds.purge_matching(&store, &retirement, |_, _| panic!("judged torn bytes")).await.unwrap();
        assert!(matches!(store.head_fresh(&key).await, Err(Error::MissingObject(_))));
    }

    #[tokio::test]
    async fn a_noncanonical_alias_cannot_inherit_the_clean_address_decision() {
        use rtdb_blob::{BlobStore, StorageRoot, memory::MemoryBlobStore};
        use rtdb_unit_store::unit_name::stored_key;

        let leaf = MemoryBlobStore::new("held-alias");
        let store = rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let (_, deletion) = leaf.open_with_retirement(&StorageRoot::root()).unwrap();
        let retirement = ObjectRetirement::new(Arc::new(deletion));
        let holds = home_of(store.ephemeral_custody(), Uuid::nil());
        let handle = AnswerHandle::from_body(7, b"clean");
        let key = holds.key(handle).unwrap();
        let alias = ObjectKey::new(key.as_str().replace("/0000000000000007/", "/7/")).unwrap();
        let stored = holds.home.seal(&key, b"clean").unwrap();
        for path in [&key, &alias] {
            leaf.create(&stored_key(path).unwrap(), stored.clone()).await.unwrap();
        }
        holds.purge_matching(&store, &retirement, |address, body| {
            assert_eq!(address, handle);
            assert_eq!(body, b"clean");
            Ok(false)
        }).await.unwrap();
        assert_eq!(holds.get(handle).await.unwrap().as_ref(), b"clean");
        assert!(matches!(holds.custody.head_fresh(&alias).await, Err(Error::MissingObject(_))));
    }

    #[tokio::test]
    async fn a_body_that_was_stored_without_a_key_is_refused_and_leaves_with_the_next_purge() {
        use rtdb_blob::{BlobStore, StorageRoot, memory::MemoryBlobStore};
        use rtdb_unit_store::unit_name::stored_key;

        let leaf = MemoryBlobStore::new("plain-answer");
        let store = rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let (_, deletion) = leaf.open_with_retirement(&StorageRoot::root()).unwrap();
        let retirement = ObjectRetirement::new(Arc::new(deletion));
        let holds = home_of(store.ephemeral_custody(), Uuid::nil());
        let handle = AnswerHandle::from_body(7, b"plain");
        let key = holds.key(handle).unwrap();
        leaf.create(&stored_key(&key).unwrap(), bytes::Bytes::from_static(b"plain")).await.unwrap();
        assert!(holds.get(handle).await.unwrap_err().is(&AnswerReadToken::invalid().kind));
        holds.purge_matching(&store, &retirement, |_, _| panic!("judged a body that does not open")).await.unwrap();
        assert!(matches!(store.head_fresh(&key).await, Err(Error::MissingObject(_))));
    }

    #[tokio::test]
    async fn an_old_read_cannot_repopulate_a_completed_purge() {
        let (objects, retirement) = answer_store();
        let holds = home_of(objects.ephemeral_custody(), Uuid::from_u128(42));
        let old = holds.admit().await.unwrap();
        let address = AnswerHandle::from_body(1, b"matching");
        let mut batch = holds.reserve(old.clone(), [address].into()).await.unwrap();
        holds.hold(&mut batch, address, b"matching".to_vec()).await.unwrap();
        holds.purge_matching(&objects, &retirement, |_, body| Ok(body == b"matching")).await.unwrap();
        assert!(holds.hold(&mut batch, address, b"matching".to_vec()).await.is_err());
        assert!(holds.reserve(old, [address].into()).await.is_err());
        assert!(holds.get(address).await.is_err());
        assert!(matches!(objects.head_fresh(&holds.key(address).unwrap()).await, Err(Error::MissingObject(_))));
        let reopened = home_of(objects.ephemeral_custody(), Uuid::from_u128(42));
        reopened.purge_matching(&objects, &retirement, |_, _| panic!("judged a reservation")).await.unwrap();
        assert!(matches!(objects.head_fresh(&holds.key(address).unwrap()).await, Err(Error::MissingObject(_))));
    }

    #[tokio::test]
    async fn identical_refill_at_the_floor_cannot_finish_a_pre_purge_redemption() {
        let (store, retirement) = answer_store();
        let db = Uuid::from_u128(14);
        let answers = home_of(store.ephemeral_custody(), db);
        let handle = AnswerHandle::from_body(7, b"unchanged");
        CollectionRecords::new(&store).raise_held_answer_floor(db, handle.position).await.unwrap();
        let mut old = answers.reserve(answers.admit().await.unwrap(), [handle].into()).await.unwrap();
        answers.hold(&mut old, handle, b"unchanged".to_vec()).await.unwrap();
        answers.confirm(&old).await.unwrap();
        let before = answers.custody.fence(db).await.unwrap();
        answers.purge_matching(&store, &retirement, |_, _| Ok(true)).await.unwrap();
        assert_eq!(answers.get(handle).await.unwrap_err().code, AnswerReadToken::invalid().code);
        let fresh = home_of(store.ephemeral_custody(), db);
        let mut new = fresh.reserve(fresh.admit().await.unwrap(), [handle].into()).await.unwrap();
        fresh.hold(&mut new, handle, b"unchanged".to_vec()).await.unwrap();
        fresh.confirm(&new).await.unwrap();
        let after = fresh.custody.fence(db).await.unwrap();
        assert_eq!(after.floor, handle.position);
        assert_eq!(after.generation, before.generation + 1);
        assert!(answers.confirm(&old).await.is_err());
        assert_eq!(answers.redeem_since(handle, before).await.unwrap_err().code, AnswerReadToken::invalid().code);
        assert_eq!(fresh.get(handle).await.unwrap().as_ref(), b"unchanged");
        CollectionRecords::new(&store).raise_held_answer_floor(db, handle.position + 1).await.unwrap();
        assert!(fresh.redeem_since(handle, after).await.is_err());
        assert!(fresh.get(handle).await.is_err());
    }

    #[tokio::test]
    async fn successor_sweeps_a_delayed_fill_after_an_interrupted_purge() {
        use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};

        let leaf = MemoryBlobStore::content_tagged("interrupted-purge");
        let mount = || rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let store = mount();
        let (_, deletion) = leaf.open_with_retirement(&StorageRoot::root()).unwrap();
        let retirement = ObjectRetirement::new(Arc::new(deletion));
        let db = Uuid::nil();
        let first = AnswerHandle::from_body(3, b"first");
        let late = AnswerHandle::from_body(4, b"late");
        let pending = AnswerHandle::from_body(5, b"pending");
        let old = home_of(store.ephemeral_custody(), db);
        let mut batch = old.reserve(old.admit().await.unwrap(), [first, late, pending].into()).await.unwrap();
        old.hold(&mut batch, first, b"first".to_vec()).await.unwrap();
        CollectionRecords::new(&store).fence_purge(db).await.unwrap();
        retirement.retire_lease(&old.custody, &old.key(first).unwrap()).await.unwrap();
        old.hold(&mut batch, late, b"late".to_vec()).await.unwrap();
        assert!(old.confirm(&batch).await.is_err());

        let successor = mount();
        let current = home_of(successor.ephemeral_custody(), db);
        assert!(current.get(pending).await.is_err());
        assert_eq!(current.get(late).await.unwrap().as_ref(), b"late");
        current.purge_matching(&successor, &retirement, |_, body| Ok(body == b"late")).await.unwrap();
        assert!(old.hold(&mut batch, pending, b"pending".to_vec()).await.is_err());
        assert!(current.get(late).await.is_err());
        assert!(current.get(first).await.is_err());
    }

    #[tokio::test]
    async fn rotation_before_a_cancelled_walk_excludes_old_holds_and_preserves_a_late_clean_answer() {
        let (store, retirement) = answer_store();
        let db = Uuid::from_u128(17);
        let holds = home_of(store.ephemeral_custody(), db);
        let old = holds.admit().await.unwrap();
        let reached = AnswerHandle::from_body(7, b"reached");
        let mut batch = holds.reserve(old.clone(), [reached].into()).await.unwrap();
        holds.hold(&mut batch, reached, b"reached".to_vec()).await.unwrap();
        CollectionRecords::new(&store).fence_purge(db).await.unwrap();
        assert!(holds.confirm(&batch).await.is_err());
        assert!(holds.reserve(old, [reached].into()).await.is_err());
        let late = holds.admit().await.unwrap();
        let clean = AnswerHandle::from_body(reached.position, b"clean");
        let mut batch = holds.reserve(late.clone(), [clean].into()).await.unwrap();
        holds.hold(&mut batch, clean, b"clean".to_vec()).await.unwrap();
        holds.confirm(&batch).await.unwrap();
        let retry = home_of(store.ephemeral_custody(), db);
        retry.purge_matching(&store, &retirement, |_, body| Ok(body == b"reached")).await.unwrap();
        assert!(retry.get(reached).await.is_err());
        assert_eq!(retry.get(clean).await.unwrap().as_ref(), b"clean");
        assert!(retry.confirm(&batch).await.is_err());
        assert!(retry.reserve(late, [clean].into()).await.is_err());
    }

    /// The witness lease (`Lease::pending_at` past its cut): usable at and above the floor while held, ended by the floor
    /// (`Lease::expire`) and by its loss (`Lease::observe`), never usable once ended (`ended_not_usable`), and refused at a
    /// cut past the fence range rather than clamped.
    #[test]
    fn a_witness_is_usable_only_while_its_lease_is_pending() {
        assert!(witness_usable(5, 5, true));
        assert!(witness_usable(5, 0, true));
        assert!(!witness_usable(4, 5, true), "the floor ends it");
        assert!(!witness_usable(5, 5, false), "its loss ends it");
        assert!(!witness_usable(4, 5, false));
        assert!(!witness_usable(u64::MAX, 0, true));
        assert!(!witness_usable(i64::MAX as u64, 0, true), "no fence past the range");
        let last = i64::MAX as u64 - 1;
        assert!(witness_usable(last, last, true));
        assert!(!witness_usable(last, last + 1, true));
        assert!(!witness_usable(last, u64::MAX, true), "a floor past the range ends every lease");
    }

    #[tokio::test]
    async fn held_answers_survive_reopen_and_retire_by_cut_and_database() {
        let (objects, retirement) = answer_store();
        let db = Uuid::from_u128(42);
        let before = AnswerHandle::from_body(1, b"range-a");
        let retained = AnswerHandle::from_body(2, b"range-b");
        let holds = home_of(objects.ephemeral_custody(), db);
        let other = home_of(objects.ephemeral_custody(), Uuid::from_u128(43));
        let mut admitted = holds.reserve(holds.admit().await.unwrap(), [before, retained].into()).await.unwrap();
        holds.hold(&mut admitted, before, b"range-a".to_vec()).await.unwrap();
        holds.hold(&mut admitted, retained, b"range-b".to_vec()).await.unwrap();
        other.hold(&mut other.reserve(other.admit().await.unwrap(), [before].into()).await.unwrap(), before, b"range-a".to_vec()).await.unwrap();

        let reopened = home_of(objects.ephemeral_custody(), db);
        let before_key = reopened.key(before).unwrap();
        assert_eq!(reopened.get(before).await.unwrap().as_ref(), b"range-a");
        CollectionRecords::new(&objects).raise_held_answer_floor(db, 2).await.unwrap();
        CollectionRecords::new(&objects).raise_held_answer_floor(db, 1).await.unwrap();
        assert!(reopened.get(before).await.unwrap_err().is(&AnswerReadToken::invalid().kind));
        assert!(reopened.reserve(reopened.admit().await.unwrap(), [before].into()).await.unwrap_err().is(&AnswerReadToken::invalid().kind));
        assert!(objects.head_fresh(&before_key).await.is_ok());
        assert_eq!(reopened.collect_retired(&retirement).await.unwrap(), 1);
        assert!(matches!(objects.head_fresh(&before_key).await, Err(Error::MissingObject(_))));
        assert_eq!(reopened.get(retained).await.unwrap().as_ref(), b"range-b");
        reopened.purge_matching(&objects, &retirement, |_, _| Ok(true)).await.unwrap();
        assert!(reopened.get(retained).await.unwrap_err().is(&AnswerReadToken::invalid().kind));
        assert_eq!(other.get(before).await.unwrap().as_ref(), b"range-a");
    }

    #[tokio::test]
    async fn a_delayed_refill_cannot_confirm_after_the_floor_passes_its_first_slot() {
        let (store, _) = answer_store();
        let db = Uuid::nil();
        let home = home_of(store.ephemeral_custody(), db);
        let [old, live] = [4, 5].map(|cut| AnswerHandle::from_body(cut, b"same rows"));
        let mut batch = home.reserve(home.admit().await.unwrap(), [old, live].into()).await.unwrap();
        home.hold(&mut batch, live, b"same rows".to_vec()).await.unwrap();
        assert!(home.confirm(&batch).await.is_err());
        CollectionRecords::new(&store).raise_held_answer_floor(db, 5).await.unwrap();
        home.hold(&mut batch, old, b"same rows".to_vec()).await.unwrap();
        assert!(home.confirm(&batch).await.unwrap_err().is(&AnswerReadToken::invalid().kind));
        assert!(home.get(old).await.unwrap_err().is(&AnswerReadToken::invalid().kind));
        assert_eq!(home.get(live).await.unwrap().as_ref(), b"same rows");
    }

    #[tokio::test]
    async fn family_sweep_includes_the_expired_prefix_and_preserves_floor_equality() {
        let (store, retirement) = answer_store();
        let db = Uuid::nil();
        let holds = home_of(store.ephemeral_custody(), db);
        let mut before = holds.reserve(holds.admit().await.unwrap(), [4, 5].map(|p| AnswerHandle::from_body(p, b"unrelated")).into()).await.unwrap();
        for position in [4, 5] {
            holds.hold(&mut before, AnswerHandle::from_body(position, b"unrelated"), b"unrelated".to_vec()).await.unwrap();
        }
        CollectionRecords::new(&store).raise_held_answer_floor(db, 5).await.unwrap();
        holds.purge_matching(&store, &retirement, |_, _| Ok(false)).await.unwrap();
        let expired = holds.key(AnswerHandle::from_body(4, b"unrelated")).unwrap();
        assert!(matches!(store.head_fresh(&expired).await, Err(Error::MissingObject(_))));
        assert!(holds.get(AnswerHandle::from_body(5, b"unrelated")).await.is_ok());
        assert_eq!(holds.floor().await.unwrap(), 5);
    }

    #[tokio::test]
    async fn a_fragment_without_a_cut_stops_no_floor_pass_and_leaves_with_the_next_purge() {
        use rtdb_blob::{BlobStore, StorageRoot, memory::MemoryBlobStore};
        use rtdb_unit_store::unit_name::stored_key;

        let leaf = MemoryBlobStore::new("held-fragment");
        let store = rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let (_, deletion) = leaf.open_with_retirement(&StorageRoot::root()).unwrap();
        let retirement = ObjectRetirement::new(Arc::new(deletion));
        let db = Uuid::nil();
        let holds = home_of(store.ephemeral_custody(), db);
        let old = AnswerHandle::from_body(4, b"old");
        let mut batch = holds.reserve(holds.admit().await.unwrap(), [old].into()).await.unwrap();
        holds.hold(&mut batch, old, b"old".to_vec()).await.unwrap();
        let fragment = holds.directory().unwrap().join(&ObjectKey::new("fragment/part").unwrap()).unwrap();
        leaf.create(&stored_key(&fragment).unwrap(), bytes::Bytes::from_static(b"part")).await.unwrap();

        CollectionRecords::new(&store).raise_held_answer_floor(db, 5).await.unwrap();
        assert_eq!(holds.collect_retired(&retirement).await.unwrap(), 1);
        assert!(matches!(store.head_fresh(&holds.key(old).unwrap()).await, Err(Error::MissingObject(_))));
        assert!(store.head_fresh(&fragment).await.is_ok());
        holds.purge_matching(&store, &retirement, |_, _| panic!("judged a fragment")).await.unwrap();
        assert!(matches!(store.head_fresh(&fragment).await, Err(Error::MissingObject(_))));
    }

    #[tokio::test]
    async fn purge_covers_later_pages_and_orphans_without_a_manifest() {
        let (objects, retirement) = answer_store();
        let home = home_of(objects.ephemeral_custody(), Uuid::from_u128(1));
        let owner = home_of(objects.ephemeral_custody(), Uuid::from_u128(2));
        for holds in [&home, &owner] {
            for position in 0..130 {
                let body = if position == 129 { b"keep".as_slice() } else { b"rtdb.held-set/part\x01orphan" };
                let handle = AnswerHandle::from_body(position, body);
                let mut admission = holds.reserve(holds.admit().await.unwrap(), [handle].into()).await.unwrap();
                holds.hold(&mut admission, handle, body.to_vec()).await.unwrap();
            }
            holds.purge_matching(&objects, &retirement, |_, body| Ok(body != b"keep")).await.unwrap();
            let remaining = objects.list(Some(&holds.directory().unwrap())).await.unwrap();
            assert_eq!(remaining.len(), 1);
            assert_eq!(remaining[0].key, holds.key(AnswerHandle::from_body(129, b"keep")).unwrap());
        }
    }

    #[tokio::test]
    async fn a_live_answer_cannot_hide_an_older_cut_later_in_the_listing() {
        let (objects, _) = answer_store();
        let holds = home_of(objects.ephemeral_custody(), Uuid::from_u128(1));
        let directory = holds.directory().unwrap();
        for position in [4, 5, 6] {
            let handle = AnswerHandle::from_body(position, b"rows");
            let mut batch = holds.reserve(holds.admit().await.unwrap(), [handle].into()).await.unwrap();
            holds.hold(&mut batch, handle, b"rows".to_vec()).await.unwrap();
        }
        let mut page = holds.custody.list_page(&directory, None, 128).await.unwrap();
        page.entries.sort_by(|a, b| b.key.cmp(&a.key));
        let floor_only = None::<fn(AnswerHandle, &[u8]) -> Result<bool>>;
        let old = holds.retirement_keys(&directory, page.entries, 5, &floor_only).await.unwrap();
        assert_eq!(old, vec![holds.key(AnswerHandle::from_body(4, b"rows")).unwrap()]);
    }

    #[tokio::test]
    async fn a_floor_pass_ends_every_answer_below_the_floor_and_leaves_the_rest() {
        let (objects, retirement) = answer_store();
        let holds = home_of(objects.ephemeral_custody(), Uuid::from_u128(1));
        for position in 0..400 {
            let handle = AnswerHandle::from_body(position, b"rows");
            let mut batch = holds.reserve(holds.admit().await.unwrap(), [handle].into()).await.unwrap();
            holds.hold(&mut batch, handle, b"rows".to_vec()).await.unwrap();
        }
        // In key order every cut lies below the next one, also where its number has more digits.
        let names: Vec<_> = (0..400).map(|at| holds.key(AnswerHandle::from_body(at, b"rows")).unwrap()).collect();
        assert!(names.is_sorted());

        CollectionRecords::new(&objects).raise_held_answer_floor(Uuid::from_u128(1), 200).await.unwrap();
        assert_eq!(holds.collect_retired(&retirement).await.unwrap(), 200);
        let left: Vec<_> = objects.list(Some(&holds.directory().unwrap())).await.unwrap().into_iter().map(|entry| entry.key).collect();
        assert_eq!(left, names[200..]);
        assert_eq!(holds.collect_retired(&retirement).await.unwrap(), 0, "a repeat finds nothing to end");
    }

    #[tokio::test]
    async fn a_read_at_an_ended_cut_is_told_to_read_at_a_newer_one() {
        let (objects, _) = answer_store();
        let db = Uuid::from_u128(1);
        let holds = home_of(objects.ephemeral_custody(), db);
        CollectionRecords::new(&objects).raise_held_answer_floor(db, 5).await.unwrap();
        let reserve = async |position| holds.reserve(holds.admit().await.unwrap(), [AnswerHandle::from_body(position, b"rows")].into()).await;
        let refused = reserve(4).await.unwrap_err();
        assert!(refused.is(&AnswerReadToken::invalid().kind));
        assert!(refused.message.as_ref().is_some_and(|said| said.contains("newer cut")), "{refused:?}");
        assert!(reserve(5).await.is_ok());
    }
}

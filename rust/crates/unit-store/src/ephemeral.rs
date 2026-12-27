//! Ephemeral custody: the lease space's one writer.
//!
//! A record is in one of two custodies ([`Custody`]), and its family decides which. A durable record is a Settlement fact
//! and is written through [`UnitStore`]'s barrier-synced writes; a record in ephemeral custody is a Lease's holding and is
//! written here, with no barrier. [`EphemeralCustody`] names no durable write: it holds the provider's lease space and
//! reads, and nothing else, so a holder of it alone (a read, its witness custody) cannot reach a barrier-synced write.
//!
//! ```compile_fail
//! use bytes::Bytes;
//! use rtdb_blob::ObjectKey;
//! use rtdb_unit_store::ephemeral::EphemeralCustody;
//!
//! // A read's witness custody cannot publish a durable record: there is no barrier-synced write to name.
//! async fn barrier_in_a_read(custody: &EphemeralCustody, key: &ObjectKey) {
//!     let _ = custody.put(key, Bytes::from_static(b"root")).await;
//! }
//! ```
//!
//! ```compile_fail
//! use rtdb_unit_store::ephemeral::EphemeralCustody;
//! use rtdb_unit_store::unit_store::UnitStore;
//!
//! // Nor can it be turned back into the store it came from.
//! fn durable_from_ephemeral(custody: EphemeralCustody) -> UnitStore { custody.into() }
//! ```
//!
//! [`Custody`]: crate::unit_name::Custody
//! [`UnitStore`]: crate::unit_store::UnitStore

use std::{collections::{BTreeMap, BTreeSet}, convert::Infallible, fmt::Write as _, sync::{Arc, Weak}};
use rtdb_keys::lineage::ObjectNameKey;
use rtdb_seal::{Binding, KeyMaterial, KeySource, NonceMode, Record};
use sha2::{Digest as _, Sha256};
use rtdb_index::read_token::{AnswerHandle, AnswerReadToken, TokenPayload};
use uuid::Uuid;

use bytes::Bytes;
use rtdb_blob::{CreateOutcome, FamilySpace, ReplaceOutcome, ListContinuation, ListPage, ReadContextSource, error::Error, error::Result, key::ObjectKey};
use rtdb_store::{ObjectRead, StoredObject};

use crate::scoped_path::ScopedObjectPath;
use crate::unit_name::{Custody, KeyFamily};
use crate::unit_store::ProviderBackend;
use rtdb_effects::plan::{drive, lent};
use rtdb_value::{codec::{image, read_image}, error::Anomaly};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ephemeral_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ephemeral_w35_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fence_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hold_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reserve_run;
mod stored;

use ephemeral_step::Space;
use fence_step::Changed;
pub use fence_step::{WitnessChange, WitnessFence};

/// The holder of records in ephemeral custody (read witnesses) on one provider, and a reader of what they are judged by.
///
/// It is made only by [`crate::unit_store::UnitStore::ephemeral_custody`]. Its write, [`Self::hold`], admits only a key of
/// [`Custody::Ephemeral`]; its reads admit a lease and a durable register (the floor a lease is judged at), never a unit.
#[derive(Clone)]
pub struct EphemeralCustody {
    inner: Arc<ProviderBackend>,
    read_ctx: ReadContextSource,
    entropy: Arc<dyn logkeeper_effects::Entropy>,
}

const WITNESS_FENCE: &[u8] = rtdb_value::format_tag::named(b"rtdb/witness-fence/v1\0");

impl WitnessFence {
    pub fn key(database: Uuid) -> Result<ObjectKey> {
        Ok(crate::collection_kind::CollectionKind::HeldAnswerFloor.of(database)?.into_key())
    }

    pub fn decode(key: &ObjectKey, bytes: Option<&[u8]>) -> Result<Self> {
        let Some(bytes) = bytes else { return Ok(Self::default()) };
        let stored::Fence { floor, generation } = rtdb_value::format_tag::body(WITNESS_FENCE, bytes)
            .and_then(|body| read_image(body).ok())
            .ok_or_else(|| Error::CorruptUnit { key: key.to_string(), reason: "invalid witness fence".into() })?;
        Ok(Self { floor, generation })
    }

    pub fn encode(self) -> Bytes {
        [WITNESS_FENCE, &image(&stored::Fence { floor: self.floor, generation: self.generation })].concat().into()
    }
}

impl crate::unit_store::UnitStore {
    pub async fn change_witness_fence(&self, database: Uuid, change: WitnessChange) -> Result<()> {
        let key = WitnessFence::key(database)?;
        let mut backoff = self.cas_backoff();
        loop {
            backoff.wait().await;
            let observed = self.get_tagged(&key).await?;
            let fence = WitnessFence::decode(&key, observed.as_ref().map(|(bytes, _)| bytes.as_ref()))?;
            let next = match fence.changed(change) {
                Changed::Stands => return Ok(()),
                Changed::Write(next) => next,
                Changed::Exhausted => return Err(Error::ConflictingObject(key.to_string())),
            };
            if self.swap_witness_fence(&key, observed.as_ref().map(|(_, tag)| tag), next).await? { return Ok(()); }
        }
    }

    /// Writes `next` where the register still holds what was read under `tag`, or still holds nothing. `false` where it changed.
    async fn swap_witness_fence(&self, key: &ObjectKey, tag: Option<&rtdb_blob::Tag>, next: WitnessFence) -> Result<bool> {
        Ok(match tag {
            None => matches!(self.admission_mount().create(key, next.encode()).await?, CreateOutcome::Created(_)),
            Some(tag) => matches!(self.admission_mount().replace(key, tag, next.encode()).await?, ReplaceOutcome::Replaced(_)),
        })
    }
}

/// Captured before opening the read's masks. A different mount cannot borrow this admission.
#[derive(Clone, Debug)]
pub struct WitnessAdmission {
    provider: Weak<ProviderBackend>,
    database: Uuid,
    fence: WitnessFence,
}

/// Exact reservation tags authorized together against one post-reservation fence.
/// Retirement revokes outstanding fills by removing their tags.
#[derive(Debug)]
pub struct WitnessBatch {
    admission: WitnessAdmission,
    slots: BTreeMap<AnswerHandle, WitnessSlot>,
}

#[derive(Debug)]
enum WitnessSlot {
    Reserved(rtdb_blob::Tag),
    Compare,
    Held,
}

impl WitnessBatch {
    pub fn floor(&self) -> u64 { self.admission.fence.floor }
}

/// The key of the bodies of a lineage's held answers.
struct HeldAnswerKey;

impl KeySource for HeldAnswerKey {
    const DOMAIN: &'static str = "rtdb/held-answer/body/v1";
}

/// How much longer a stored answer is than its body.
pub const ANSWER_SEAL_BYTES: usize = match Record::sealed_size(false, 0) { Some(bytes) => bytes, None => 0 };

/// Where the held answers of one database are kept, and the lineage key that names and seals them.
///
/// A body names the units and the places of the rows that the answer read, so it is stored under a key of the lineage. The
/// same body at the same address gives the same bytes, because a second reader compares what it finds with what it would
/// store. A body that does not open is no answer, also one that an earlier build stored without a key.
///
/// The digest of an answer's body is no part of its object's name. A lister of the bucket could compare it with the digest
/// of a guessed answer until the lease ends, without a read of the body.
#[derive(Clone, Debug)]
pub struct AnswerHome {
    database: Uuid,
    names: ObjectNameKey,
}

impl AnswerHome {
    pub fn new(database: Uuid, names: ObjectNameKey) -> Self { Self { database, names } }

    pub fn database(&self) -> Uuid { self.database }

    /// Every answer held for `database`.
    pub fn directory(database: Uuid) -> Result<ScopedObjectPath> { ScopedObjectPath::new("held-answers", database) }

    /// The object that holds the answer of `handle`. Its cut stays readable, because a floor retires by cut. No body without a
    /// key stands under such a name.
    pub fn key(&self, handle: AnswerHandle) -> Result<ObjectKey> {
        let mut name = format!("{:016x}/", handle.position);
        let address = Sha256::new_with_prefix(b"rtdb/held-answer/sealed-name/v1\0").chain_update(handle.digest).finalize().into();
        for byte in self.names.name(&address) {
            write!(&mut name, "{byte:02x}").map_err(|error| Error::Unsent(error.to_string()))?;
        }
        Self::directory(self.database)?.object(name)
    }

    fn body_key(&self) -> KeyMaterial<HeldAnswerKey> {
        KeyMaterial::new(self.names.name(&Sha256::digest(b"rtdb/held-answer/body-key/v1\0").into()))
    }

    fn binding(key: &ObjectKey) -> Binding { Binding::new("rtdb/held-answer").with_str(key.as_str()) }

    /// The bytes stored under `key` for the answer `body`.
    pub fn seal(&self, key: &ObjectKey, body: &[u8]) -> rtdb_value::error::Result<Bytes> {
        Ok(Record::seal(&self.body_key(), &Self::binding(key), NonceMode::Derived, body)?.into_bytes())
    }

    /// The answer that the bytes `sealed` under `key` hold, if they are one.
    pub fn open(&self, key: &ObjectKey, sealed: &[u8]) -> Option<Bytes> {
        let body = Record::open_bytes(&self.body_key(), &Self::binding(key), sealed).ok()?;
        Some(Bytes::copy_from_slice(&body))
    }
}

/// The refusal of a read that asks for a recorded answer at a cut whose answers have ended. The same read is refused for good.
fn passed_cut() -> Anomaly {
    Anomaly::from_code(AnswerReadToken::invalid().code,
        "No answer can be recorded at this cut any more: read at a newer cut, or without `record_answers`")
}

/// Refuses handles of which one names no cut, or a cut below `floor`, whose answers have ended.
fn require_recordable(floor: u64, handles: &BTreeSet<AnswerHandle>) -> rtdb_value::error::Result<()> {
    if handles.iter().any(|handle| !ephemeral_w35_step::names_cut(handle.position)) { return Err(AnswerReadToken::invalid()); }
    if handles.iter().any(|handle| ephemeral_w35_step::has_ended(handle.position, floor)) {
        return Err(passed_cut().with_answer_floor(floor));
    }
    Ok(())
}

/// What a comparison learns where the lease does not hold the very answer.
fn told_unlike(read: Result<Bytes>) -> hold_run::Told<Error> {
    match read {
        Ok(_) | Err(Error::MissingObject(_) | Error::CorruptUnit { .. }) => hold_run::Told::Other,
        Err(error) => hold_run::Told::Failed(error),
    }
}

/// What a reader is told where its run ended without a fence.
fn ended_read(refusal: reserve_run::Refusal<Anomaly>) -> Anomaly {
    match refusal {
        reserve_run::Refusal::Ended | reserve_run::Refusal::Stray => AnswerReadToken::invalid(),
        reserve_run::Refusal::Failed(error) => error,
    }
}

fn space_of(space: FamilySpace) -> Space {
    match space {
        FamilySpace::Unit => Space::Unit,
        FamilySpace::Immutable => Space::Immutable,
        FamilySpace::Register => Space::Register,
        FamilySpace::Lease => Space::Lease,
    }
}

impl EphemeralCustody {
    pub(crate) fn new(
        inner: Arc<ProviderBackend>, read_ctx: ReadContextSource, entropy: Arc<dyn logkeeper_effects::Entropy>,
    ) -> Self { Self { inner, read_ctx, entropy } }

    pub(crate) fn covered_by(&self, retirement: &rtdb_blob::RetirementHandle) -> bool {
        retirement.covers_leases(&self.inner.leases)
    }

    pub fn same_provider(&self, other: &Self) -> bool { Arc::ptr_eq(&self.inner, &other.inner) }

    pub async fn fence(&self, database: Uuid) -> Result<WitnessFence> {
        let key = WitnessFence::key(database)?;
        WitnessFence::decode(&key, self.read_register(&key).await?.as_deref())
    }

    pub async fn admit(&self, database: Uuid) -> Result<WitnessAdmission> {
        let fence = self.fence(database).await?;
        Ok(WitnessAdmission { provider: Arc::downgrade(&self.inner), database, fence })
    }

    /// The lease `key` names, refusing any key in durable custody.
    fn lease(key: &ObjectKey) -> Result<()> {
        match KeyFamily::of(key)?.custody() {
            Custody::Ephemeral => Ok(()),
            Custody::Durable => Err(Error::InvalidKey(key.to_string())),
        }
    }

    /// Announce every key before checking the generation, so even a purge on
    /// another mount must see or revoke every authorized conditional fill.
    pub async fn reserve(
        &self, admission: WitnessAdmission, home: &AnswerHome, handles: BTreeSet<AnswerHandle>,
    ) -> rtdb_value::error::Result<WitnessBatch> {
        let database = home.database;
        if admission.database != database || !admission.provider.ptr_eq(&Arc::downgrade(&self.inner)) {
            return Err(AnswerReadToken::invalid());
        }
        require_recordable(admission.fence.floor, &handles)?;
        let minimum = handles.iter().map(|handle| handle.position).min().ok_or_else(AnswerReadToken::invalid)?;
        let wanted = reserve_run::Wanted { admitted: admission.fence, minimum, total: handles.len() };
        let handles = &handles.into_iter().collect::<Vec<_>>();
        let sampled = &admission;
        let port = |(ask, mut slots): (reserve_run::Ask, BTreeMap<AnswerHandle, WitnessSlot>)| async move {
            let told = self.reservation_act(sampled, home, handles, &mut slots, ask).await;
            Ok::<_, Infallible>((told.unwrap_or_else(reserve_run::Told::Failed), slots))
        };
        let Ok((end, slots)) = drive(lent(reserve_run::begin(wanted), BTreeMap::new()), port).await;
        let fence = end.map_err(ended_read)?;
        Ok(WitnessBatch { admission: WitnessAdmission { fence, ..admission }, slots })
    }

    /// Carries out one act of a reservation.
    async fn reservation_act(
        &self, admission: &WitnessAdmission, home: &AnswerHome, handles: &[AnswerHandle],
        slots: &mut BTreeMap<AnswerHandle, WitnessSlot>, ask: reserve_run::Ask,
    ) -> rtdb_value::error::Result<reserve_run::Told<Anomaly>> {
        let index = match ask {
            reserve_run::Ask::Look | reserve_run::Ask::LookAgain =>
                return Ok(reserve_run::Told::Fence(self.fence(admission.database).await?)),
            reserve_run::Ask::Announce(index) => index,
        };
        let handle = *handles.get(index).ok_or_else(AnswerReadToken::invalid)?;
        let key = home.key(handle)?;
        let mut nonce = [0; 32];
        let (generation, random) = nonce.split_at_mut(8);
        generation.copy_from_slice(&admission.fence.generation.to_be_bytes());
        self.entropy.fill_bytes(random).map_err(rtdb_effects::entropy_failed)?;
        let slot = match self.inner.leases.reserve(&key, nonce).await? {
            CreateOutcome::Created(tag) => WitnessSlot::Reserved(tag),
            CreateOutcome::Occupied => self.inner.leases.resume(&key, nonce, &self.read_ctx.current()).await?
                .map_or(WitnessSlot::Compare, WitnessSlot::Reserved),
        };
        slots.insert(handle, slot);
        Ok(reserve_run::Told::Announced)
    }

    /// Acknowledge the complete batch only while all of its leases are live.
    pub async fn confirm(&self, batch: &WitnessBatch, database: Uuid) -> rtdb_value::error::Result<()> {
        if batch.admission.database != database || !batch.admission.provider.ptr_eq(&Arc::downgrade(&self.inner)) {
            return Err(AnswerReadToken::invalid());
        }
        let minimum = batch.slots.keys().map(|handle| handle.position).min().ok_or_else(AnswerReadToken::invalid)?;
        let held = batch.slots.values().filter(|slot| matches!(slot, WitnessSlot::Held)).count();
        let port = |ask: reserve_run::Ask| async move {
            Ok::<_, Infallible>(match ask {
                reserve_run::Ask::Look | reserve_run::Ask::LookAgain => match self.fence(database).await {
                    Ok(fence) => reserve_run::Told::Fence(fence),
                    Err(error) => reserve_run::Told::Failed(Anomaly::from(error)),
                },
                // A confirmation has nothing to announce.
                reserve_run::Ask::Announce(_) => reserve_run::Told::Failed(AnswerReadToken::invalid()),
            })
        };
        let Ok(end) = drive(reserve_run::confirm(batch.admission.fence, minimum, held, batch.slots.len()), port).await;
        end.map(drop).map_err(ended_read)
    }

    pub async fn hold(
        &self, batch: &mut WitnessBatch, home: &AnswerHome, handle: AnswerHandle, bytes: Bytes,
    ) -> rtdb_value::error::Result<()> {
        let database = home.database;
        if batch.admission.database != database || !batch.admission.provider.ptr_eq(&Arc::downgrade(&self.inner))
            || rtdb_blob::spaces::LeaseSpace::is_pending(&bytes)
            || AnswerHandle::from_body(handle.position, &bytes) != handle
        {
            return Err(AnswerReadToken::invalid());
        }
        let key = home.key(handle)?;
        let sealed = home.seal(&key, &bytes)?;
        let slot = batch.slots.get_mut(&handle).ok_or_else(AnswerReadToken::invalid)?;
        // Spend the tag before sending. Cancellation or an unknown outcome leaves
        // only exact readback, never a second conditional send from this slot.
        let tag = match std::mem::replace(slot, WitnessSlot::Compare) {
            WitnessSlot::Reserved(tag) => Some(tag),
            WitnessSlot::Compare | WitnessSlot::Held => None,
        };
        self.hold_in(slot, tag, &key, &sealed).await
    }

    /// Stores `answer` under `name` with the `tag` that `slot` gave up, or finds that it stands there. Then `slot` holds it.
    async fn hold_in(
        &self, slot: &mut WitnessSlot, tag: Option<rtdb_blob::Tag>, name: &ObjectKey, answer: &Bytes,
    ) -> rtdb_value::error::Result<()> {
        let port = |ask: hold_run::Ask<rtdb_blob::Tag>| async move {
            Ok::<_, Infallible>(match ask {
                hold_run::Ask::Fill(tag) => match self.inner.leases.fill(name, &tag, answer.clone()).await {
                    Ok(ReplaceOutcome::Replaced(_)) => hold_run::Told::Filled,
                    Ok(ReplaceOutcome::Conflict) => hold_run::Told::Changed,
                    Err(error) => hold_run::Told::Failed(error),
                },
                hold_run::Ask::Compare => match self.read_exact(name, answer.len()).await {
                    Ok(found) if found == *answer => hold_run::Told::Same,
                    unlike => told_unlike(unlike),
                },
            })
        };
        let Ok(end) = drive(hold_run::begin(tag), port).await;
        end.map_err(|refusal| match refusal {
            hold_run::Refusal::Lost | hold_run::Refusal::Stray => AnswerReadToken::invalid(),
            hold_run::Refusal::Failed(error) => error.into(),
        })?;
        *slot = WitnessSlot::Held;
        Ok(())
    }

    /// The lease `key`'s current size, or `Error::MissingObject` once it is lost or retired.
    pub async fn head_fresh(&self, key: &ObjectKey) -> Result<StoredObject> {
        Self::lease(key)?;
        self.inner.head_fresh(key, &self.read_ctx.current()).await
    }

    /// The lease `key`'s bytes, exactly `length` of them.
    pub async fn read_exact(&self, key: &ObjectKey, length: usize) -> Result<Bytes> {
        Self::lease(key)?;
        self.inner.read_object(key, ObjectRead::FreshExact(length), &self.read_ctx.current()).await
    }

    /// One unordered page of the leases under `directory`.
    pub async fn list_page(&self, directory: &ObjectKey, after: Option<&ListContinuation>, limit: usize) -> Result<ListPage> {
        if !ephemeral_step::lists_leases(KeyFamily::directory_space(directory).map(space_of)) {
            return Err(Error::InvalidKey(directory.to_string()));
        }
        self.inner.list_page(directory, after, limit, &self.read_ctx.current()).await
    }

    /// The bytes of the durable register `key`, read and never written: the Settlement fact a lease is judged at (its
    /// floor).
    pub async fn read_register(&self, key: &ObjectKey) -> Result<Option<Bytes>> {
        #[cfg(test)]
        tests::REGISTER_READS.set(tests::REGISTER_READS.get() + 1);
        if !ephemeral_step::reads_register(space_of(KeyFamily::of(key)?.space())) {
            return Err(Error::InvalidKey(key.to_string()));
        }
        Ok(self.inner.get_tagged(key, &self.read_ctx.current()).await?.map(|(bytes, _)| bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        pub(super) static REGISTER_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    #[test]
    fn a_witness_fence_of_another_version_is_refused() {
        let key = WitnessFence::key(Uuid::nil()).unwrap();
        let fence = WitnessFence { floor: 7, generation: 2 };
        let current = fence.encode();
        assert_eq!(WitnessFence::decode(&key, Some(&current)).unwrap(), fence);
        let untagged = &current[WITNESS_FENCE.len()..];
        assert_eq!(untagged, [0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 2]);
        for other in [untagged.to_vec(), [b"rtdb/witness-fence/v2\0".as_slice(), untagged].concat()] {
            assert!(matches!(WitnessFence::decode(&key, Some(&other)), Err(Error::CorruptUnit { .. })));
        }
    }

    fn home(database: Uuid) -> AnswerHome { AnswerHome::new(database, rtdb_keys::memory::object_name_key()) }

    #[test]
    fn a_held_answer_is_not_named_by_the_digest_of_its_body() {
        let handle = AnswerHandle::from_body(7, b"a guessed answer");
        let digest = handle.digest.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        let under = |secret: [u8; 32]| AnswerHome::new(Uuid::nil(), ObjectNameKey::derive(&secret).unwrap()).key(handle).unwrap();
        assert!(!under([1; 32]).as_str().contains(&digest));
        assert_ne!(under([1; 32]), under([2; 32]), "only the lineage secret gives the name");
        assert_eq!(under([1; 32]), under([1; 32]));
    }

    #[tokio::test]
    async fn ephemeral_custody_holds_only_leases_and_the_durable_store_refuses_them() {
        let store = crate::memory::units();
        let custody = store.ephemeral_custody();
        let db = Uuid::nil();
        let lease = AnswerHandle::from_body(1, b"witness");
        let key = home(db).key(lease).unwrap();
        let admission = custody.admit(db).await.unwrap();
        let bytes = Bytes::from_static(b"witness");
        let before = REGISTER_READS.get();
        let other = AnswerHandle::from_body(2, b"witness");
        let mut admission = custody.reserve(admission, &home(db), BTreeSet::from([lease, other])).await.unwrap();
        assert_eq!(REGISTER_READS.get(), before + 2);
        custody.hold(&mut admission, &home(db), other, bytes.clone()).await.unwrap();
        custody.hold(&mut admission, &home(db), lease, bytes.clone()).await.unwrap();
        custody.hold(&mut admission, &home(db), lease, bytes.clone()).await.unwrap();
        assert_eq!(REGISTER_READS.get(), before + 2);
        custody.confirm(&admission, db).await.unwrap();
        assert_eq!(REGISTER_READS.get(), before + 3);
        let stored = custody.read_exact(&key, bytes.len() + ANSWER_SEAL_BYTES).await.unwrap();
        assert!(!stored.windows(bytes.len()).any(|window| window == bytes), "the body is stored under a key");
        assert_eq!(home(db).open(&key, &stored).unwrap(), bytes);
        assert!(home(db).open(&home(db).key(other).unwrap(), &stored).is_none(), "and opens at its own address alone");
        assert!(home(db).open(&key, &bytes).is_none(), "a body without a key is no answer");
        assert!(custody.hold(&mut admission, &home(Uuid::from_u128(1)), lease, bytes.clone()).await.is_err());
        assert!(crate::memory::units().ephemeral_custody().hold(&mut admission, &home(db), lease, bytes.clone()).await.is_err());
        assert!(matches!(store.put(&key, bytes).await, Err(Error::InvalidKey(_))));
        assert!(matches!(custody.read_register(&key).await, Err(Error::InvalidKey(_))));
    }

    #[tokio::test]
    async fn revoked_sends_cannot_fill_a_recreated_content_tagged_key() {
        use rtdb_blob::{ReplaceOutcome, StorageRoot, memory::MemoryBlobStore};
        use crate::retirement::ObjectRetirement;

        let leaf = MemoryBlobStore::content_tagged("witness-race");
        let store = crate::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let (_, deletion) = leaf.open_with_retirement(&StorageRoot::root()).unwrap();
        let retirement = ObjectRetirement::new(Arc::new(deletion));
        let db = Uuid::nil();
        let custody = store.ephemeral_custody();
        let bytes = Bytes::from_static(b"delayed");
        let handle = AnswerHandle::from_body(7, &bytes);
        let stale = custody.admit(db).await.unwrap();
        let old = custody.admit(db).await.unwrap();
        let key = home(db).key(handle).unwrap();
        let mut old = custody.reserve(old, &home(db), BTreeSet::from([handle])).await.unwrap();
        let WitnessSlot::Reserved(old_tag) = &old.slots[&handle] else { panic!() };
        let old_tag = old_tag.clone();
        store.change_witness_fence(db, WitnessChange::Raise(7)).await.unwrap();
        store.change_witness_fence(db, WitnessChange::Purge).await.unwrap();
        assert!(custody.reserve(stale, &home(db), BTreeSet::from([handle])).await.is_err());
        retirement.retire_lease(&custody, &key).await.unwrap();

        let reopened = crate::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings()).ephemeral_custody();
        let fresh = reopened.admit(db).await.unwrap();
        let mut fresh = reopened.reserve(fresh, &home(db), BTreeSet::from([handle])).await.unwrap();
        let WitnessSlot::Reserved(new_tag) = &fresh.slots[&handle] else { panic!() };
        assert_ne!(new_tag, &old_tag);
        assert_eq!(custody.inner.leases.fill(&key, &old_tag, bytes.clone()).await.unwrap(), ReplaceOutcome::Conflict);
        assert!(custody.hold(&mut old, &home(db), handle, bytes.clone()).await.is_err());
        reopened.hold(&mut fresh, &home(db), handle, bytes.clone()).await.unwrap();
        let stored = reopened.read_exact(&key, bytes.len() + ANSWER_SEAL_BYTES).await.unwrap();
        assert_eq!(home(db).open(&key, &stored).unwrap(), bytes);
    }

    #[tokio::test]
    async fn replacement_revokes_a_pending_send_before_reusing_the_same_cut_and_digest() {
        let leaf = rtdb_blob::memory::MemoryBlobStore::content_tagged("interrupted-rotation");
        let mount = || crate::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let store = mount();
        let db = Uuid::nil();
        let old = store.ephemeral_custody();
        let bytes = Bytes::from_static(b"unaffected");
        let handle = AnswerHandle::from_body(7, &bytes);
        let key = home(db).key(handle).unwrap();
        let batch = old.reserve(old.admit(db).await.unwrap(), &home(db), [handle].into()).await.unwrap();
        let WitnessSlot::Reserved(tag) = &batch.slots[&handle] else { panic!() };
        store.change_witness_fence(db, WitnessChange::Purge).await.unwrap();

        let current = mount().ephemeral_custody();
        let mut fresh = current.reserve(current.admit(db).await.unwrap(), &home(db), [handle].into()).await.unwrap();
        let WitnessSlot::Reserved(next) = &fresh.slots[&handle] else { panic!() };
        assert_ne!(tag, next);
        assert!(old.inner.leases.resume(&key, [0; 32], &old.read_ctx.current()).await.unwrap().is_none());
        assert_eq!(old.inner.leases.fill(&key, tag, bytes.clone()).await.unwrap(), ReplaceOutcome::Conflict);
        current.hold(&mut fresh, &home(db), handle, bytes).await.unwrap();
        current.confirm(&fresh, db).await.unwrap();
        assert!(old.confirm(&batch, db).await.is_err());
    }

    #[tokio::test]
    async fn floor_collection_revokes_an_authorized_but_unobserved_send() {
        use rtdb_blob::{ReplaceOutcome, StorageRoot, memory::MemoryBlobStore};
        use crate::retirement::ObjectRetirement;

        let leaf = MemoryBlobStore::new("witness-floor");
        let store = crate::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let (_, deletion) = leaf.open_with_retirement(&StorageRoot::root()).unwrap();
        let retirement = ObjectRetirement::new(Arc::new(deletion));
        let db = Uuid::nil();
        let custody = store.ephemeral_custody();
        let bytes = Bytes::from_static(b"lost reply");
        let handle = AnswerHandle::from_body(7, &bytes);
        let admission = custody.admit(db).await.unwrap();
        let key = home(db).key(handle).unwrap();
        let admission = custody.reserve(admission, &home(db), BTreeSet::from([handle])).await.unwrap();
        let WitnessSlot::Reserved(tag) = &admission.slots[&handle] else { panic!() };
        store.change_witness_fence(db, WitnessChange::Raise(8)).await.unwrap();
        retirement.retire_lease(&custody, &key).await.unwrap();
        assert_eq!(custody.inner.leases.fill(&key, tag, bytes).await.unwrap(), ReplaceOutcome::Conflict);
        assert!(matches!(custody.head_fresh(&key).await, Err(Error::MissingObject(_))));
    }
}

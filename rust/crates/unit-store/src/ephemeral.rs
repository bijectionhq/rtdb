//! Ephemeral custody: the lease space's one writer.
//!
//! A record is in one of two custodies ([`Custody`]), and its family decides which. A durable record is a Settlement fact
//! and is written through [`UnitStore`]'s barrier-synced writes; a record in ephemeral custody is a Lease's holding and is
//! written here, with no barrier. [`EphemeralCustody`] names no durable write: it holds the provider's lease space and
//! reads, and nothing else, so a holder of it alone (a read, its witness custody) cannot reach a barrier-synced write.
//!
//! ```compile_fail
//! use bytes::Bytes;
//! use rtdb_unit_contract::ObjectKey;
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
//! [`Custody`]: rtdb_unit_contract::unit_name::Custody
//! [`UnitStore`]: crate::unit_store::UnitStore

use std::sync::{Arc, Weak};
use uuid::Uuid;

use bytes::Bytes;
use rtdb_blob::{CreateOutcome, ReplaceOutcome, ListContinuation, ListPage, ReadContextSource};
use rtdb_unit_contract::{FamilySpace, error::Error, error::Result, key::ObjectKey};
use rtdb_store::{ObjectRead, StoredObject};

use rtdb_unit_contract::unit_name::{Custody, KeyFamily};
use crate::unit_store::ProviderBackend;
use rtdb_value::codec::{image, read_image};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ephemeral_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fence_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

use ephemeral_step::Space;
use fence_step::Changed;
pub use fence_step::{WitnessChange, WitnessFence};

/// The holder of records in ephemeral custody (read witnesses) on one provider, and a reader of what they are judged by.
///
/// It is made only by [`crate::unit_store::UnitStore::ephemeral_custody`]. Its two writes,
/// [`Self::announce_lease`] and [`Self::fill_lease`], admit only a key of [`Custody::Ephemeral`]; its reads admit a lease and a durable register (the floor a lease is judged at), never a unit.
#[derive(Clone)]
pub struct EphemeralCustody {
    inner: Arc<ProviderBackend>,
    read_ctx: ReadContextSource,
    entropy: Arc<dyn bijection_effects::Entropy>,
}

/// The mount that a custody writes on, for the one who must prove later that a value came from it.
#[derive(Clone, Debug)]
pub struct CustodyMount(Weak<ProviderBackend>);

impl CustodyMount {
    pub fn is_of(&self, custody: &EphemeralCustody) -> bool { self.0.ptr_eq(&Arc::downgrade(&custody.inner)) }
}

const WITNESS_FENCE: &[u8] = rtdb_storage_encoding::format_tag::named(b"rtdb/witness-fence/v1\0");

impl WitnessFence {
    pub fn key(database: Uuid) -> Result<ObjectKey> {
        Ok(rtdb_unit_contract::collection_kind::CollectionKind::HeldAnswerFloor.of(database)?.into_key())
    }

    pub fn decode(key: &ObjectKey, bytes: Option<&[u8]>) -> Result<Self> {
        let Some(bytes) = bytes else { return Ok(Self::default()) };
        let stored::Fence { floor, generation } = rtdb_storage_encoding::format_tag::body(WITNESS_FENCE, bytes)
            .and_then(|body| read_image(body).ok())
            .ok_or_else(|| Error::CorruptUnit { key: key.to_string(), reason: "invalid witness fence".into() })?;
        Ok(Self { floor, generation })
    }

    pub fn encode(self) -> Bytes {
        [WITNESS_FENCE, &image(&stored::Fence { floor: self.floor, generation: self.generation })].concat().into()
    }
}

impl crate::unit_store::UnitStore {
    /// This store's ephemeral custody: the one writer of the lease space, holding read witnesses without a barrier and
    /// naming no durable write (see [`EphemeralCustody`]).
    pub fn ephemeral_custody(&self) -> EphemeralCustody {
        let (inner, read_ctx, entropy) = self.ephemeral_parts();
        EphemeralCustody::new(inner, read_ctx, entropy)
    }

    pub async fn change_witness_fence(&self, database: Uuid, change: WitnessChange) -> Result<()> {
        let key = WitnessFence::key(database)?;
        let mut backoff = self.cas_backoff();
        loop {
            backoff.wait().await;
            if self.try_witness_change(&key, change).await? { return Ok(()); }
        }
    }

    async fn try_witness_change(&self, key: &ObjectKey, change: WitnessChange) -> Result<bool> {
        let observed = self.get_tagged(key).await?;
        let fence = WitnessFence::decode(key, observed.as_ref().map(|(bytes, _)| bytes.as_ref()))?;
        match fence.changed(change) {
            Changed::Stands => Ok(true),
            Changed::Write(next) => self.swap_witness_fence(key, observed.as_ref().map(|(_, tag)| tag), next).await,
            Changed::Exhausted => Err(Error::ConflictingObject(key.to_string())),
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
        inner: Arc<ProviderBackend>, read_ctx: ReadContextSource, entropy: Arc<dyn bijection_effects::Entropy>,
    ) -> Self { Self { inner, read_ctx, entropy } }

    pub(crate) fn covered_by(&self, retirement: &rtdb_blob::RetirementHandle) -> bool {
        retirement.covers_leases(&self.inner.leases)
    }

    pub fn mount(&self) -> CustodyMount { CustodyMount(Arc::downgrade(&self.inner)) }

    pub fn same_provider(&self, other: &Self) -> bool { Arc::ptr_eq(&self.inner, &other.inner) }

    pub async fn fence(&self, database: Uuid) -> Result<WitnessFence> {
        let key = WitnessFence::key(database)?;
        WitnessFence::decode(&key, self.read_register(&key).await?.as_deref())
    }

    /// The lease `key` names, refusing any key in durable custody.
    fn lease(key: &ObjectKey) -> Result<()> {
        match KeyFamily::of(key)?.custody() {
            Custody::Ephemeral => Ok(()),
            Custody::Durable => Err(Error::InvalidKey(key.to_string())),
        }
    }

    /// Stores a marker of `generation` under the lease `key`, or takes over the one of that generation or an earlier one.
    /// The answer is the tag that alone may fill it. It is `None` where the name holds what this caller has no right to fill.
    pub async fn announce_lease(&self, key: &ObjectKey, generation: u64) -> rtdb_value::error::Result<Option<rtdb_blob::Tag>> {
        Self::lease(key)?;
        let mut nonce = [0; 32];
        let (purge, random) = nonce.split_at_mut(8);
        purge.copy_from_slice(&generation.to_be_bytes());
        self.entropy.fill_bytes(random).map_err(|_| rtdb_value::errors::entropy_failed())?;
        Ok(match self.inner.leases.reserve(key, nonce).await? {
            CreateOutcome::Created(tag) => Some(tag),
            CreateOutcome::Occupied => self.inner.leases.resume(key, nonce, &self.read_ctx.current()).await?,
        })
    }

    /// Replaces the marker that `tag` names by `bytes`. It conflicts once the marker was taken over, filled or retired.
    pub async fn fill_lease(&self, key: &ObjectKey, tag: &rtdb_blob::Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        Self::lease(key)?;
        self.inner.leases.fill(key, tag, bytes).await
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
        #[cfg(any(test, feature = "test-support"))]
        REGISTER_READS.set(REGISTER_READS.get() + 1);
        if !ephemeral_step::reads_register(space_of(KeyFamily::of(key)?.space())) {
            return Err(Error::InvalidKey(key.to_string()));
        }
        Ok(self.inner.get_tagged(key, &self.read_ctx.current()).await?.map(|(bytes, _)| bytes))
    }
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static REGISTER_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many registers the custodies of this thread have read.
#[cfg(any(test, feature = "test-support"))]
pub fn register_reads() -> u64 { REGISTER_READS.get() }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_witness_fence_admits_position_zero_in_generation_zero() {
        let key = WitnessFence::key(Uuid::nil()).unwrap();
        let fence = WitnessFence::decode(&key, None).unwrap();
        assert!(fence.admits(WitnessFence { floor: 0, generation: 0 }, 0));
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
}

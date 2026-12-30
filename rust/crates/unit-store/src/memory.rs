//! Unit stores over an always-compiled in-memory provider leaf (Pass O §3.2, I14-10, Pass L invariant 5).
//!
//! Recovery stages authenticated images on an isolated memory leaf.
//! Test helpers also open memory leaves through [`UnitStore::open_provider`].

#[path = "memory_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod memory_step;

use std::sync::Arc;
#[cfg(feature = "key-home")]
use std::collections::BTreeMap;

use bytes::Bytes;
use rtdb_unit_contract::error::Result;
use rtdb_storage_encoding::page_layout::Paging;

#[cfg(any(test, feature = "test-support"))]
use rtdb_blob::{BlobStore, RetirementHandle};
use rtdb_unit_contract::key::ObjectKey;
#[cfg(feature = "key-home")]
use rtdb_unit_contract::StorageRoot;
#[cfg(feature = "key-home")]
use rtdb_blob::memory::MemoryBlobStore;
#[cfg(feature = "key-home")]
use crate::unit_store::{PlaintextTier, RecoveryDigest};
use rtdb_keys::names::LineageId;
#[cfg(any(test, feature = "test-support"))]
use rtdb_keys::keyrings::UnitKeyrings;
use rtdb_storage_encoding::coord::WriterEpoch;

#[cfg(any(test, feature = "test-support"))]
use crate::retirement::ObjectRetirement;
#[cfg(any(test, feature = "test-support"))]
use rtdb_unit_contract::unit_name::KeyFamily;
use crate::{StoredUnit, publication::UploadTag, unit_store::UnitStore};
use rtdb_unit_contract::unit_name::UnitName;

#[cfg(any(test, feature = "test-support"))]
/// The units of a fresh memory leaf, under keyrings in memory on the boot clock, with no plaintext tier.
pub fn units() -> UnitStore {
    units_of(&MemoryBlobStore::new(memory_step::leaf_namespace(false)), rtdb_keys::memory::boot_clock_keyrings())
}

#[cfg(any(test, feature = "test-support"))]
/// [`units`] with the right to delete what they hold.
#[allow(clippy::expect_used, reason = "A memory leaf has fixed facts, and its provider probe accepts them at the root.")]
pub fn units_and_retirement() -> (UnitStore, ObjectRetirement) {
    let keyrings = rtdb_keys::memory::boot_clock_keyrings();
    let (opened, retirement) = MemoryBlobStore::new(memory_step::leaf_namespace(false))
        .open_with_retirement(Arc::clone(keyrings.monotonic()), Arc::clone(keyrings.entropy()), &StorageRoot::root())
        .expect("a memory leaf opens at its root");
    let (units, _) = UnitStore::open_provider(&std::env::temp_dir(), opened, keyrings, PlaintextTier::Off)
        .expect("a unit store opens over a memory leaf");
    (units, ObjectRetirement::new(Arc::new(retirement)))
}

#[cfg(any(test, feature = "test-support"))]
/// The units `leaf` holds, opened under `keyrings` with no plaintext tier, as another node opens them.
#[allow(clippy::expect_used, reason = "A memory leaf has fixed facts, and its provider probe accepts them at the root.")]
pub fn units_of(leaf: &Arc<MemoryBlobStore>, keyrings: Arc<UnitKeyrings>) -> UnitStore {
    let (opened, _) = leaf.open_with_retirement(Arc::clone(keyrings.monotonic()), Arc::clone(keyrings.entropy()), &StorageRoot::root()).expect("a memory leaf opens at its root");
    UnitStore::open_provider(&std::env::temp_dir(), opened, keyrings, PlaintextTier::Off).expect("a unit store opens over a memory leaf").0
}

/// One authenticated unit of a recovery image to stage on an isolated memory leaf.
#[cfg(feature = "key-home")]
pub struct RecoveryUnit<'a> {
    pub name: &'a str,
    pub sealed_digest: [u8; 32],
    pub bytes: &'a [u8],
}

/// Stages an authenticated source image on its own memory leaf using temporary keys.
/// Source sealed references are translated only on this reader, against the digests the image certifies.
#[cfg(feature = "key-home")]
pub async fn stage_recovery_image(
    destination: &UnitStore,
    source: uuid::Uuid,
    lineage: LineageId,
    units: &[RecoveryUnit<'_>],
) -> rtdb_value::error::Result<Arc<UnitStore>> {
    let runtime = destination.keys().runtime()?;
    let keyrings = rtdb_keys::memory::memory_keyrings_on(rtdb_keys::keyrings::key_lease_time(&runtime), runtime)?;
    let leaf = MemoryBlobStore::new(memory_step::leaf_namespace(true));
    let (opened, _) = leaf.open_with_retirement(Arc::clone(keyrings.monotonic()), Arc::clone(keyrings.entropy()), &StorageRoot::root())?;
    let (store, _) = UnitStore::open_provider(destination.scratch_parent(), opened, keyrings, PlaintextTier::Off)?;
    let staged = store.confined_to(lineage);
    let (keys, writer) = staged.publication(UploadTag::writer(staged.store(), source, WriterEpoch::GENESIS));
    let mut digests = BTreeMap::new();
    let mut next = memory_step::first_unit(units.len());
    while let Some(at) = next {
        #[allow(clippy::indexing_slicing, reason = "Both cursor steps return only indices below the unchanged unit count.")]
        let unit = &units[at];
        let key = ObjectKey::new(unit.name)?;
        let name = UnitName::new(key.clone())?;
        let stored = writer.put_unit(&name, &rtdb_storage_encoding::page_layout::FIXED, Bytes::from(memory_step::image_bytes(unit.bytes))).await?;
        let (source, staged) = memory_step::recovery_seals(unit.sealed_digest, stored.sha256);
        digests.insert(key, RecoveryDigest { source, staged });
        next = memory_step::following_unit(at, units.len());
    }
    keys.publish().await?;
    Ok(Arc::new(staged.units().clone().with_recovery_digests(digests)))
}

/// The fork family every memory test writer seals under.
pub const WRITER_LINEAGE: LineageId = LineageId(memory_step::writer_lineage());

#[cfg(any(test, feature = "test-support"))]
/// A genesis-tagged writer of a fresh memory leaf's units, sealing under a new publication keyring of
/// [`WRITER_LINEAGE`]: the unit store a test both writes and reads its units through.
pub fn writer() -> Arc<UnitStore> {
    publisher(&units(), WRITER_LINEAGE)
}

#[cfg(any(test, feature = "test-support"))]
/// The memory writer for an explicit database's exclusive unit names.
pub fn writer_for(database: uuid::Uuid) -> Arc<UnitStore> {
    publisher_for(&units(), WRITER_LINEAGE, Some(database))
}

/// Publishes the plaintext `bytes` as unit `key` using the caller's pager.
pub async fn put(units: &UnitStore, key: &ObjectKey, pager: &'static dyn Paging, bytes: Bytes) -> Result<StoredUnit> {
    units.put_unit(&UnitName::new(key.clone())?, pager, bytes).await
}

#[cfg(any(test, feature = "test-support"))]
/// A memory leaf, the keyrings its units are sealed under, and a [`writer`] of them. A test that observes or delays
/// what reaches the leaf opens another reader of the same units through [`Self::reader`], as another node would.
pub struct MemoryUnits {
    leaf: Arc<MemoryBlobStore>,
    keyrings: Arc<UnitKeyrings>,
    writer: Arc<UnitStore>,
    retirement: RetirementHandle,
}

#[cfg(any(test, feature = "test-support"))]
impl MemoryUnits {
    #[allow(clippy::expect_used, reason = "A memory leaf has fixed facts, and its provider probe accepts them at the root.")]
    pub fn new() -> Self {
        let leaf = MemoryBlobStore::new(memory_step::leaf_namespace(false));
        let keyrings = rtdb_keys::memory::boot_clock_keyrings();
        let (opened, retirement) = leaf.open_with_retirement(Arc::clone(keyrings.monotonic()), Arc::clone(keyrings.entropy()), &StorageRoot::root()).expect("a memory leaf opens at its root");
        let units = UnitStore::open_provider(&std::env::temp_dir(), opened, Arc::clone(&keyrings), PlaintextTier::Off)
            .expect("a unit store opens over a memory leaf").0;
        let writer = publisher(&units, WRITER_LINEAGE);
        Self { leaf, keyrings, writer, retirement }
    }

    /// Erases the object `key` from its space of the leaf, as pass D's collector retires one: the key may then be published again.
    pub async fn retire(&self, key: &ObjectKey) -> Result<()> {
        memory_step::retired(self.retirement.erase(KeyFamily::of(key)?.space(), key).await)
    }

    /// The writer of these units, as [`writer`] makes one.
    pub fn writer(&self) -> &Arc<UnitStore> { &self.writer }

    /// A reader of these units with no plaintext tier, whose every provider request reaches the leaf through
    /// `decorate`: a test's observing or delaying [`BlobStore`] decorator.
    #[allow(clippy::expect_used, reason = "A memory leaf has fixed facts, and its provider probe accepts them at the root.")]
    pub fn reader(&self, decorate: impl FnOnce(Arc<dyn BlobStore>) -> Arc<dyn BlobStore>) -> UnitStore {
        let (opened, _) = self.leaf.open_decorated(Arc::clone(self.keyrings.monotonic()), Arc::clone(self.keyrings.entropy()), &StorageRoot::root(), decorate).expect("a memory leaf opens at its root");
        UnitStore::open_provider(&std::env::temp_dir(), opened, Arc::clone(&self.keyrings), PlaintextTier::Off)
            .expect("a unit store opens over a memory leaf").0
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Default for MemoryUnits {
    fn default() -> Self { Self::new() }
}

/// A writer of `units` confined to the fork family `lineage`, sealing under a new publication keyring of it and
/// tagging its uploads as the genesis writer of the nil database.
pub fn publisher(units: &UnitStore, lineage: LineageId) -> Arc<UnitStore> {
    publisher_for(units, lineage, None)
}

fn publisher_for(units: &UnitStore, lineage: LineageId, database: Option<uuid::Uuid>) -> Arc<UnitStore> {
    let database = uuid::Uuid::from_u128(memory_step::writer_database(database.map(|id| id.as_u128())));
    let tag = UploadTag::writer(Arc::new(units.clone()), database, WriterEpoch::GENESIS);
    units.clone().confined_to(lineage).publication(tag).1
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::page_layout::FIXED;
    use rtdb_store::ObjectRead;

    use super::*;

    #[tokio::test]
    async fn an_arrow_suffix_does_not_override_the_supplied_pager() {
        let store = writer();
        let key = ObjectKey::new("~objects/a/opaque.arrow").unwrap();
        let bytes = Bytes::from_static(b"opaque unit body");
        let stored = put(&store, &key, &FIXED, bytes.clone()).await.unwrap();
        assert_eq!(stored.sealed.unwrap().pages, 1);
        assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap(), bytes);
    }

    #[tokio::test]
    async fn recovery_reads_require_both_the_certified_source_seal_and_the_staged_seal() {
        use rtdb_unit_contract::error::Error;
        use rtdb_store::ExpectedObject;

        let store = writer();
        let key = ObjectKey::new("catalog/recovery/sketch").unwrap();
        let plaintext = Bytes::from_static(b"sketch page");
        let staged = put(&store, &key, &FIXED, plaintext.clone()).await.unwrap();
        let source = ExpectedObject { sha256: [7; 32], length: Some(staged.length) };
        let reader = store.as_ref().clone().with_recovery_digests(BTreeMap::from([
            (key.clone(), RecoveryDigest { source: source.sha256, staged: staged.sha256 }),
        ]));
        assert_eq!(reader.read_object(&key, ObjectRead::Sealed(&source)).await.unwrap(), plaintext);
        let unknown = ExpectedObject { sha256: staged.sha256, ..source };
        assert!(matches!(reader.read_object(&key, ObjectRead::Sealed(&unknown)).await, Err(Error::CorruptUnit { .. })));

        let conflicting = store.as_ref().clone().with_recovery_digests(BTreeMap::from([
            (key.clone(), RecoveryDigest { source: source.sha256, staged: [0; 32] }),
        ]));
        assert!(matches!(conflicting.read_object(&key, ObjectRead::Sealed(&source)).await, Err(Error::CorruptUnit { .. })));
    }

    #[cfg(feature = "key-home")]
    #[tokio::test]
    async fn stage_recovery_image_seals_units_on_an_isolated_leaf_under_source_digests() {
        use rtdb_unit_contract::error::Error;
        use rtdb_store::ExpectedObject;

        let destination = units();
        let key = ObjectKey::new("catalog/recovery/base").unwrap();
        let plaintext = b"certified base page";
        let source_digest = [9; 32];
        let staged = stage_recovery_image(
            &destination,
            uuid::Uuid::from_u128(1),
            WRITER_LINEAGE,
            &[RecoveryUnit { name: key.as_str(), sealed_digest: source_digest, bytes: plaintext }],
        ).await.unwrap();
        let expected = ExpectedObject { sha256: source_digest, length: Some(plaintext.len() as u64) };
        assert_eq!(staged.read_object(&key, ObjectRead::Sealed(&expected)).await.unwrap(), Bytes::from_static(plaintext));
        let wrong = ExpectedObject { sha256: [1; 32], length: Some(plaintext.len() as u64) };
        assert!(matches!(staged.read_object(&key, ObjectRead::Sealed(&wrong)).await, Err(Error::CorruptUnit { .. })));
        assert!(destination.read_object(&key, ObjectRead::Whole).await.is_err());
    }

    #[tokio::test]
    async fn a_memory_writer_reads_back_the_plaintext_of_the_units_it_wrote() {
        let store = writer();
        let name = UnitName::new(rtdb_unit_contract::key::ObjectKey::new("~objects/a/0").unwrap()).unwrap();
        let bytes = Bytes::from_static(b"unit body");
        let stored = store.put_unit(&name, &FIXED, bytes.clone()).await.unwrap();
        assert_eq!(stored.sealed.map(|sealed| sealed.seal.lineage), Some(WRITER_LINEAGE));
        assert_eq!(store.read_object(name.key(), ObjectRead::Whole).await.unwrap(), bytes);
    }

    #[tokio::test]
    async fn a_published_memory_unit_is_stored_sealed_and_reads_back_its_plaintext() {
        let leaf = MemoryBlobStore::new("memory-units-test");
        let keyrings = rtdb_keys::memory::boot_clock_keyrings();
        let units = units_of(&leaf, Arc::clone(&keyrings));
        let name = UnitName::new(rtdb_unit_contract::key::ObjectKey::new("~objects/a/0").unwrap()).unwrap();
        let bytes = Bytes::from_static(b"unit body");
        let stored = publisher(&units, LineageId([3; 16])).put_unit(&name, &FIXED, bytes.clone()).await.unwrap();
        assert!(stored.sealed.is_some());
        let at_rest = rtdb_unit_contract::unit_name::stored_key(name.key()).unwrap();
        let sealed = rtdb_blob::BlobStore::read(leaf.as_ref(), &at_rest, None, &rtdb_blob::ReadContext::foreground()).await.unwrap();
        assert_ne!(sealed, bytes);
        assert_eq!(stored.sha256, rtdb_store::sha256(&sealed), "a unit's digest is that of the bytes stored, not of its plaintext");
        assert_eq!(stored.length, bytes.len() as u64);
        assert_eq!(units_of(&leaf, keyrings).read_object(name.key(), ObjectRead::Whole).await.unwrap(), bytes);
    }
}

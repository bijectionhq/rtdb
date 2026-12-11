//! Unit stores over an always-compiled in-memory provider leaf (Pass O §3.2, I14-10, Pass L invariant 5).
//!
//! [`units`] and [`units_of`] open a [`MemoryBlobStore`] leaf through [`UnitStore::open_provider`], so every unit is
//! sealed on memory media as on any provider; [`publisher`] is a writer sealing under a publication keyring.

use std::sync::Arc;

use bytes::Bytes;
use rtdb_blob::error::Result;
use rtdb_seal::layout::Paging;

use rtdb_blob::{BlobStore, RetirementHandle, StorageRoot, key::ObjectKey, memory::MemoryBlobStore};
use rtdb_keys::names::LineageId;

use crate::{
    StoredUnit,
    keyrings::UnitKeyrings,
    publication::{UploadTag, WriterEpoch},
    unit_name::UnitName,
    unit_store::{PlaintextTier, UnitStore},
};

/// The units of a fresh memory leaf, under keyrings in memory on the boot clock, with no plaintext tier.
pub fn units() -> UnitStore {
    units_of(&MemoryBlobStore::new("memory-units"), rtdb_keys::memory::boot_clock_keyrings())
}

/// The units `leaf` holds, opened under `keyrings` with no plaintext tier, as another node opens them.
pub fn units_of(leaf: &Arc<MemoryBlobStore>, keyrings: Arc<UnitKeyrings>) -> UnitStore {
    let (opened, _) = leaf.open_with_retirement(&StorageRoot::root()).expect("a memory leaf opens at its root");
    UnitStore::open_provider(opened, keyrings, PlaintextTier::Off).expect("a unit store opens over a memory leaf").0
}

/// The fork family every [`writer`] seals under.
pub const WRITER_LINEAGE: LineageId = LineageId([0x5a; 16]);

/// A genesis-tagged writer of a fresh memory leaf's units, sealing under a new publication keyring of
/// [`WRITER_LINEAGE`]: the unit store a test both writes and reads its units through.
pub fn writer() -> Arc<UnitStore> {
    writer_for(uuid::Uuid::nil())
}

/// The memory writer for an explicit database's exclusive unit names.
pub fn writer_for(database: uuid::Uuid) -> Arc<UnitStore> {
    publisher_for(&units(), WRITER_LINEAGE, database)
}

/// Publishes the plaintext `bytes` as unit `key` using the caller's pager.
pub async fn put(units: &UnitStore, key: &ObjectKey, pager: &'static dyn Paging, bytes: Bytes) -> Result<StoredUnit> {
    units.put_unit(&UnitName::new(key.clone())?, pager, bytes).await
}

/// A memory leaf, the keyrings its units are sealed under, and a [`writer`] of them. A test that observes or delays
/// what reaches the leaf opens another reader of the same units through [`Self::reader`], as another node would.
pub struct MemoryUnits {
    leaf: Arc<MemoryBlobStore>,
    keyrings: Arc<UnitKeyrings>,
    writer: Arc<UnitStore>,
    retirement: RetirementHandle,
}

impl MemoryUnits {
    pub fn new() -> Self {
        let leaf = MemoryBlobStore::new("memory-units");
        let keyrings = rtdb_keys::memory::boot_clock_keyrings();
        let (opened, retirement) = leaf.open_with_retirement(&StorageRoot::root()).expect("a memory leaf opens at its root");
        let units = UnitStore::open_provider(opened, Arc::clone(&keyrings), PlaintextTier::Off)
            .expect("a unit store opens over a memory leaf").0;
        let writer = publisher(&units, WRITER_LINEAGE);
        Self { leaf, keyrings, writer, retirement }
    }

    /// Erases the unit `key` from the leaf, as pass D's collector retires one: the key may then be published again.
    pub async fn retire(&self, key: &ObjectKey) -> Result<()> {
        self.retirement.erase_unit(key).await.map(drop)
    }

    /// The writer of these units, as [`writer`] makes one.
    pub fn writer(&self) -> &Arc<UnitStore> { &self.writer }

    /// A reader of these units with no plaintext tier, whose every provider request reaches the leaf through
    /// `decorate`: a test's observing or delaying [`BlobStore`] decorator.
    pub fn reader(&self, decorate: impl FnOnce(Arc<dyn BlobStore>) -> Arc<dyn BlobStore>) -> UnitStore {
        let (opened, _) = self.leaf.open_decorated(&StorageRoot::root(), decorate).expect("a memory leaf opens at its root");
        UnitStore::open_provider(opened, Arc::clone(&self.keyrings), PlaintextTier::Off)
            .expect("a unit store opens over a memory leaf").0
    }
}

impl Default for MemoryUnits {
    fn default() -> Self { Self::new() }
}

/// A writer of `units` confined to the fork family `lineage`, sealing under a new publication keyring of it and
/// tagging its uploads as the genesis writer of the nil database.
pub fn publisher(units: &UnitStore, lineage: LineageId) -> Arc<UnitStore> {
    publisher_for(units, lineage, uuid::Uuid::nil())
}

fn publisher_for(units: &UnitStore, lineage: LineageId, database: uuid::Uuid) -> Arc<UnitStore> {
    let tag = UploadTag::writer(Arc::new(units.clone()), database, WriterEpoch::GENESIS);
    units.clone().confined_to(lineage).publication(tag).1
}

#[cfg(test)]
mod tests {
    use rtdb_seal::layout::FIXED;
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
    async fn a_memory_writer_reads_back_the_plaintext_of_the_units_it_wrote() {
        let store = writer();
        let name = UnitName::new(rtdb_blob::key::ObjectKey::new("~objects/a/0").unwrap()).unwrap();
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
        let name = UnitName::new(rtdb_blob::key::ObjectKey::new("~objects/a/0").unwrap()).unwrap();
        let bytes = Bytes::from_static(b"unit body");
        let stored = publisher(&units, LineageId([3; 16])).put_unit(&name, &FIXED, bytes.clone()).await.unwrap();
        assert!(stored.sealed.is_some());
        let at_rest = crate::unit_name::stored_key(name.key()).unwrap();
        let sealed = rtdb_blob::BlobStore::read(leaf.as_ref(), &at_rest, None, &rtdb_blob::ReadContext::foreground()).await.unwrap();
        assert_ne!(sealed, bytes);
        assert_eq!(stored.sha256, rtdb_store::sha256(&sealed), "a unit's digest is that of the bytes stored, not of its plaintext");
        assert_eq!(stored.length, bytes.len() as u64);
        assert_eq!(units_of(&leaf, keyrings).read_object(name.key(), ObjectRead::Whole).await.unwrap(), bytes);
    }
}

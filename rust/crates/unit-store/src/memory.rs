//! Unit stores over an always-compiled in-memory provider leaf (Pass O §3.2, I14-10, Pass L invariant 5).
//!
//! [`units`] and [`units_of`] open a [`MemoryBlobStore`] leaf through [`UnitStore::open_provider`], so every unit is
//! sealed on memory media as on any provider; [`publisher`] is a writer sealing under a publication keyring.
//!
//! The unit-store port over [`MemoryStore`] below stores a unit as its plain bytes; it goes once no reader holds a
//! [`MemoryStore`] as its unit store.

use std::{path::Path, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_blob::error::{Error, Result};
use rtdb_columnar::page_layout::ObjectForm;
use rtdb_store::{ObjectStore as _, UploadStaging, memory::MemoryStore};

use rtdb_blob::{BlobStore, StorageRoot, key::ObjectKey, memory::MemoryBlobStore};
use rtdb_budget::kernel::LineageId;

use crate::{
    ObjectStore, ReservedReads, StoredUnit,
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
    publisher(&units(), WRITER_LINEAGE)
}

/// Publishes the plaintext `bytes` as the unit `key` through `units`, laid out as an Arrow IPC file where `key` names
/// one (`.arrow`) and in fixed pages otherwise, as a writer publishes a data file or any other unit.
pub async fn put(units: &UnitStore, key: &ObjectKey, bytes: Bytes) -> Result<StoredUnit> {
    let form = if key.as_str().ends_with(".arrow") { ObjectForm::ArrowIpc } else { ObjectForm::Opaque };
    units.put_unit(&UnitName::new(key.clone())?, form, bytes).await
}

/// A memory leaf, the keyrings its units are sealed under, and a [`writer`] of them. A test that observes or delays
/// what reaches the leaf opens another reader of the same units through [`Self::reader`], as another node would.
pub struct MemoryUnits {
    leaf: Arc<MemoryBlobStore>,
    keyrings: Arc<UnitKeyrings>,
    writer: Arc<UnitStore>,
}

impl MemoryUnits {
    pub fn new() -> Self {
        let leaf = MemoryBlobStore::new("memory-units");
        let keyrings = rtdb_keys::memory::boot_clock_keyrings();
        let writer = publisher(&units_of(&leaf, Arc::clone(&keyrings)), WRITER_LINEAGE);
        Self { leaf, keyrings, writer }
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
    let tag = UploadTag::writer(Arc::new(units.clone()), uuid::Uuid::nil(), WriterEpoch::GENESIS);
    units.clone().confined_to(lineage).publication(tag).1
}

#[async_trait]
impl ObjectStore for MemoryStore {
    async fn put_unit(&self, name: &UnitName, _form: ObjectForm, bytes: Bytes) -> Result<StoredUnit> {
        let stored = StoredUnit { sha256: rtdb_store::sha256(&bytes), length: bytes.len() as u64, sealed: None };
        self.put(name.key(), bytes).await?;
        Ok(stored)
    }

    async fn put_unit_file(&self, name: &UnitName, _form: ObjectForm, source: &Path) -> Result<StoredUnit> {
        let path = source.to_path_buf();
        let (sha256, length) = tokio::task::spawn_blocking(move || rtdb_store::file_sha256(&path))
            .await
            .map_err(|error| Error::Task(error.to_string()))??;
        self.put_file(name.key(), source, UploadStaging::Plain).await?;
        Ok(StoredUnit { sha256, length, sealed: None })
    }
}

impl ReservedReads for MemoryStore {}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectRead;

    use super::*;

    #[tokio::test]
    async fn a_memory_unit_reads_back_its_plain_bytes_and_digest() {
        let store = MemoryStore::new();
        let name = UnitName::new(rtdb_blob::key::ObjectKey::new("~objects/a/0").unwrap()).unwrap();
        let bytes = Bytes::from_static(b"unit body");
        let stored = store.put_unit(&name, ObjectForm::Opaque, bytes.clone()).await.unwrap();
        assert_eq!(stored.sha256, rtdb_store::sha256(&bytes));
        assert_eq!(stored.length, bytes.len() as u64);
        assert_eq!(store.read_object(name.key(), ObjectRead::Whole).await.unwrap(), bytes);
    }

    #[tokio::test]
    async fn a_memory_writer_reads_back_the_plaintext_of_the_units_it_wrote() {
        let store = writer();
        let name = UnitName::new(rtdb_blob::key::ObjectKey::new("~objects/a/0").unwrap()).unwrap();
        let bytes = Bytes::from_static(b"unit body");
        let stored = store.put_unit(&name, ObjectForm::Opaque, bytes.clone()).await.unwrap();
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
        let stored = publisher(&units, LineageId([3; 16])).put_unit(&name, ObjectForm::Opaque, bytes.clone()).await.unwrap();
        assert!(stored.sealed.is_some());
        let at_rest = crate::unit_name::stored_key(name.key()).unwrap();
        let sealed = rtdb_blob::BlobStore::read(leaf.as_ref(), &at_rest, None, &rtdb_blob::ReadContext::foreground()).await.unwrap();
        assert_ne!(sealed, bytes);
        assert_eq!(stored.sha256, rtdb_store::sha256(&sealed), "a unit's digest is that of the bytes stored, not of its plaintext");
        assert_eq!(stored.length, bytes.len() as u64);
        assert_eq!(units_of(&leaf, keyrings).read_object(name.key(), ObjectRead::Whole).await.unwrap(), bytes);
    }
}

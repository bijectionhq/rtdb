//! The evidence a file record is appended on: every object it names is in the store.
//!
//! A `CatalogPublish` is the one record that adds a name to a catalog, and a root claims what its catalogs name. So the
//! record is encoded only by [`FileRecords::of`], which refuses a name that [`InStore`] does not hold, and an
//! `InStore` holds a name only once its put was confirmed here, or once this process found the object a worker put. The
//! names of a catalog are then those it had before and those of stored files.
//!
//! The manifest that an offload or a succession installs in a table's archive is one of these names. It is the one
//! object whose content the record states, so it is also read back and compared.

#[path = "files_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod files_step;

use std::sync::Arc;

use bytes::Bytes;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::{PublishRecord, UnitSet, proto::publication, put_unit_set, sealed_under};
use rtdb_format::ipc::pages::ARROW_FILE;
use rtdb_history::Entry;
use rtdb_storage_encoding::page_layout::FIXED;
use rtdb_scratch::ScratchFile;
use rtdb_unit_contract::unit_name::UnitName;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::object::{ObjectName, PhysicalObjectName, published_object_key};
use rtdb_value::error::{Anomaly, Result};

use super::stored::{Claim, Name, Stored, all_stored, names_agree, stored};
use crate::sections::CatalogPublish;

/// How many of a worker's objects are looked for at once.
const FINDS: usize = 16;

pub enum Output<'a> {
    Arrow(&'a ScratchFile),
    Fixed(Bytes),
}

/// Names of objects that were in the store: each was put here and its put confirmed, or it was found there.
///
/// It says nothing about how long they stay. The claim they were put under does, which [`FileRecords::claimed`] adds.
#[derive(Clone, Debug, Default)]
pub struct InStore {
    names: Vec<Name>,
}

fn key_of(name: ObjectName) -> Name {
    let (a, b, c, d) = files_step::space_words(&name.space.bytes());
    Name { a, b, c, d, seq: name.seq }
}

impl InStore {
    /// Writes `body` as the object `name`. The descriptor is bound at the upload, so the caller cannot pair a
    /// reservation with a receipt from another file or index section.
    pub async fn put(&mut self, store: &UnitStore, name: PhysicalObjectName, body: Output<'_>) -> Result<publication::PhysicalObject> {
        let unit = UnitName::new(ObjectKey::new(name.to_string())?)?;
        let stored = match body {
            Output::Arrow(file) => store.put_unit_scratch(&unit, &ARROW_FILE, file).await?,
            Output::Fixed(bytes) => store.put_unit(&unit, &FIXED, bytes).await?,
        };
        let sealed = stored.sealed
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_FLUSH, "A flush output has no publication seal"))?;
        self.names.push(key_of(name.history_name()));
        Ok(publication::PhysicalObject {
            sealed: sealed_under(Some((sealed.seal, sealed.pages))),
            name: Some(name.history_name().into()),
            sha256: Some(stored.sha256.to_vec()),
            length: Some(stored.length),
            version: None,
        })
    }

    /// Writes a file's unit set as the object `name`. An empty set has no object.
    pub async fn put_unit_set(
        &mut self, store: &UnitStore, name: PhysicalObjectName, set: &UnitSet,
    ) -> Result<Option<publication::PhysicalObject>> {
        let object = put_unit_set(store, name, set).await?;
        if let Some(confirmed) = files_step::confirmed_name(object.is_some(), name) {
            self.names.push(key_of(confirmed.history_name()));
        }
        Ok(object)
    }

    /// The objects `record` names, each looked for at the provider. A worker built the record, and its puts were
    /// confirmed in another process: the record carries the names, and this process asks the store itself. A name that is
    /// not there is the store's own refusal. An object's stored length is checked against its header. Its digest is not:
    /// no cloud provider reports one with the presence answer, and the put itself checked the bytes it sent.
    pub async fn find(store: &UnitStore, memory: &Arc<MemoryBudget>, record: &PublishRecord) -> Result<Self> {
        let named = record.added_objects()?;
        let mut names = Vec::with_capacity(named.len());
        for some in named.chunks(FINDS) {
            let finds: Vec<_> = some.iter().copied().map(|name| find_one(store, name)).collect();
            names.extend(futures::future::try_join_all(finds).await?);
        }
        if let Some(summary) = record.installed_manifest() { summary.open(store, memory).await?; }
        Ok(Self { names })
    }

    /// These objects and those of `other`.
    pub fn join(&mut self, other: Self) { self.names.extend(other.names); }

    /// Whether `named` names each of these objects and no other.
    pub fn are(&self, named: impl Iterator<Item = ObjectName>) -> bool {
        let named: Vec<Name> = named.map(key_of).collect();
        names_agree(&named, &self.names)
    }
}

async fn find_one(store: &UnitStore, name: ObjectName) -> Result<Name> {
    let key = ObjectKey::new(published_object_key(name)?)?;
    store.head_fresh(&key).await?;
    Ok(key_of(name))
}

/// Encoded `CatalogPublish` entries, one record each, whose every object name was in the store.
#[derive(Debug)]
pub struct FileRecords {
    entries: Vec<Entry>,
}

impl FileRecords {
    /// Encodes each record beside the objects put or found for it, in order.
    pub fn of(built: Vec<(PublishRecord, InStore)>) -> Result<Self> {
        let mut entries = Vec::with_capacity(built.len());
        for (record, objects) in built {
            let named: Vec<Name> = record.added_objects()?.into_iter().map(key_of).collect();
            if !all_stored(&named, &objects.names) {
                return Err(Anomaly::from_code(crate::errors::RECORD_NAMES_UNSTORED, "A file record names an object that was not stored for it"));
            }
            entries.push(Entry::single(&CatalogPublish(record))?);
        }
        Ok(Self { entries })
    }

    pub fn entries(&self) -> &[Entry] { &self.entries }

    pub fn into_entries(self) -> Vec<Entry> { self.entries }

    /// The records under the claim their objects were put under. The caller answers for its terms: they are those of its
    /// upload tag, or those the job's root gave the worker.
    pub fn claimed(self, claim: Claim) -> Stored<Self> { stored(self, claim) }
}

#[cfg(test)]
mod tests {
    use super::*;

    use rtdb_catalog::publish::Publication;
    use rtdb_storage_encoding::{coord::{Lsn, Version}, object::ObjectRef};
    use uuid::Uuid;

    fn physical(sequence: u64) -> PhysicalObjectName {
        PhysicalObjectName { database_id: Uuid::from_u128(0x0192_0000_0000_4000_8000_0000_0000_0007), sequence }
    }

    async fn file(store: &UnitStore, objects: &mut InStore) -> publication::File {
        publication::File {
            data: Some(objects.put(store, physical(0), Output::Fixed(Bytes::from_static(b"data"))).await.unwrap()),
            metadata: Some(objects.put(store, physical(1), Output::Fixed(Bytes::from_static(b"metadata"))).await.unwrap()),
            trie_key: Some(rtdb_format_keys::table_keys::TrieKey::l0(Version(1)).unwrap().to_string()),
            ..Default::default()
        }
    }

    fn record(file: publication::File) -> PublishRecord {
        PublishRecord::fixture(&Publication {
            table_oid: 1, base: Lsn(1), inputs: Vec::new(), tail: Some((Version(0), Version(1))),
            outputs: vec![ObjectRef::try_from(&file).unwrap()], absorbs_erase: None, horizon: None,
        }, vec![file]).unwrap()
    }

    #[tokio::test]
    async fn a_record_is_encoded_only_beside_the_objects_it_names() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut objects = InStore::default();
        let record = record(file(&store, &mut objects).await);
        assert_eq!(FileRecords::of(vec![(record.clone(), objects.clone())]).unwrap().entries().len(), 1);
        let short = InStore { names: objects.names[..1].to_vec() };
        assert_eq!(FileRecords::of(vec![(record.clone(), short)]).unwrap_err().code, crate::errors::RECORD_NAMES_UNSTORED);
        assert_eq!(FileRecords::of(vec![(record.clone(), InStore::default())]).unwrap_err().code, crate::errors::RECORD_NAMES_UNSTORED);
        assert!(objects.are(record.object_names()));
        assert!(!objects.are(record.object_names().take(1)), "an object no file names");
        assert!(!InStore::default().are(record.object_names()));
    }

    #[tokio::test]
    async fn a_workers_record_is_refused_once_one_of_its_objects_is_gone() {
        let media = rtdb_unit_store::memory::MemoryUnits::new();
        let store = Arc::clone(media.writer());
        let record = record(file(&store, &mut InStore::default()).await);
        let memory = MemoryBudget::new(1 << 20);
        let found = InStore::find(&store, &memory, &record).await.unwrap();
        assert_eq!(FileRecords::of(vec![(record.clone(), found)]).unwrap().entries().len(), 1);
        media.retire(&ObjectKey::new(published_object_key(physical(1).history_name()).unwrap()).unwrap()).await.unwrap();
        assert!(InStore::find(&store, &memory, &record).await.is_err());
    }
}

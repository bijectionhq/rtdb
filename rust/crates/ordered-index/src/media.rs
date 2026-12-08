//! The ordered-index build lane's byte access: the narrow ports the host implements over its object store and
//! staging directory, and their in-memory implementation beside them (Pass O §3.2).
//!
//! The crate itself touches no file system, object store or async runtime: reading an owner trie's event file and
//! storing a built section both go through [`SectionFiles`], which the host opens per database through
//! [`SectionStorage`].

use std::{
    collections::BTreeMap,
    io::{Cursor, Read, Seek},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_columnar::object_keys::{PhysicalObjectName, TableSlug, TrieKey, published_object_key};
use rtdb_fold_persisted::{
    artefact::ArtefactDatabase,
    catalog::{CatalogTrie, Decision},
    derived::{DerivedCatalog, DerivedPublisher},
    io::{derived_extends, rebuilt_derived_files},
};
use rtdb_format::{
    Retirement,
    catalog::entry::TableEntry,
    derived_retirement,
    log::proto::{ArtefactRecord, publication},
};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, AnomalyCategory, Result},
};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

/// Readable bytes of one owner trie's event file.
pub trait OwnerEventFile: Read + Seek + Send + 'static {}

impl<T: Read + Seek + Send + 'static> OwnerEventFile for T {}

/// The owner trie whose event file a section build reads.
pub enum OwnerInput<'a> {
    /// The build lane's local copy of the event file.
    Local(&'a Path),
    /// The event object `trie` holds under its table's storage `slug`.
    Stored { trie: &'a CatalogTrie, slug: &'a TableSlug },
}

/// Where a built section is published: as a derived file of `tries` of `entry`, planned against the catalog at `base`
/// and recorded with `record`.
pub struct SectionPublication<'a> {
    pub publisher: &'a dyn DerivedPublisher,
    pub catalog: &'a dyn DerivedCatalog,
    pub entry: &'a TableEntry,
    pub base: Version,
    pub tries: &'a [TrieKey],
    pub record: ArtefactRecord,
}

/// One database's section media; a passive object that completes on the build lane's task.
#[async_trait]
pub trait SectionFiles: Send + Sync {
    /// Opens `owner`'s event file, fetching the stored object when the lane holds no local copy.
    async fn owner_events(
        &self,
        owner: OwnerInput<'_>,
        cancellation: &CancellationToken,
    ) -> Result<Box<dyn OwnerEventFile>>;

    /// Stores `section` under a fresh object name and publishes it as `publication` describes, retiring the files
    /// the tries hold for the same definition version: a rebuild replaces the file it rebuilds.
    async fn publish(&self, section: Bytes, publication: SectionPublication<'_>) -> Result<Decision>;
}

/// Opens the section media of each database a node builds ordered indexes for; the host implements it at assembly.
pub trait SectionStorage: Send + Sync {
    fn database(&self, database: &ArtefactDatabase) -> Arc<dyn SectionFiles>;
}

/// Section media held in memory: stored objects by key and the lane's local copies by path.
///
/// One instance serves every database it is opened for, so their objects share one key space, as they share one
/// store on a node.
#[derive(Default)]
pub struct MemorySectionFiles {
    state: Mutex<MemoryState>,
}

#[derive(Default)]
struct MemoryState {
    objects: BTreeMap<ObjectKey, Bytes>,
    local: BTreeMap<PathBuf, Bytes>,
    allocated: u64,
}

/// The producer every in-memory section object name is allocated under.
const MEMORY_PRODUCER: &str = "~objects/00000000000040008000000000000001/00";

impl MemorySectionFiles {
    /// Stores `bytes` as the object `key`, such as an owner trie's event object.
    pub fn put_object(&self, key: ObjectKey, bytes: Bytes) {
        self.lock().objects.insert(key, bytes);
    }

    /// Holds `bytes` as the lane's local copy at `path`.
    pub fn put_local(&self, path: impl Into<PathBuf>, bytes: Bytes) {
        self.lock().local.insert(path.into(), bytes);
    }

    /// The bytes stored as the object `key`.
    pub fn object(&self, key: &ObjectKey) -> Option<Bytes> {
        self.lock().objects.get(key).cloned()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MemoryState> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl SectionStorage for Arc<MemorySectionFiles> {
    fn database(&self, _database: &ArtefactDatabase) -> Arc<dyn SectionFiles> {
        Arc::clone(self) as Arc<dyn SectionFiles>
    }
}

#[async_trait]
impl SectionFiles for MemorySectionFiles {
    async fn owner_events(
        &self,
        owner: OwnerInput<'_>,
        cancellation: &CancellationToken,
    ) -> Result<Box<dyn OwnerEventFile>> {
        if cancellation.is_cancelled() {
            return Err(Anomaly::interrupted(
                "rtdb.ordered-index/cancelled",
                "Ordered index build cancelled",
            ));
        }
        let bytes = match owner {
            OwnerInput::Local(path) => self.lock().local.get(path).cloned().ok_or_else(|| {
                missing(format!("No local event file is held at {}", path.display()))
            })?,
            OwnerInput::Stored { trie, slug } => {
                let key = trie.data_key(slug)?;
                self.object(&key)
                    .ok_or_else(|| missing(format!("No event object is stored at {key}")))?
            }
        };
        Ok(Box::new(Cursor::new(bytes)))
    }

    async fn publish(&self, section: Bytes, publication: SectionPublication<'_>) -> Result<Decision> {
        let SectionPublication { publisher, catalog, entry, base, tries, record } = publication;
        let extends = derived_extends(catalog, &entry.table, tries)?;
        let retires = rebuilt_derived_files(catalog, &entry.table, tries, &record);
        let producer: PhysicalObjectName = MEMORY_PRODUCER.parse()?;
        let name = {
            let mut state = self.lock();
            state.allocated += 1;
            let name = PhysicalObjectName { sequence: state.allocated, ..producer }.history_name();
            state.objects.insert(ObjectKey::new(published_object_key(name)?)?, section.clone());
            name
        };
        let file = publication::DerivedFile {
            object: Some(publication::PhysicalObject {
                sealed: None,
                name: Some(name.into()),
                sha256: Some(Sha256::digest(&section).to_vec()),
                length: Some(section.len() as u64),
                version: None,
            }),
            metadata: Some(record),
            planned: None,
        };
        let record = derived_retirement(
            entry.oid,
            base,
            retires.into_iter().map(Retirement::File).collect(),
            extends.into_iter().map(|trie| (trie, vec![file.clone()])).collect(),
        )?;
        publisher.publish_derived(record).await
    }
}

fn missing(message: String) -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb.ordered-index/missing-object", message)
}

#[cfg(test)]
mod tests {
    use std::io::Read as _;

    use futures::executor::block_on;
    use rtdb_fold_persisted::{catalog::TrieCatalog, io::TriePublication};
    use rtdb_format::PublishRecord;
    use rtdb_value::{id::TableRef, timestamp::Timestamp};

    use super::*;

    #[derive(Default)]
    struct Recording(Mutex<Vec<PublishRecord>>);

    #[async_trait]
    impl DerivedPublisher for Recording {
        async fn publish_derived(&self, record: PublishRecord) -> Result<Decision> {
            self.0.lock().unwrap().push(record);
            Ok(Decision::Applied)
        }
    }

    fn name(sequence: u64) -> rtdb_budget::kernel::ObjectName {
        let producer: PhysicalObjectName = MEMORY_PRODUCER.parse().unwrap();
        PhysicalObjectName { sequence, ..producer }.history_name()
    }

    fn object(sequence: u64) -> Option<publication::PhysicalObject> {
        Some(publication::PhysicalObject {
            sealed: None,
            name: Some(name(sequence).into()),
            sha256: Some(vec![1; 32]),
            length: Some(8),
            version: None,
        })
    }

    fn read_all(mut file: Box<dyn OwnerEventFile>) -> Vec<u8> {
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        bytes
    }

    #[test]
    fn memory_media_serve_an_owner_from_its_stored_object_or_its_local_copy() {
        let key = TrieKey::l0(Version(4)).unwrap();
        let descriptor = publication::File {
            data: object(1001),
            metadata: object(1002),
            trie_key: Some(key.to_string()),
            ..Default::default()
        };
        let trie = CatalogTrie::published(&descriptor).unwrap();
        let slug = TableSlug::recorded("orders").unwrap();
        let files = MemorySectionFiles::default();
        let cancellation = CancellationToken::new();

        let missing = block_on(files.owner_events(OwnerInput::Stored { trie: &trie, slug: &slug }, &cancellation));
        assert_eq!(missing.err().map(|error| error.category()), Some(AnomalyCategory::NotFound));

        files.put_object(trie.data_key(&slug).unwrap(), Bytes::from_static(b"stored events"));
        files.put_local("/lane/input.arrow", Bytes::from_static(b"local events"));
        let stored = block_on(files.owner_events(OwnerInput::Stored { trie: &trie, slug: &slug }, &cancellation)).unwrap();
        assert_eq!(read_all(stored), b"stored events");
        let local = block_on(files.owner_events(OwnerInput::Local(Path::new("/lane/input.arrow")), &cancellation)).unwrap();
        assert_eq!(read_all(local), b"local events");

        cancellation.cancel();
        assert!(block_on(files.owner_events(OwnerInput::Local(Path::new("/lane/input.arrow")), &cancellation)).is_err());
    }

    #[test]
    fn memory_media_store_a_section_under_a_fresh_name_and_publish_it_onto_its_trie() {
        let table = TableRef::new("public", "orders");
        let entry = TableEntry::new(7, table.clone()).unwrap();
        let key = TrieKey::l0(Version(4)).unwrap();
        let descriptor = publication::File {
            data: object(1001),
            metadata: object(1002),
            trie_key: Some(key.to_string()),
            ..Default::default()
        };
        let catalog = TrieCatalog::default()
            .with_live_tries(table.clone(), [CatalogTrie::published(&descriptor).unwrap()], Timestamp(0))
            .unwrap();
        let record = ArtefactRecord {
            kind: Some("ordered-index".into()),
            definition_ordinal: Some(16_390),
            encoding: Some("oi16".into()),
            definition_version: Some(1),
            ..Default::default()
        };
        let files = MemorySectionFiles::default();
        let publisher = Recording::default();
        let tries = [key.clone()];

        let decision = block_on(files.publish(
            Bytes::from_static(b"section"),
            SectionPublication {
                publisher: &publisher,
                catalog: &TriePublication(&catalog),
                entry: &entry,
                base: Version(3),
                tries: &tries,
                record: record.clone(),
            },
        ))
        .unwrap();
        assert_eq!(decision, Decision::Applied);
        let published = publisher.0.lock().unwrap().pop().unwrap();
        let derivation = &published.derivations()[0];
        assert_eq!(derivation.trie(), name(1001), "the derivation extends the trie's data object");
        let (fresh, artefact) = &derivation.artefacts()[0];
        assert_eq!(artefact.metadata.as_ref(), Some(&record));
        let stored = ObjectKey::new(published_object_key(*fresh).unwrap()).unwrap();
        assert_eq!(files.object(&stored).as_deref(), Some(&b"section"[..]));
        assert!(published.retirements().is_empty());

        let mut extended = descriptor.clone();
        extended.artefacts.push(artefact.clone());
        let rebuilt_over = TrieCatalog::default()
            .with_live_tries(table, [CatalogTrie::published(&extended).unwrap()], Timestamp(0))
            .unwrap();
        block_on(files.publish(
            Bytes::from_static(b"rebuilt"),
            SectionPublication {
                publisher: &publisher,
                catalog: &TriePublication(&rebuilt_over),
                entry: &entry,
                base: Version(4),
                tries: &tries,
                record,
            },
        ))
        .unwrap();
        let rebuilt = publisher.0.lock().unwrap().pop().unwrap();
        assert_eq!(rebuilt.retirements(), [Retirement::File(*fresh)]);
        assert_ne!(rebuilt.derivations()[0].artefacts()[0].0, *fresh);
    }
}

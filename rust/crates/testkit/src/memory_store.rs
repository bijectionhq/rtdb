/// Defines the fixture against the caller’s store types, including crate-local types in unit tests.
#[macro_export]
macro_rules! memory_store_fixture {
    () => {
        use rtdb_store::ObjectStore as _;
        use std::{collections::BTreeMap, path::Path, sync::{Arc, OnceLock}};

        use async_trait::async_trait;
        use bytes::Bytes;
        use parking_lot::RwLock;
        use rtdb_columnar::page_layout::ObjectForm;
        use rtdb_store::{DeleteOutcome, ObjectRead, Condition, PutOutcome, Tag, StoredObject, digest_mismatch, sha256, wrong_size};
        use rtdb_blob::{error::Error, key::ObjectKey, error::Result};
        use rtdb_unit_store::{ObjectStore, ReservedReads, StoredUnit, ledger::Ledger, object_store::checked_range};
        use rtdb_unit_store::unit_name::UnitName;

        #[derive(Default)]
        pub struct MemoryStore {
            objects: RwLock<BTreeMap<ObjectKey, Bytes>>,
            reclamation: OnceLock<Ledger>,
            lists: RwLock<BTreeMap<ObjectKey, u64>>,
            disable_row_reads: std::sync::atomic::AtomicBool,
        }

        impl MemoryStore {
            pub fn disable_row_reads(&self) {
                self.disable_row_reads.store(true, std::sync::atomic::Ordering::SeqCst);
            }

            pub fn list_count(&self, prefix: &str) -> u64 {
                self.lists.read().get(&ObjectKey::new(prefix).expect("a valid list prefix")).copied().unwrap_or_default()
            }
        }

        #[async_trait]
        impl rtdb_store::ObjectStore for MemoryStore {
            async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
                let objects = self.objects.read();
                let bytes = objects.get(key).ok_or_else(|| Error::MissingObject(key.to_string()))?;
                Ok(StoredObject { key: key.clone(), size: bytes.len() as u64 })
            }

            /// Memory has no cache to bypass, and the catalog digest is checked by the sealing layer above, which holds the
            /// read tiers: every whole read returns the stored bytes.
            async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
                if key.as_str().starts_with("~objects/") && self.disable_row_reads.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(Error::Remote { key: key.to_string(), message: "Row unit reads are disabled".into() });
                }
                let bytes = self.objects.read().get(key).cloned().ok_or_else(|| Error::MissingObject(key.to_string()))?;
                match read {
                    ObjectRead::Whole | ObjectRead::Sealed(_) | ObjectRead::Fresh => Ok(bytes),
                    ObjectRead::Expecting(expected) => {
                        if sha256(&bytes) != *expected { return Err(digest_mismatch(key)); }
                        Ok(bytes)
                    }
                    ObjectRead::FreshExact(length) => {
                        if bytes.len() != length { return Err(wrong_size(key, length)); }
                        Ok(bytes)
                    }
                    ObjectRead::Range(range) => Ok(bytes.slice(checked_range(key, range, bytes.len() as u64)?)),
                }
            }

            async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(Bytes, Tag)>> {
                Ok(self.objects.read().get(key).map(|bytes| (bytes.clone(), Tag::content(bytes))))
            }

            async fn put_if(&self, key: &ObjectKey, bytes: Bytes, condition: Condition) -> Result<PutOutcome> {
                let mut objects = self.objects.write();
                match (objects.get(key), condition) {
                    (Some(existing), Condition::AbsentOrIdentical) if existing == &bytes =>
                        return Ok(PutOutcome::Applied(Tag::content(existing))),
                    (None, Condition::Absent | Condition::AbsentOrIdentical) => {}
                    (Some(existing), Condition::Matches(tag)) if Tag::content(existing) == tag => {}
                    _ => return Ok(PutOutcome::Conflict),
                }
                let tag = Tag::content(&bytes);
                objects.insert(key.clone(), bytes);
                Ok(PutOutcome::Applied(tag))
            }

            async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
                let mut objects = self.objects.write();
                if objects.get(key).is_some_and(|bytes| &Tag::content(bytes) != tag) { return Ok(false); }
                objects.remove(key);
                Ok(true)
            }

            async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()> {
                let bytes = tokio::fs::read(source).await.map_err(|error| Error::Io { path: source.to_owned(), source: Arc::new(error) })?;
                self.put(key, Bytes::from(bytes)).await
            }

            async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
                if let Some(directory) = directory {
                    *self.lists.write().entry(directory.clone()).or_default() += 1;
                }
                Ok(self.objects.read().iter()
                    .filter(|(key, _)| directory.is_none_or(|directory| key.is_under(directory)))
                    .map(|(key, value)| StoredObject { key: key.clone(), size: value.len() as u64 }).collect())
            }

            async fn delete(&self, key: &ObjectKey) -> Result<()> {
                self.objects.write().remove(key);
                Ok(())
            }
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
                self.put_file(name.key(), source).await?;
                Ok(StoredUnit { sha256, length, sealed: None })
            }
        }

        impl ReservedReads for MemoryStore {
            // The map hands readers owned bytes before the atomic removal.
            fn permits_shared_read_cache(&self) -> bool { true }
        }

        #[async_trait]
        impl rtdb_unit_store::retirement::Retirement for MemoryStore {
            fn ledger(&self) -> rtdb_value::error::Result<Ledger> {
                Ok(self.reclamation.get_or_init(Ledger::memory).clone())
            }

            async fn delete_versions(&self, key: &ObjectKey, observer: rtdb_unit_store::retirement::DeletionObserver) -> Result<DeleteOutcome> {
                let outcome = if self.objects.write().remove(key).is_some() {
                    DeleteOutcome::Deleted
                } else {
                    DeleteOutcome::Absent
                };
                observer(outcome);
                Ok(outcome)
            }
        }
    };
}

memory_store_fixture!();

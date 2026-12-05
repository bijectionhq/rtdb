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
        use rtdb_store::{ObjectRead, Condition, PutOutcome, Tag, StoredObject, digest_mismatch, sha256, wrong_size};
        use rtdb_types::store::{Error, ObjectKey, Result};
        use rtdb_keys::storage::{ObjectStore, ReservedReads, StoredUnit, ledger::{Ledger, StoreLedgerRevision}, object_store::checked_range};
        use rtdb_keys::UnitName;
        use rtdb_types::kernel::Settled;

        #[derive(Default)]
        pub struct MemoryStore {
            objects: RwLock<BTreeMap<ObjectKey, Bytes>>,
            reclamation: OnceLock<Ledger>,
            lists: RwLock<BTreeMap<ObjectKey, u64>>,
        }

        impl MemoryStore {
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
            fn search_staging(&self) -> Option<&dyn rtdb_keys::storage::search_staging::SearchStaging> { Some(self) }
            fn reserved_reads(&self) -> &dyn ReservedReads { self }
            fn into_reserved_reads(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn ReservedReads> { self }
            fn retirement(&self) -> Option<&dyn rtdb_keys::storage::retirement::Retirement> { Some(self) }

            async fn latest_ledger_revision(&self, base: &ObjectKey) -> Result<Option<u64>> {
                let first = ObjectKey::new(format!("{base}/0000000000000000"))?;
                let last = ObjectKey::new(format!("{base}/ffffffffffffffff"))?;
                Ok(self
                    .objects
                    .read()
                    .range(first..=last)
                    .rev()
                    .find_map(|(key, _)| StoreLedgerRevision::parse(base.as_str(), key.as_str())))
            }
            async fn put_unit(&self, name: &UnitName, _form: ObjectForm, bytes: Bytes) -> Result<StoredUnit> { rtdb_keys::storage::raw_unit::put(self, name, bytes).await }
            async fn put_unit_file(&self, name: &UnitName, _form: ObjectForm, source: &Path) -> Result<StoredUnit> { rtdb_keys::storage::raw_unit::put_file(self, name, source).await }
        }

        #[async_trait::async_trait]
        impl rtdb_keys::storage::search_staging::SearchStaging for MemoryStore {
            async fn search_staging_owner(&self) -> rtdb_types::Result<Option<rtdb_types::search_staging::SearchStagingOwner>> { Ok(None) }
        }

        impl ReservedReads for MemoryStore {
            // The map hands readers owned bytes before the atomic removal.
            fn permits_shared_read_cache(&self) -> bool { true }
        }

        #[async_trait]
        impl rtdb_keys::storage::retirement::Retirement for MemoryStore {
            fn ledger(&self) -> rtdb_types::Result<Ledger> {
                Ok(self.reclamation.get_or_init(Ledger::memory).clone())
            }

            async fn reclaim_unreachable_object(&self, key: &ObjectKey) -> Result<bool> {
                self.delete(key).await?;
                Ok(true)
            }
            async fn delete_versions(&self, key: &ObjectKey, observer: rtdb_keys::storage::retirement::DeletionObserver) -> Result<Settled> {
                let outcome = if self.objects.write().remove(key).is_some() {
                    Settled::Deleted
                } else {
                    Settled::ConclusivelyAbsent
                };
                observer(outcome);
                Ok(outcome)
            }
        }
    };
}

memory_store_fixture!();

//! A version cursor stays with its provider. Only retirement can delete a listed version.
use std::{collections::BTreeSet, ops::Range, sync::Arc};

use async_trait::async_trait;
use bijection_object_store::{VersionCursor, VersionDeletion, VersionedObjects};
use bytes::Bytes;
use rtdb_value::position::{ObjectNamespace, PhysicalObjectVersion};

use super::{Driver, Provider, failure};
use crate::{
    BlobMeta, BlobStore, DEFAULT_LIST_PAGE_LIMIT, EraseOutcome, Error, ObjectKey, ReadContext, Result, StorageRoot, VersionContinuation,
    VersionEntry, VersionInventory, VersionPage,
};

#[async_trait]
pub trait VersionDriver: Driver {
    async fn versions(&self) -> Result<Arc<dyn VersionedObjects>>;
    fn check_selector(&self, _version: &str) -> Result<()> { Ok(()) }
}

pub(super) struct Inventory {
    pub(super) provider: Arc<Provider>,
    pub(super) driver: Arc<dyn VersionDriver>,
    pub(super) namespace: ObjectNamespace,
    pub(super) root: StorageRoot,
}

impl Inventory {
    fn rooted(&self, key: &ObjectKey) -> Result<ObjectKey> {
        match self.root.prefix() {
            Some(root) => root.join(key),
            None => Ok(key.clone()),
        }
    }
}

#[async_trait]
impl VersionInventory for Inventory {
    async fn observe_head(&self, key: &ObjectKey) -> Result<BlobMeta> {
        let mut meta = self.provider.head(&self.rooted(key)?, &ReadContext::foreground()).await?;
        meta.key = key.clone();
        Ok(meta)
    }

    async fn observe_read(&self, key: &ObjectKey, range: Option<Range<u64>>) -> Result<(Bytes, Option<PhysicalObjectVersion>)> {
        // A byte read supplies no version selector. A separate listing could name a later write.
        let bytes = self.provider.read(&self.rooted(key)?, range, &ReadContext::foreground()).await?;
        Ok((bytes, None))
    }

    async fn list_versions(
        &self, prefix: Option<&ObjectKey>, continuation: Option<&VersionContinuation>, limit: usize,
    ) -> Result<VersionPage> {
        let base = self.root.object_prefix(self.provider.prefix.as_ref().map(ObjectKey::as_str))?;
        let physical = ObjectKey::provider_directory_prefix(base.as_ref(), prefix)?.unwrap_or_default();
        let cursor = match continuation {
            None => None,
            Some(VersionContinuation::Cloud(cursor)) => Some(cursor.clone()),
            Some(VersionContinuation::Memory(_)) => return Err(Error::InvalidInventory { key: physical }),
        };
        let driver = self.driver.clone();
        let namespace = self.namespace.clone();
        self.provider.io.run_async(&ReadContext::foreground(), async move {
            let store = driver.versions().await?;
            let page = store.list_versions(&physical, cursor.as_ref(), limit).await.map_err(|e| failure(&physical, e))?;
            let mut entries = Vec::with_capacity(page.entries.len());
            let request = ObjectKey::new("inventory")?;
            for item in page.entries {
                let key = ObjectKey::from_provider_listing(Some(&item.key), base.as_ref(), Some(&physical), &request)?
                    .ok_or_else(|| Error::InvalidInventory { key: item.key.clone() })?;
                let version = PhysicalObjectVersion {
                    namespace: namespace.clone(), key: item.key, version: item.version,
                };
                entries.push(VersionEntry {
                    key, version, size: item.size, is_latest: item.is_latest, is_delete_marker: item.is_delete_marker,
                });
            }
            Ok(VersionPage { entries, next: page.next.map(VersionContinuation::Cloud) })
        }).await
    }
}

// Finish the traversal before deleting anything. Mutating a page can invalidate its continuation.
async fn targets(driver: &dyn VersionDriver, key: &str) -> Result<Vec<String>> {
    let mut cursors: Vec<VersionCursor> = Vec::new();
    let mut seen = BTreeSet::new();
    let mut versions = Vec::new();
    let mut current = None;
    loop {
        let store = driver.versions().await?;
        let page = store.list_versions(key, cursors.last(), DEFAULT_LIST_PAGE_LIMIT).await.map_err(|e| failure(key, e))?;
        for entry in page.entries {
            if !entry.key.starts_with(key) || !seen.insert((entry.key.clone(), entry.version.clone())) {
                return Err(Error::InvalidInventory { key: entry.key });
            }
            if entry.key == key {
                driver.check_selector(&entry.version)?;
                if entry.is_latest == Some(true) {
                    if current.replace(entry.version).is_some() {
                        return Err(Error::InvalidInventory { key: key.into() });
                    }
                } else {
                    versions.push(entry.version);
                }
            }
        }
        let Some(next) = page.next else {
            // Keep the live value or delete marker in place while retiring older versions.
            versions.extend(current);
            return Ok(versions);
        };
        if cursors.contains(&next) { return Err(Error::InvalidInventory { key: key.into() }); }
        cursors.push(next);
    }
}

pub(super) async fn erase(driver: &dyn VersionDriver, key: &str) -> Result<EraseOutcome> {
    let versions = targets(driver, key).await?;
    if versions.is_empty() { return Ok(EraseOutcome::Settled); }
    let mut changed = false;
    for version in versions {
        let classify = |error: Error| if changed { error.after_change() } else { error };
        let store = driver.versions().await.map_err(classify)?;
        match store.delete_version(key, &version).await.map_err(|e| classify(failure(key, e)))? {
            VersionDeletion::Accepted => changed = true,
            VersionDeletion::Missing => {}
        }
    }
    if !targets(driver, key).await.map_err(|e| if changed { e.after_change() } else { e })?.is_empty() {
        return Err(Error::Remote { key: key.into(), message: "Versions remain after retirement".into() });
    }
    Ok(EraseOutcome::Settled)
}

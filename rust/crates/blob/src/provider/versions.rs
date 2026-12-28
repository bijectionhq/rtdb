//! A version cursor stays with its provider. Only retirement can delete a listed version.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod versions_w51_step;

use std::{collections::BTreeSet, ops::Range, sync::Arc};

use async_trait::async_trait;
use bijection_object_store::{VersionCursor, VersionDeletion, VersionedObjects};
use bytes::Bytes;
use rtdb_storage_encoding::position::{ObjectNamespace, PhysicalObjectVersion};
use versions_w51_step::{Placement, after_deletion, deletion_order, fresh_cursor};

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

#[async_trait]
impl VersionInventory for Inventory {
    async fn observe_head(&self, key: &ObjectKey) -> Result<BlobMeta> {
        let mut meta = self.provider.head(&self.root.qualify(key)?, &ReadContext::foreground()).await?;
        meta.key = key.clone();
        Ok(meta)
    }

    async fn observe_read(&self, key: &ObjectKey, range: Option<Range<u64>>) -> Result<(Bytes, Option<PhysicalObjectVersion>)> {
        // A byte read supplies no version selector. A separate listing could name a later write.
        let bytes = self.provider.read(&self.root.qualify(key)?, range, &ReadContext::foreground()).await?;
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

#[derive(Default)]
struct RetirementTargets {
    seen: BTreeSet<(String, String)>,
    older: Vec<String>,
    current: Option<String>,
}

impl RetirementTargets {
    fn record(
        &mut self, key: &str, name: String, version: String, latest: Option<bool>,
        check_selector: impl FnOnce(&str) -> Result<()>,
    ) -> Result<()> {
        let in_prefix = name.starts_with(key);
        let fresh = in_prefix && self.seen.insert((name.clone(), version.clone()));
        let selected = versions_w51_step::select_target(in_prefix, name == key, fresh)
            .map_err(|()| Error::InvalidInventory { key: name })?;
        if !selected { return Ok(()); }
        check_selector(&version)?;
        match versions_w51_step::placement(latest, self.current.is_some()) {
            Placement::Older => self.older.push(version),
            Placement::Current => self.current = Some(version),
            Placement::DuplicateCurrent => return Err(Error::InvalidInventory { key: key.into() }),
        }
        Ok(())
    }
}

// Finish the traversal before deleting anything. Mutating a page can invalidate its continuation.
async fn targets(driver: &dyn VersionDriver, key: &str) -> Result<Vec<String>> {
    let mut cursors: Vec<VersionCursor> = Vec::new();
    let mut targets = RetirementTargets::default();
    loop {
        let store = driver.versions().await?;
        let page = store.list_versions(key, cursors.last(), DEFAULT_LIST_PAGE_LIMIT).await.map_err(|e| failure(key, e))?;
        for entry in page.entries {
            targets.record(key, entry.key, entry.version, entry.is_latest, |version| driver.check_selector(version))?;
        }
        let Some(next) = page.next else {
            return Ok(deletion_order(targets.older, targets.current));
        };
        let repeated = cursors.contains(&next);
        cursors.push(fresh_cursor(next, repeated).map_err(|()| Error::InvalidInventory { key: key.into() })?);
    }
}

pub(super) async fn erase(driver: &dyn VersionDriver, key: &str) -> Result<EraseOutcome> {
    let versions = targets(driver, key).await?;
    if versions.is_empty() { return Ok(EraseOutcome::Settled); }
    let mut changed = false;
    for version in versions {
        let classify = |error: Error| if changed { error.after_change() } else { error };
        let store = driver.versions().await.map_err(classify)?;
        let accepted = match store.delete_version(key, &version).await.map_err(|e| classify(failure(key, e)))? {
            VersionDeletion::Accepted => true,
            VersionDeletion::Missing => false,
        };
        changed = after_deletion(changed, accepted);
    }
    if !targets(driver, key).await.map_err(|e| if changed { e.after_change() } else { e })?.is_empty() {
        return Err(Error::Remote { key: key.into(), message: "Versions remain after retirement".into() });
    }
    Ok(EraseOutcome::Settled)
}

#[cfg(test)]
mod tests {
    use super::{Error, RetirementTargets, after_deletion, deletion_order, fresh_cursor};

    #[test]
    fn retirement_rejects_repeated_cursors_and_keeps_prior_deletions() {
        assert_eq!(fresh_cursor("next", false), Ok("next"));
        assert_eq!(fresh_cursor("first", true), Err(()));
        assert_eq!(deletion_order(vec!["v2", "v1"], None), ["v2", "v1"]);
        assert!(!after_deletion(false, false));
        let changed = after_deletion(false, true);
        assert!(changed);
        assert!(after_deletion(changed, false));
        assert!(after_deletion(changed, true));
    }

    #[test]
    fn only_exact_versions_are_checked_and_the_current_one_retires_last() {
        let mut targets = RetirementTargets::default();
        targets.record("a", "ab".into(), "v3".into(), Some(true), |_| panic!()).unwrap();
        for (version, latest) in [("v3", Some(true)), ("v1", None), ("v2", Some(false))] {
            targets.record("a", "a".into(), version.into(), latest, |selector| {
                assert_eq!(selector, version);
                Ok(())
            }).unwrap();
        }
        assert_eq!(deletion_order(targets.older, targets.current), ["v1", "v2", "v3"]);
    }

    #[test]
    fn malformed_inventory_and_selector_failures_stop_retirement() {
        let mut targets = RetirementTargets::default();
        targets.record("a", "ab".into(), "v".into(), None, |_| panic!()).unwrap();
        for name in ["ab", "b"] {
            let result = targets.record("a", name.into(), "v".into(), None, |_| panic!());
            assert!(matches!(result, Err(Error::InvalidInventory { key }) if key == name));
        }
        targets.record("a", "a".into(), "v1".into(), Some(true), |_| Ok(())).unwrap();
        let refused = targets.record("a", "a".into(), "v2".into(), Some(true), |_| Err(Error::IoLaneFull));
        assert!(matches!(refused, Err(Error::IoLaneFull)));
        let duplicate = targets.record("a", "a".into(), "v3".into(), Some(true), |_| Ok(()));
        assert!(matches!(duplicate, Err(Error::InvalidInventory { key }) if key == "a"));
    }
}

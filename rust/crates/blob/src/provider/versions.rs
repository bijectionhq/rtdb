//! A version cursor stays with its provider. Only retirement can delete a listed version.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod versions_w51_step;

use std::collections::BTreeSet;

use rtdb_unit_contract::{Error, Result};
use versions_w51_step::Placement;
#[cfg(any(test, feature = "s3", feature = "gcs", feature = "azure"))]
use versions_w51_step::{after_deletion, deletion_order, fresh_cursor};

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
use {
    std::{ops::Range, sync::Arc},
    async_trait::async_trait,
    bijection_object_store::{ObjectStore, ObjectVersion, VersionCursor, VersionDeletion, VersionedObjects},
    bytes::Bytes,
    rtdb_storage_encoding::position::{ObjectNamespace, PhysicalObjectVersion},
    rtdb_unit_contract::{ObjectKey, StorageRoot},
    super::{Provider, failure},
    crate::{
        BlobMeta, BlobStore, DEFAULT_LIST_PAGE_LIMIT, EraseOutcome, ReadContext,
        VersionContinuation, VersionEntry, VersionInventory, VersionPage,
    },
};

/// The same admitted bucket supplies byte operations and version selectors.
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
pub trait VersionedStore: ObjectStore + VersionedObjects {}
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
impl<T: ObjectStore + VersionedObjects> VersionedStore for T {}

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
#[derive(Clone)]
pub enum History {
    Current,
    /// GCS may still hold older generations after versioning is disabled.
    #[cfg(feature = "gcs")]
    Generations,
    Versions(ObjectNamespace),
}

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
#[derive(Clone)]
pub enum Source {
    #[cfg(feature = "s3")]
    S3 {
        objects: Arc<bijection_object_store::s3::S3Objects>,
        precondition: fn(&crate::Tag) -> Result<()>,
        selector: fn(&str) -> Result<()>,
    },
    /// Refresh the workload token inside I/O admission, retaining the pinned pool.
    #[cfg(any(feature = "gcs", feature = "azure"))]
    Bearer(Arc<dyn Fn() -> futures::future::BoxFuture<'static, Result<Arc<dyn VersionedStore>>> + Send + Sync>),
}

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
impl Source {
    pub(super) async fn current(&self) -> Result<Arc<dyn VersionedStore>> {
        match self {
            #[cfg(feature = "s3")]
            Self::S3 { objects, .. } => Ok(objects.clone()),
            #[cfg(any(feature = "gcs", feature = "azure"))]
            Self::Bearer(open) => open().await,
        }
    }

    fn check_selector(&self, _version: &str) -> Result<()> {
        match self {
            #[cfg(feature = "s3")]
            Self::S3 { selector, .. } => selector(_version),
            #[cfg(any(feature = "gcs", feature = "azure"))]
            Self::Bearer(_) => Ok(()),
        }
    }
}

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
pub(super) struct Inventory {
    pub(super) provider: Arc<Provider>,
    pub(super) source: Source,
    pub(super) namespace: ObjectNamespace,
    pub(super) root: StorageRoot,
}

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
fn cloud_cursor(continuation: Option<&VersionContinuation>, physical: &str) -> Result<Option<VersionCursor>> {
    match continuation {
        None => Ok(None),
        Some(VersionContinuation::Cloud(cursor)) => Ok(Some(cursor.clone())),
        Some(VersionContinuation::Memory(_)) => Err(Error::InvalidInventory { key: physical.into() }),
    }
}

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
fn listed_versions(
    mut items: Vec<ObjectVersion>, base: Option<&ObjectKey>, physical: &str, namespace: ObjectNamespace,
) -> Result<Vec<VersionEntry>> {
    let mut entries = Vec::with_capacity(items.len());
    let Some(last) = items.pop() else { return Ok(entries) };
    let request = ObjectKey::new("inventory")?;
    let project = |item: ObjectVersion, namespace| {
        let Some(key) = ObjectKey::from_provider_listing(Some(&item.key), base, Some(physical), &request)? else {
            return Err(Error::InvalidInventory { key: item.key });
        };
        let version = PhysicalObjectVersion { namespace, key: item.key, version: item.version };
        Ok(VersionEntry {
            key, version, size: item.size, is_latest: item.is_latest, is_delete_marker: item.is_delete_marker,
        })
    };
    for item in items { entries.push(project(item, namespace.clone())?); }
    entries.push(project(last, namespace)?);
    Ok(entries)
}

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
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
        let cursor = cloud_cursor(continuation, &physical)?;
        let source = self.source.clone();
        let namespace = self.namespace.clone();
        self.provider.io.run_async(&ReadContext::foreground(), async move {
            let store = source.current().await?;
            let page = store.list_versions(&physical, cursor.as_ref(), limit).await.map_err(|e| failure(&physical, e))?;
            let entries = listed_versions(page.entries, base.as_ref(), &physical, namespace)?;
            Ok(VersionPage { entries, next: page.next.map(VersionContinuation::Cloud) })
        }).await
    }
}

struct RetirementTargets<'a> {
    key: &'a str,
    // Within this traversal the suffix and version uniquely identify a physical entry.
    seen: BTreeSet<(String, String)>,
    older: Vec<String>,
    current: Option<String>,
}

impl<'a> RetirementTargets<'a> {
    fn new(key: &'a str) -> Self {
        Self { key, seen: BTreeSet::new(), older: Vec::new(), current: None }
    }

    fn record(
        &mut self, name: String, version: String, latest: Option<bool>,
        check_selector: impl FnOnce(&str) -> Result<()>,
    ) -> Result<()> {
        let suffix = name.strip_prefix(self.key);
        let exact = suffix == Some("");
        let selector = exact.then(|| version.clone());
        let fresh = suffix.is_some_and(|rest| self.seen.insert((rest.to_owned(), version)));
        let selected = versions_w51_step::select_target(suffix.is_some(), exact, fresh)
            .map_err(|()| Error::InvalidInventory { key: name })?;
        let Some(version) = selector.filter(|_| selected) else { return Ok(()) };
        check_selector(&version)?;
        match versions_w51_step::placement(latest, self.current.is_some()) {
            Placement::Older => self.older.push(version),
            Placement::Current => self.current = Some(version),
            Placement::DuplicateCurrent => return Err(Error::InvalidInventory { key: self.key.into() }),
        }
        Ok(())
    }
}

// Finish the traversal before deleting anything. Mutating a page can invalidate its continuation.
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
async fn targets(source: &Source, key: &str) -> Result<Vec<String>> {
    let mut cursors: Vec<VersionCursor> = Vec::new();
    let mut targets = RetirementTargets::new(key);
    loop {
        let store = source.current().await?;
        let page = store.list_versions(key, cursors.last(), DEFAULT_LIST_PAGE_LIMIT).await.map_err(|e| failure(key, e))?;
        for entry in page.entries {
            targets.record(entry.key, entry.version, entry.is_latest, |version| source.check_selector(version))?;
        }
        let Some(next) = page.next else {
            return Ok(deletion_order(targets.older, targets.current));
        };
        let repeated = cursors.contains(&next);
        cursors.push(fresh_cursor(next, repeated).map_err(|()| Error::InvalidInventory { key: key.into() })?);
    }
}

/// An error after an accepted deletion leaves the outcome unknown.
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
fn told_after(changed: bool, error: Error) -> Error { if changed { error.after_change() } else { error } }

/// Whether the provider accepted the deletion of a version that it still had.
#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
async fn retire_version(source: &Source, key: &str, version: &str) -> Result<bool> {
    let store = source.current().await?;
    match store.delete_version(key, version).await.map_err(|e| failure(key, e))? {
        VersionDeletion::Accepted => Ok(true),
        VersionDeletion::Missing => Ok(false),
    }
}

#[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
pub(super) async fn erase(source: &Source, key: &str) -> Result<EraseOutcome> {
    let versions = targets(source, key).await?;
    if versions.is_empty() { return Ok(EraseOutcome::Settled); }
    let mut changed = false;
    for version in versions {
        let accepted = retire_version(source, key, &version).await.map_err(|error| told_after(changed, error))?;
        changed = after_deletion(changed, accepted);
    }
    if !targets(source, key).await.map_err(|error| told_after(changed, error))?.is_empty() {
        return Err(Error::Remote { key: key.into(), message: "Versions remain after retirement".into() });
    }
    Ok(EraseOutcome::Settled)
}

#[cfg(test)]
mod tests {
    use super::{Error, RetirementTargets, after_deletion, deletion_order, fresh_cursor};

    #[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
    #[test]
    fn version_pages_move_the_last_namespace_and_validate_the_final_name() {
        use super::{ObjectKey, ObjectNamespace, ObjectVersion, listed_versions};

        let root = ObjectKey::new("cell").unwrap();
        let prefix = "cell/dir/";
        let namespace = || ObjectNamespace { bucket: "bucket".into(), endpoint: None, region: Some("region".into()) };
        let item = |name: &str, version: &str, marker| ObjectVersion {
            key: name.into(), version: version.into(), size: 3, is_latest: Some(marker), is_delete_marker: marker,
        };
        let first = item("cell/dir/a", "v1", false);
        let last = item("cell/dir/a", "v2", true);
        for items in [vec![], vec![last.clone()], vec![first.clone(), last.clone()]] {
            let scope = namespace();
            let address = scope.bucket.as_ptr();
            let entries = listed_versions(items.clone(), Some(&root), prefix, scope).unwrap();
            assert_eq!(entries.len(), items.len());
            for (entry, expected) in entries.iter().zip(items) {
                assert_eq!(entry.key.as_str(), "dir/a");
                assert_eq!(entry.version.namespace, namespace());
                assert_eq!(entry.version.key, expected.key);
                assert_eq!(entry.version.version, expected.version);
                assert_eq!(entry.is_latest, expected.is_latest);
                assert_eq!(entry.is_delete_marker, expected.is_delete_marker);
            }
            if let Some(entry) = entries.last() { assert_eq!(entry.version.namespace.bucket.as_ptr(), address); }
        }
        for name in ["cell/dir-other/a", "cell/dir/../b"] {
            assert!(listed_versions(vec![first.clone(), item(name, "v2", true)], Some(&root), prefix, namespace()).is_err());
        }
    }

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
        let mut targets = RetirementTargets::new("a");
        targets.record("ab".into(), "v3".into(), Some(true), |_| panic!()).unwrap();
        for (version, latest) in [("v3", Some(true)), ("v1", None), ("v2", Some(false))] {
            targets.record("a".into(), version.into(), latest, |selector| {
                assert_eq!(selector, version);
                Ok(())
            }).unwrap();
        }
        assert_eq!(deletion_order(targets.older, targets.current), ["v1", "v2", "v3"]);
    }

    #[test]
    fn retirement_keeps_only_suffixes_and_moves_sibling_versions_into_duplicate_detection() {
        let key = "é".repeat(256);
        let mut targets = RetirementTargets::new(&key);
        let other = format!("{key}/tail");
        let version = "opaque".to_owned();
        let start = version.as_ptr();
        targets.record(other.clone(), version, None, |_| panic!()).unwrap();
        let (suffix, recorded) = targets.seen.first().unwrap();
        assert_eq!(suffix, "/tail");
        assert_eq!(recorded.as_ptr(), start);
        targets.record(key.clone(), "opaque".into(), Some(true), |_| Ok(())).unwrap();
        targets.record(format!("{key}é"), "opaque".into(), Some(true), |_| panic!()).unwrap();
        for repeated in [&other, &key] {
            let result = targets.record(repeated.to_owned(), "opaque".into(), None, |_| panic!());
            assert!(matches!(result, Err(Error::InvalidInventory { key }) if &key == repeated));
        }
        assert_eq!(deletion_order(targets.older, targets.current), ["opaque"]);
    }

    #[test]
    fn malformed_inventory_and_selector_failures_stop_retirement() {
        let mut targets = RetirementTargets::new("a");
        targets.record("ab".into(), "v".into(), None, |_| panic!()).unwrap();
        for name in ["ab", "b"] {
            let result = targets.record(name.into(), "v".into(), None, |_| panic!());
            assert!(matches!(result, Err(Error::InvalidInventory { key }) if key == name));
        }
        targets.record("a".into(), "v1".into(), Some(true), |_| Ok(())).unwrap();
        let refused = targets.record("a".into(), "v2".into(), Some(true), |_| Err(Error::IoLaneFull));
        assert!(matches!(refused, Err(Error::IoLaneFull)));
        let duplicate = targets.record("a".into(), "v3".into(), Some(true), |_| Ok(()));
        assert!(matches!(duplicate, Err(Error::InvalidInventory { key }) if key == "a"));
    }
}

//! What a root retires and adds relative to the root it supersedes (IDEAL §5 GC step 1, SHARD-v2 §2 K11).
//!
//! A writer records it, create-only, before the `RootPublish` that names the root, so collection deletes the pages and files
//! the older root alone reached once no retained root, pin or lease reaches them. One function answers it for every root a
//! database publishes: a database of one shard publishes its own image, and a root of roots publishes its own image and, for
//! every shard whose listed root changed, the difference of the two shard images, since the root of roots is what reaches each
//! shard root's pages and files. A shard whose root is listed and then superseded therefore retires what the older listed root
//! reached under the root of roots that lists its successor, which is when no later root reaches it.

use std::collections::BTreeSet;

use rtdb_blob::key::ObjectKey;
use rtdb_keys::lineage::ObjectNameKey;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{error::Result, object::{ObjectName, ObjectRef, published_object_key}};

use crate::catalog::{BoundedCatalog, ShardRoot, root_key};
use crate::history::StagingPageReader;

/// The object keys a root retires and adds relative to the root it supersedes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RootChanges {
    pub retired: BTreeSet<ObjectKey>,
    pub added: BTreeSet<ObjectKey>,
}

fn published(names: BTreeSet<ObjectName>) -> Result<BTreeSet<ObjectKey>> {
    names.into_iter().map(|name| Ok(ObjectKey::new(published_object_key(name)?)?)).collect()
}

/// The staging objects `catalog`'s head image reaches: its directory pages, part bodies and receipts.
async fn staging(catalog: &BoundedCatalog, store: &UnitStore) -> Result<BTreeSet<ObjectKey>> {
    match catalog.head_image()? {
        Some(head) => head.staging_root().reachable_objects(&StagingPageReader::new(store)).await,
        None => Ok(BTreeSet::new()),
    }
}

/// What `next` retires and adds of one image, without its own top page: its pages, its published objects and the staging
/// objects its head names.
async fn image_changes(since: &BoundedCatalog, next: &BoundedCatalog, store: &UnitStore, into: &mut RootChanges) -> Result<()> {
    let changes = since.changes_to(next).await?;
    into.retired.extend(changes.retired_pages);
    into.retired.extend(published(changes.retired_objects)?);
    into.added.extend(changes.added_pages);
    into.added.extend(published(changes.added_objects)?);
    let (old, new) = (staging(since, store).await?, staging(next, store).await?);
    into.retired.extend(old.difference(&new).cloned());
    into.added.extend(new.difference(&old).cloned());
    Ok(())
}

/// What `root`, the top page of `catalog`, retires and adds relative to `since`, the image of `previous`, the root it supersedes.
///
/// Pages and files go by [`BoundedCatalog::changes_to`], the staging objects by what each head's staging root reaches, and the
/// superseded top page is retired. For every shard `since` and `catalog` list under another root, the two shard images are
/// compared the same way and the two shard top pages are retired and added; a shard listed by one image alone is compared
/// against the empty image of its catalog id. A catalog that lists no shard root is compared as a database of one shard always
/// was, so its records are those they were.
pub async fn root_changes(
    since: &BoundedCatalog, catalog: &BoundedCatalog, previous: Option<ObjectRef>, root: &ObjectRef, names: &ObjectNameKey,
    store: &UnitStore,
) -> Result<RootChanges> {
    let mut changes = RootChanges::default();
    image_changes(since, catalog, store, &mut changes).await?;
    if let Some(previous) = previous.filter(|previous| previous != root) {
        changes.retired.insert(root_key(&previous, names)?);
    }
    changes.added.insert(root_key(root, names)?);
    let listed = |roots: &[ShardRoot], shard| roots.iter().find(|listed| listed.shard == shard).cloned();
    let shards: BTreeSet<_> = since.shard_roots().iter().chain(catalog.shard_roots()).map(|listed| listed.shard).collect();
    for shard in shards {
        let (was, is) = (listed(since.shard_roots(), shard), listed(catalog.shard_roots(), shard));
        if was.as_ref().map(|listed| listed.root) == is.as_ref().map(|listed| listed.root) {
            continue;
        }
        let old = match &was { Some(listed) => Some(since.install_listed(listed.root).await?), None => None };
        let new = match &is { Some(listed) => Some(catalog.install_listed(listed.root).await?), None => None };
        let (old, new) = match (old, new) {
            (Some(old), Some(new)) => (old, new),
            (Some(old), None) => { let empty = old.empty_fork_image(); (old, empty) }
            (None, Some(new)) => (new.empty_fork_image(), new),
            (None, None) => continue,
        };
        image_changes(&old, &new, store, &mut changes).await?;
        if let Some(listed) = &was {
            changes.retired.insert(root_key(&listed.root, names)?);
        }
        if let Some(listed) = &is {
            changes.added.insert(root_key(&listed.root, names)?);
        }
    }
    Ok(changes)
}

//! What a root retires and adds relative to the root it supersedes (IDEAL §5 GC step 1, SHARD-v2 §2 K11).
//!
//! A writer records it, create-only, before the `RootPublish` that names the root, so collection deletes the pages and files
//! the older root alone reached once no retained root, pin or lease reaches them. One function answers it for every root a
//! database publishes: a database of one shard publishes its own image, and a root of roots publishes its own image and, for
//! every shard whose listed root changed, the difference of the two shard images, since the root of roots is what reaches each
//! shard root's pages and files. A shard whose root is listed and then superseded therefore retires what the older listed root
//! reached under the root of roots that lists its successor, which is when no later root reaches it.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_blob::key::ObjectKey;
use rtdb_keys::lineage::ObjectNameKey;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{error::Result, object::{ObjectName, ObjectRef, published_object_key}};

use crate::catalog::{BoundedCatalog, root_key};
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
    catalog.staging_image()?.reachable_objects(&StagingPageReader::new(store)).await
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
/// was, so its records are those they were. Where either image lists a shard root, nothing any image of `catalog` reaches is
/// retired (`reached_by_every_image`).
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
    let mut listings: BTreeMap<_, _> = since.root_slots().map(|(slot, root)| (slot, (Some(root), None))).collect();
    for (slot, root) in catalog.root_slots() {
        listings.entry(slot).or_default().1 = Some(root);
    }
    for (was, is) in listings.into_values() {
        if was == is {
            continue;
        }
        let old = match was { Some(root) => Some(since.install_listed(root).await?), None => None };
        let new = match is { Some(root) => Some(catalog.install_listed(root).await?), None => None };
        let (old, new) = match (old, new) {
            (Some(old), Some(new)) => (old, new),
            (Some(old), None) => { let empty = old.empty_fork_image(); (old, empty) }
            (None, Some(new)) => (new.empty_fork_image(), new),
            (None, None) => continue,
        };
        image_changes(&old, &new, store, &mut changes).await?;
        if let Some(root) = &was {
            changes.retired.insert(root_key(root, names)?);
        }
        if let Some(root) = &is {
            changes.added.insert(root_key(root, names)?);
        }
    }
    if since.listed_roots().len() != 0 || catalog.listed_roots().len() != 0 {
        let reached = reached_by_every_image(catalog, store).await?;
        changes.retired.retain(|key| !reached.contains(key));
    }
    Ok(changes)
}

/// Everything `catalog`, a root of roots, reaches across home's image and every shard image it lists, without the top pages.
///
/// Each image is diffed on its own above, but the images of one root of roots share objects: a shard split off another lists
/// the giver's files and pages by reference, and a merge re-admits the merged shard's files at home. An object one image
/// dropped is retired only where no image of the new root of roots still reaches it (SHARD-v2 §2, K11); the root whose
/// images all stop reaching it retires it.
async fn reached_by_every_image(catalog: &BoundedCatalog, store: &UnitStore) -> Result<BTreeSet<ObjectKey>> {
    let mut reached = RootChanges::default();
    image_changes(&catalog.empty_fork_image(), catalog, store, &mut reached).await?;
    for root in catalog.listed_roots() {
        let image = catalog.install_listed(root).await?;
        image_changes(&image.empty_fork_image(), &image, store, &mut reached).await?;
    }
    Ok(reached.added)
}

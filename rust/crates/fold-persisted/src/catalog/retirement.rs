//! What a root retires and adds relative to the root it supersedes.
//!
//! The writer records the difference before publishing the root.
//! Collection deletes a retired page or file once no retained root, pin or lease reaches it.

use std::collections::BTreeSet;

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

/// The pages, files and staging objects this catalog adds or retires relative to its previous root.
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
    Ok(changes)
}

//! What a root retires and adds relative to the root it supersedes.
//!
//! The writer records the difference before publishing the root.
//! Collection deletes a retired page or file once no retained root, pin or lease reaches it.

#[path = "retirement_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retirement_step;
use retirement_step as step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_unit_contract::key::ObjectKey;
use rtdb_keys::{lineage::ObjectNameKey, names::UnitSeal};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::object::{ObjectName, ObjectRef, published_object_key};
use rtdb_value::error::Result;

use rtdb_catalog::page_names::root_key;
use crate::catalog::BoundedCatalog;
use crate::history::StagingPageReader;

/// The object keys a root retires and adds relative to the root it supersedes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RootChanges {
    pub retired: BTreeSet<ObjectKey>,
    pub added: BTreeSet<ObjectKey>,
    /// What the superseded root records that the retired files are sealed under. Its own pages record no seal.
    pub seals: BTreeMap<ObjectKey, UnitSeal>,
}

fn published(names: BTreeSet<ObjectName>) -> Result<BTreeSet<ObjectKey>> {
    names.into_iter().map(|name| Ok(ObjectKey::new(published_object_key(name)?)?)).collect()
}

fn collect_run_objects(entry: rtdb_catalog::ColdRunEntry, keys: &mut BTreeSet<ObjectKey>) -> Result<()> {
    match step::run_objects(entry.source, entry.data_key, entry.meta_key) {
        step::RunObjects::Source(source) => {
            for key in source.file()?.physical_keys() {
                keys.insert(key?);
            }
        }
        step::RunObjects::Standalone(data, meta) => {
            keys.insert(data);
            keys.insert(meta);
        }
    }
    Ok(())
}

/// All object keys referenced by a cold archive index: its manifests and every physical object of their runs.
async fn cold_archive_objects(index: &crate::history::ColdArchiveIndex, store: &UnitStore) -> Result<BTreeSet<ObjectKey>> {
    let mut keys = BTreeSet::new();
    for archive in index.tables().values() {
        for summary in &archive.manifests {
            keys.insert(summary.manifest_key.clone());
            let bytes = store.read_object(&summary.manifest_key, rtdb_store::ObjectRead::Whole).await?;
            let manifest = rtdb_catalog::ColdManifest::decode(&bytes)?;
            for entry in manifest.entries {
                collect_run_objects(entry, &mut keys)?;
            }
        }
    }
    Ok(keys)
}

/// What `next` retires and adds of one image, without its own top page: its pages, its published objects, its cold
/// archive manifests and runs, and the staging objects its head names.
async fn image_changes(since: &BoundedCatalog, next: &BoundedCatalog, store: &UnitStore, into: &mut RootChanges) -> Result<()> {
    let changes = since.changes_to(next).await?;
    into.retired.extend(changes.retired_pages);
    into.retired.extend(published(changes.retired_objects)?);
    for (name, seal) in changes.retired_seals {
        into.seals.insert(ObjectKey::new(published_object_key(name)?)?, seal);
    }
    into.added.extend(changes.added_pages);
    into.added.extend(published(changes.added_objects)?);
    let (old_cold, new_cold) = (since.cold_archive_image()?, next.cold_archive_image()?);
    if old_cold != new_cold {
        let (old, new) = (cold_archive_objects(&old_cold, store).await?, cold_archive_objects(&new_cold, store).await?);
        into.retired.extend(old.difference(&new).cloned());
        into.added.extend(new.difference(&old).cloned());
    }
    let (old, new) = (since.staging_image()?, next.staging_image()?);
    if old == new { return Ok(()); }
    let pages = StagingPageReader::new(store);
    let (old, new) = (old.reachable_objects(&pages).await?, new.reachable_objects(&pages).await?);
    into.retired.extend(old.difference(&new).cloned());
    into.added.extend(new.difference(&old).cloned());
    Ok(())
}

fn identity(root: &ObjectRef) -> step::Root {
    step::identity(root.name.space.bytes(), root.name.seq, root.digest)
}

/// The pages, files and staging objects this catalog adds or retires relative to its previous root.
pub async fn root_changes(
    since: &BoundedCatalog, catalog: &BoundedCatalog, previous: Option<ObjectRef>, root: &ObjectRef, names: &ObjectNameKey,
    store: &UnitStore,
) -> Result<RootChanges> {
    let mut changes = RootChanges::default();
    image_changes(since, catalog, store, &mut changes).await?;
    let changed = step::supersedes(previous.as_ref().map(identity), &identity(root));
    let (retired, added) = step::top_pages(previous.as_ref(), root, changed);
    if let Some(previous) = retired {
        changes.retired.insert(root_key(previous, names)?);
    }
    changes.added.insert(root_key(added, names)?);
    Ok(changes)
}

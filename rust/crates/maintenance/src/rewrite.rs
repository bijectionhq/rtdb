//! Rewrites: re-sealing live files under the current key generation, so that a retired generation, or a fork parent's
//! generation a child inherited (SPEC §5.10), stops being named and can be destroyed.
//!
//! A rewrite replaces each file with a copy under fresh names: the same plaintext, trie and lifetime, sealed under the
//! generation the job names. A rewrite that loses its race leaves its copies unreachable, for collection.

use std::{io::Write as _, sync::Arc};

use rtdb_format::{
    PublishRecord,
    keys::{PhysicalObjectName, published_object_key},
    log::proto::publication,
};
use rtdb_index::catalog::{BoundedCatalog, publish::sealed_under};
use rtdb_storage::{ObjectKey, ObjectStore, reclaim::names::legacy_incarnation};
use rtdb_types::{
    Anomaly, Result, TableRef,
    kernel::{KeyName, ObjectName, ObjectRef, Pos, Publication},
};
use tokio_util::sync::CancellationToken;

/// The most files one rewrite job re-seals, which paces the drain.
pub const REWRITE_FILES_PER_JOB: usize = 16;
const COPY_CHUNK: u64 = 8 << 20;

/// The generation rewrites at `current` drain first: the lowest one the image's files are sealed under, other than
/// `current`.
pub fn draining(catalog: &BoundedCatalog, current: KeyName) -> Option<KeyName> {
    catalog.fold().sealed_keys().filter(|key| *key != current).min_by_key(|key| key.generation)
}

/// The rewrites `catalog` offers at `current`: per table, up to [`REWRITE_FILES_PER_JOB`] of its live files sealed under
/// the generation it drains. None while its files are sealed under `current` alone.
/// Tainted files require a separate rewrite that applies the recorded erase mask.
pub async fn available_rewrites(catalog: &BoundedCatalog, current: KeyName) -> Result<Vec<(TableRef, Vec<ObjectName>)>> {
    let Some(draining) = draining(catalog, current) else { return Ok(Vec::new()) };
    let key = (draining.domain.0, draining.generation);
    let mut offered = Vec::new();
    for table in catalog.tables().cloned().collect::<Vec<_>>() {
        let tries = catalog.tries(&table).await?;
        let files: Vec<ObjectName> = tries.files().iter().zip(tries.descriptors()).zip(tries.tainted())
            .filter(|((_, descriptor), tainted)| !tainted && sealed_under(descriptor).any(|sealed| sealed == key))
            .map(|((file, _), _)| file.object.name)
            .take(REWRITE_FILES_PER_JOB)
            .collect();
        if !files.is_empty() {
            offered.push((table, files));
        }
    }
    Ok(offered)
}

/// The publication that replaces each of `files`, live in `table` of `catalog`, with a copy written through `store`,
/// which seals under the job's generation. Returns `None` if any requested file is absent or tainted.
pub async fn rewrite(
    catalog: &BoundedCatalog, store: &Arc<dyn ObjectStore>, table: &TableRef, files: &[ObjectName], base: Pos,
    cancellation: &CancellationToken,
) -> Result<Option<PublishRecord>> {
    let tries = catalog.tries(table).await?;
    let descriptors = files.iter().map(|name| {
        let index = tries.files().iter().zip(tries.tainted()).position(|(file, tainted)| file.object.name == *name && !tainted)?;
        tries.descriptors().get(index)
    }).collect::<Option<Vec<_>>>();
    let Some(descriptors) = descriptors else { return Ok(None); };
    let mut fresh = (uuid::Uuid::new_v4(), 0_u64);
    let mut outputs = Vec::with_capacity(descriptors.len());
    for descriptor in descriptors {
        let mut descriptor = descriptor.as_ref().clone();
        let objects = descriptor.data.iter_mut().chain(descriptor.metadata.iter_mut())
            .chain(descriptor.artefacts.iter_mut().filter_map(|artefact| artefact.object.as_mut()));
        for object in objects {
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            *object = copy(store, object, &mut fresh).await?;
        }
        outputs.push(descriptor);
    }
    let publication = Publication {
        table_oid: catalog.table_catalog().require_entry(table)?.oid,
        base,
        inputs: files.to_vec(),
        tail: None,
        outputs: outputs.iter().map(ObjectRef::try_from).collect::<Result<_>>()?,
        drop_markers_below: None,
        absorbs_erase: None, horizon: None,
    };
    PublishRecord::new(&publication, outputs).map(Some)
}

/// Copies `object` to the next fresh name, through a staged plaintext file read in bounded ranges.
async fn copy(store: &Arc<dyn ObjectStore>, object: &publication::PhysicalObject, fresh: &mut (uuid::Uuid, u64)) -> Result<publication::PhysicalObject> {
    let name = object.name.clone().ok_or_else(|| crate::invalid("A published object has no name"))?;
    let source = ObjectKey::new(published_object_key(ObjectName::try_from(name)?)?)?;
    let length = store.head(&source).await?.size;
    let mut staged = tempfile::NamedTempFile::new().map_err(staging)?;
    let mut at = 0;
    while at < length {
        let end = length.min(at.saturating_add(COPY_CHUNK));
        staged.write_all(&store.get_range(&source, at..end).await?).map_err(staging)?;
        at = end;
    }
    staged.as_file().sync_all().map_err(staging)?;
    let target = PhysicalObjectName { incarnation: fresh.0, sequence: fresh.1 };
    fresh.1 += 1;
    let stored = store.put_unit_file(&ObjectKey::new(target.to_string())?, staged.path()).await?;
    Ok(publication::PhysicalObject {
        sealed: rtdb_format::sealed_under(stored.sealed),
        name: Some(ObjectName { incarnation: legacy_incarnation(target.incarnation), seq: target.sequence }.into()),
        sha256: Some(stored.sha256.to_vec()),
        length: Some(stored.length),
        version: None,
    })
}

fn staging(error: std::io::Error) -> Anomaly {
    Anomaly::fault("rtdb.maintenance/rewrite-staging", error.to_string())
}

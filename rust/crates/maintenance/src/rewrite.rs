//! Rewrites: a publication that replaces live files with copies under fresh names, with the same plaintext, trie and
//! lifetime, sealed under the rewrite's own publication keyring. A rewrite that loses its race leaves its copies
//! unreachable, for collection.

use rtdb_store::ObjectRead;
use std::{io::Write as _, sync::Arc};

use rtdb_format::{PublishRecord, log::proto::publication};
use rtdb_columnar::object_keys::{PhysicalObjectName, published_object_key};
use rtdb_columnar::page_layout::ObjectForm;
use rtdb_fold_persisted::pages::BoundedCatalog;
use rtdb_store::key::ObjectKey;
use rtdb_unit_store::ObjectStore;
use rtdb_unit_store::unit_name::UnitName;
use rtdb_columnar::object_keys::legacy_database_id;
use {rtdb_value::{error::{Anomaly, Result}, id::TableRef, coord::Version}, rtdb_budget::kernel::{ObjectName, ObjectRef, Publication}};
use tokio_util::sync::CancellationToken;

const COPY_CHUNK: u64 = 8 << 20;

/// The publication that replaces each of `files`, live in `table` of `catalog`, with a copy written through `store`,
/// which seals under the rewrite's publication keyring. Returns `None` if any requested file is absent, or tainted by an
/// erase or a custody revocation: a copy masks neither.
pub async fn rewrite(
    catalog: &BoundedCatalog, store: &Arc<dyn ObjectStore>, table: &TableRef, files: &[ObjectName], base: Version,
    cancellation: &CancellationToken,
) -> Result<Option<PublishRecord>> {
    let tries = catalog.tries(table).await?;
    let descriptors = files.iter().map(|name| {
        let index = tries.files().iter().zip(tries.tainted()).zip(tries.revoked())
            .position(|((file, tainted), revoked)| file.object.name == *name && !tainted && !revoked)?;
        tries.descriptors().get(index)
    }).collect::<Option<Vec<_>>>();
    let Some(descriptors) = descriptors else { return Ok(None); };
    let mut fresh = (uuid::Uuid::new_v4(), 0_u64);
    let mut outputs = Vec::with_capacity(descriptors.len());
    for descriptor in descriptors {
        let mut descriptor = descriptor.as_ref().clone();
        let objects = descriptor.data.iter_mut().map(|object| (ObjectForm::ArrowIpc, object))
            .chain(descriptor.metadata.iter_mut().map(|object| (ObjectForm::Opaque, object)))
            .chain(descriptor.artefacts.iter_mut().filter_map(|artefact| artefact.object.as_mut()).map(|object| (ObjectForm::Opaque, object)));
        for (form, object) in objects {
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            *object = copy(store, form, object, &mut fresh).await?;
        }
        outputs.push(descriptor);
    }
    let publication = Publication {
        table_oid: catalog.table_catalog().require_entry(table)?.oid,
        base: rtdb_value::coord::Lsn(base.0),
        inputs: files.to_vec(),
        tail: None,
        outputs: outputs.iter().map(ObjectRef::try_from).collect::<Result<_>>()?,
        drop_markers_below: None,
        absorbs_erase: None, horizon: None,
    };
    PublishRecord::new(&publication, outputs).map(Some)
}

/// Copies `object`, of `form`, to the next fresh name, through a staged plaintext file read in bounded ranges.
async fn copy(store: &Arc<dyn ObjectStore>, form: ObjectForm, object: &publication::PhysicalObject, fresh: &mut (uuid::Uuid, u64)) -> Result<publication::PhysicalObject> {
    let name = object.name.clone().ok_or_else(|| crate::invalid("A published object has no name"))?;
    let source = ObjectKey::new(published_object_key(ObjectName::try_from(name)?)?)?;
    let length = store.head(&source).await?.size;
    let mut staged = tempfile::NamedTempFile::new().map_err(staging)?;
    let mut at = 0;
    while at < length {
        let end = length.min(at.saturating_add(COPY_CHUNK));
        staged.write_all(&store.read_object(&source, ObjectRead::Range(at..end)).await?).map_err(staging)?;
        at = end;
    }
    staged.as_file().sync_all().map_err(staging)?;
    let target = PhysicalObjectName { database_id: fresh.0, sequence: fresh.1 };
    fresh.1 += 1;
    let stored = store.put_unit_file(&UnitName::new(ObjectKey::new(target.to_string())?)?, form, staged.path()).await?;
    Ok(publication::PhysicalObject {
        sealed: rtdb_format::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
        name: Some(ObjectName { database_id: legacy_database_id(target.database_id), seq: target.sequence }.into()),
        sha256: Some(stored.sha256.to_vec()),
        length: Some(stored.length),
        version: None,
    })
}

fn staging(error: std::io::Error) -> Anomaly {
    Anomaly::fault("rtdb.maintenance/rewrite-staging", error.to_string())
}

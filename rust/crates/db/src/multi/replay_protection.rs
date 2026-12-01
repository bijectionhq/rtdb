use std::collections::BTreeSet;

use rtdb_crypt::{Generation, Kms};
use rtdb_format::journal::{Checkpoint, ObjectId, ObjectKind, Record};
use rtdb_storage::{ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, Result};

pub(super) mod decision;

pub(super) async fn record(store: &dyn ObjectStore, keys: &dyn Kms, record: &Record) -> Result<()> {
    if !store.protects_replay() { return Ok(()); }
    match record {
        Record::Checkpoint(base) => checkpoint(store, keys, base).await,
        Record::RankedCatalog(catalog) => protect(store, keys, [(catalog.manifest, Some(catalog.key_generation))]).await,
        Record::Tx { objects, .. } if !objects.is_empty() => protect(store, keys, objects.iter().map(|&id| (id, None))).await,
        Record::Pin(pin) => protect(store, keys, [(pin.manifest, None)]).await,
        _ => Ok(()),
    }
}

pub(super) async fn checkpoint(store: &dyn ObjectStore, keys: &dyn Kms, base: &Checkpoint) -> Result<()> {
    if !store.protects_replay() { return Ok(()); }
    protect(store, keys, [(base.manifest, Some(base.key_generation))]).await
}

async fn protect(
    store: &dyn ObjectStore, keys: &dyn Kms, roots: impl IntoIterator<Item = (ObjectId, Option<u64>)>,
) -> Result<()> {
    let mut pending = roots.into_iter().collect::<Vec<_>>();
    let mut seen = BTreeSet::new();
    while let Some((id, expected_generation)) = pending.pop() {
        if !seen.insert(id) { continue; }
        let key = ObjectKey::new(id.to_string())?;
        store.protect_replay_object(&key).await?;
        if let Some(number) = expected_generation {
            keys.check_readable(Generation { database: id.database, number }).await?;
        }
        if id.kind == ObjectKind::Manifest {
            let image = rtdb_store::read_manifest(store, keys, id).await?;
            if expected_generation.is_some_and(|generation| generation != image.generation.number) {
                return Err(Anomaly::fault("rtdb/replay-custody", "The protected manifest names a different key generation"));
            }
            let manifest = image.contents();
            pending.extend(manifest.files.iter().map(|&id| (id, None)));
            pending.extend(manifest.sql.iter().flat_map(|sql| [sql.state, sql.runs]).map(|id| (id, None)));
            pending.extend(manifest.recovery_base.iter().map(|base| (base.object, None)));
            pending.extend(manifest.pins.iter().map(|pin| (pin.manifest, None)));
        }
    }
    Ok(())
}

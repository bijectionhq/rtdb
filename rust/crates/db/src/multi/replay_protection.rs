use std::collections::BTreeSet;

use rtdb_format::journal::{ObjectId, Record};
use rtdb_replication::flush::object_key;
use rtdb_storage::{ObjectKey, ObjectStore};
use rtdb_types::Result;

pub(super) mod decision;

/// Protects the objects a record makes reachable before it is appended: a transaction's files and a publication's outputs.
/// An `RootPublish` needs nothing here, since every page it names was written by the cut that also wrote its publications.
pub(super) async fn record(store: &dyn ObjectStore, record: &Record) -> Result<()> {
    if !store.protects_replay() { return Ok(()); }
    match record {
        Record::Tx { objects, .. } if !objects.is_empty() => protect(store, objects.iter().copied()).await,
        Record::Publish(publish) => {
            for output in &publish.publication().outputs {
                store.protect_replay_object(&object_key(output.name)?).await?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

async fn protect(store: &dyn ObjectStore, roots: impl IntoIterator<Item = ObjectId>) -> Result<()> {
    let mut seen = BTreeSet::new();
    for id in roots {
        if seen.insert(id) {
            store.protect_replay_object(&ObjectKey::new(id.to_string())?).await?;
        }
    }
    Ok(())
}

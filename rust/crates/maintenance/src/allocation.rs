use rtdb_catalog::proto::publication;
use rtdb_value::object::PhysicalObjectName;
use rtdb_layout::Paging;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::unit_name::UnitName;
use rtdb_scratch::ScratchFile;
use rtdb_value::error::Result;

use crate::merge::SegmentCompactor;

/// Output names under a producer database id drawn for one job, so a retried job never reuses a name.
pub(crate) struct FreshNames { database_id: uuid::Uuid, sequence: u64 }

impl FreshNames {
    pub(crate) fn new() -> Self { Self { database_id: uuid::Uuid::new_v4(), sequence: 0 } }

    pub(crate) fn next(&mut self) -> PhysicalObjectName {
        let name = PhysicalObjectName { database_id: self.database_id, sequence: self.sequence };
        self.sequence += 1;
        name
    }
}

impl SegmentCompactor {
    /// Writes a finished output file using `pager` under a fresh name, sealed if the store seals, and describes it by that
    /// name, the digest of the bytes stored and its plaintext length.
    pub(crate) async fn put_fresh(&self, names: &mut FreshNames, pager: &'static dyn Paging, file: ScratchFile, owner: Option<rtdb_value::unit_digest::UnitDigest>) -> Result<publication::PhysicalObject> {
        let name = names.next();
        let unit = ObjectKey::new(name.to_string()).and_then(UnitName::new).map_err(crate::invalid)?;
        let isolated = owner.map(|owner| {
            self.store.cold_publication(rtdb_keys::compartment::cold_object_scope(owner, unit.key().as_str()))
        }).transpose()?;
        let store = isolated.as_ref().map_or(self.store.as_ref(), |(store, _)| store);
        let stored = store.put_unit_scratch(&unit, pager, &file).await.map_err(|error| {
            rtdb_value::error::Anomaly::from(error).with_context("key", unit.key().to_string().into()).with_context("operation", "put_file".into())
        })?;
        if let Some((_, keys)) = isolated { keys.publish().await?; }
        Ok(publication::PhysicalObject {
            sealed: rtdb_catalog::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
            name: Some(name.history_name().into()),
            sha256: Some(stored.sha256.to_vec()),
            length: Some(stored.length),
            version: None,
        })
    }
}

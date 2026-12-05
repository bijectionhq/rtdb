use rtdb_format::log::proto::publication;
use rtdb_columnar::object_keys::PhysicalObjectName;
use rtdb_columnar::page_layout::ObjectForm;
use rtdb_store::key::ObjectKey;
use rtdb_unit_store::unit_name::UnitName;
use rtdb_unit_store::spill::SpilledFile;
use rtdb_columnar::object_keys::legacy_database_id;
use rtdb_value::error::Result;
use rtdb_budget::kernel::ObjectName;

use super::SegmentCompactor;

/// Output names under a producer database id drawn for one job, so a retried job never reuses a name.
pub(super) struct FreshNames { database_id: uuid::Uuid, sequence: u64 }

impl FreshNames {
    pub(super) fn new() -> Self { Self { database_id: uuid::Uuid::new_v4(), sequence: 0 } }

    fn next(&mut self) -> PhysicalObjectName {
        let name = PhysicalObjectName { database_id: self.database_id, sequence: self.sequence };
        self.sequence += 1;
        name
    }
}

impl SegmentCompactor {
    /// Writes a finished output file of `form` under a fresh name, sealed if the store seals, and describes it by that
    /// name, the digest of the bytes stored and its plaintext length.
    pub(super) async fn put_fresh(&self, names: &mut FreshNames, form: ObjectForm, file: SpilledFile) -> Result<publication::PhysicalObject> {
        let name = names.next();
        let unit = ObjectKey::new(name.to_string()).and_then(UnitName::new).map_err(crate::invalid)?;
        let stored = self.store.put_unit_file(&unit, form, file.path()).await.map_err(|error| {
            rtdb_value::error::Anomaly::from(error).with_context("key", unit.key().to_string().into()).with_context("operation", "put_file".into())
        })?;
        Ok(publication::PhysicalObject {
            sealed: rtdb_format::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
            name: Some(ObjectName { database_id: legacy_database_id(name.database_id), seq: name.sequence }.into()),
            sha256: Some(stored.sha256.to_vec()),
            length: Some(stored.length),
            version: None,
        })
    }
}

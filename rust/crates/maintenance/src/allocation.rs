use rtdb_catalog::proto::publication;
use rtdb_storage_encoding::object::PhysicalObjectName;
use rtdb_storage_encoding::page_layout::Paging;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_contract::unit_name::UnitName;
use rtdb_scratch::ScratchFile;
use rtdb_value::error::Result;

use crate::merge::SegmentCompactor;

impl SegmentCompactor {
    /// Writes a finished output file using `pager` under a fresh name, sealed if the store seals, and describes it by that
    /// name, the digest of the bytes stored and its plaintext length.
    pub(crate) async fn put_fresh(
        store: &rtdb_unit_store::unit_store::UnitStore, name: PhysicalObjectName,
        pager: &'static dyn Paging, file: ScratchFile,
    ) -> Result<publication::PhysicalObject> {
        let unit = ObjectKey::new(name.to_string()).and_then(UnitName::new).map_err(crate::invalid)?;
        let stored = store.put_unit_scratch(&unit, pager, &file).await.map_err(|error| {
            rtdb_value::error::Anomaly::from(error).with_context("key", unit.key().to_string().into()).with_context("operation", "put_file".into())
        })?;
        Ok(publication::PhysicalObject {
            sealed: rtdb_catalog::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
            name: Some(name.history_name().into()),
            sha256: Some(stored.sha256.to_vec()),
            length: Some(stored.length),
            version: None,
        })
    }
}

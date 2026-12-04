use rtdb_types::Result;

use crate::context::DatabaseSnapshot;

pub(crate) async fn require_erasure_catalogs<'a>(
    databases: impl Iterator<Item = &'a DatabaseSnapshot>,
) -> Result<()> {
    for database in databases.filter(|database| {
        database
            .storage
            .object_store()
            .local_erasure_custody()
            .is_some()
    }) {
        for snapshot in database.partitions() {
            if snapshot.catalog_cut().is_some() || snapshot.read_custody_deadline().is_none() {
                database
                    .storage
                    .object_store()
                    .require_erasure_catalog(snapshot.catalog_cut())
                    .await?;
            }
        }
    }
    Ok(())
}

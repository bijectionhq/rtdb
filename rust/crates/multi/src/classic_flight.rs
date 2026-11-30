use std::{fmt, sync::Arc};

use rtdb_directory::{Directory, classic_flight};
use rtdb_format::database::proto::database_config;
use rtdb_node::Database;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::capability::attachment_storage;

pub(crate) struct ReceiverExclusion {
    directory: Arc<dyn Directory>,
}

impl ReceiverExclusion {
    pub(crate) fn new(directory: Arc<dyn Directory>) -> Self {
        Self { directory }
    }
}

impl fmt::Debug for ReceiverExclusion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { formatter.write_str("ClassicFlightExclusion") }
}

#[async_trait::async_trait]
impl rtdb_flight_sql::ClassicFlightExclusion for ReceiverExclusion {
    async fn excludes_unclassified(&self, attachment: &Database) -> Result<bool> {
        let Some(database_config::Storage::RemoteStorage(remote)) = &attachment.configuration().storage else {
            return Ok(false);
        };
        if !remote.object_store.as_ref().is_some_and(|store| {
            store.type_url.rsplit('/').next() == Some(crate::store::CELL_STORAGE_TYPE)
        }) {
            return Ok(false);
        }
        let storage = attachment_storage(attachment)?;
        let record = self.directory.deployment(&storage.deployment).await?
            .filter(|record| record.name == attachment.name())
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/classic-flight-order",
                "The Classic Flight receiver has no exact Original directory record"))?;
        Ok(classic_flight::excludes_unclassified(&record))
    }
}

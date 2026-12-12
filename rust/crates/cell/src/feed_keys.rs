//! Reads the immutable feed key from the cell's birth record.

use logkeeper::RegisterError;
use logkeeper_contract::BoxFuture;
use rtdb_value::error::{Anomaly, AnomalyCategory, Kind, UnavailableKind};

pub struct BirthFeedKeys(crate::records::ControlRecords);

impl BirthFeedKeys {
    pub fn new(records: crate::records::ControlRecords) -> Self { Self(records) }
}

fn register_error(error: Anomaly) -> RegisterError {
    if error.is(&Kind::Unavailable(UnavailableKind::OutcomeUnknown)) {
        RegisterError::Ambiguous
    } else if error.category() == AnomalyCategory::Busy {
        RegisterError::Busy
    } else {
        RegisterError::Failed(format!("{}: {}", error.code, error.message.unwrap_or_default()))
    }
}

impl rtdb_log::scoped_head::FeedKeyLookup for BirthFeedKeys {
    fn feed_key<'a>(&'a self, db: &'a logkeeper_contract::DbRef) -> BoxFuture<'a, std::result::Result<Vec<u8>, RegisterError>> {
        Box::pin(async move {
            let id = rtdb_log::log_address::database(db);
            let birth = self.0.named(&rtdb_store::register::Cell::new(db.cell.as_str()), rtdb_store::register::Db(id))
                .await.map_err(register_error)?;
            Ok(birth.map_or_else(|| id.as_bytes().to_vec(), |record| record.value.feed_key))
        })
    }
}

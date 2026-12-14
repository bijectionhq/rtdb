//! Reads the immutable feed key from the cell's birth record.

use logkeeper::RegisterError;
use logkeeper_contract::BoxFuture;
use rtdb_value::error::{Anomaly, AnomalyCategory, Kind, UnavailableKind};

pub struct BirthFeedKeys(crate::records::ControlRecords);

impl BirthFeedKeys {
    pub fn new(records: crate::records::ControlRecords) -> Self { Self(records) }
}

fn register_error(error: Anomaly) -> RegisterError {
    if let Some(denied) = rtdb_log::register_denial(&error, logkeeper_contract::ObjectOperation::Get) {
        denied
    } else if error.is(&Kind::Unavailable(UnavailableKind::OutcomeUnknown)) {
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

#[cfg(test)]
mod tests {
    use logkeeper_contract::ObjectOperation;

    use super::*;

    #[test]
    fn a_denied_birth_record_read_is_a_typed_storage_denial_not_a_retried_failure() {
        let denied: Anomaly = rtdb_blob::Error::PermissionDenied { key: "registers/rtdb/cell/c/db".into(), message: "HTTP 403".into() }.into();
        assert_eq!(register_error(denied), RegisterError::denied(ObjectOperation::Get, "registers/rtdb/cell/c/db"));
        let unknown = Anomaly::from_code(rtdb_value::error::Kind::Unavailable(UnavailableKind::OutcomeUnknown).code(), "lost reply");
        assert_eq!(register_error(unknown), RegisterError::Ambiguous);
    }
}

//! Reads the immutable feed key from the cell's birth record.

use logkeeper::RegisterError;
use logkeeper_contract::BoxFuture;
use rtdb_value::error::{Anomaly, AnomalyCategory, Kind, UnavailableKind};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
use step::{Lookup, Refusal};

pub struct BirthFeedKeys(crate::records::ControlRecords);

impl BirthFeedKeys {
    pub fn new(records: crate::records::ControlRecords) -> Self { Self(records) }
}

fn register_error(error: Anomaly) -> RegisterError {
    match step::refusal(
        rtdb_log::register_denial(&error, logkeeper_contract::ObjectOperation::Get),
        error.is(&Kind::Unavailable(UnavailableKind::OutcomeUnknown)),
        error.category() == AnomalyCategory::Busy,
    ) {
        Refusal::Denied(denied) => denied,
        Refusal::Ambiguous => RegisterError::Ambiguous,
        Refusal::Busy => RegisterError::Busy,
        Refusal::Failed => RegisterError::Failed(format!("{}: {}", error.code, error.message.unwrap_or_default())),
    }
}

impl rtdb_log::scoped_head::FeedKeyLookup for BirthFeedKeys {
    fn feed_key<'a>(&'a self, db: &'a logkeeper_contract::DbRef) -> BoxFuture<'a, std::result::Result<Vec<u8>, RegisterError>> {
        Box::pin(async move {
            let id = rtdb_log::log_address::database(db);
            let birth = self.0.named(&rtdb_store::register::Cell::new(db.cell.as_str()), rtdb_store::register::Db(id))
                .await.map(|row| row.map(|record| record.value.feed_key));
            match step::lookup(birth, id) {
                Lookup::Birth(key) => Ok(key),
                Lookup::Identity(database) => Ok(database.as_bytes().to_vec()),
                Lookup::Refused(error) => Err(register_error(error)),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::ObjectOperation;

    use super::*;

    #[test]
    fn only_a_missing_birth_uses_the_database_identity() {
        assert!(matches!(step::lookup::<_, _, u8>(Ok(Some(Vec::<u8>::new())), 7), Lookup::Birth(key) if key.is_empty()));
        assert!(matches!(step::lookup::<u8, _, u8>(Ok(None), 7), Lookup::Identity(7)));
        assert!(matches!(step::lookup::<u8, _, _>(Err(9), 7), Lookup::Refused(9)));
        assert!(matches!(step::refusal(Some(1), true, true), Refusal::Denied(1)));
        assert!(matches!(step::refusal::<u8>(None, true, true), Refusal::Ambiguous));
        assert!(matches!(step::refusal::<u8>(None, false, true), Refusal::Busy));
        assert!(matches!(step::refusal::<u8>(None, false, false), Refusal::Failed));
    }

    #[test]
    fn a_denied_birth_record_read_is_a_typed_storage_denial_not_a_retried_failure() {
        let denied: Anomaly = rtdb_blob::Error::PermissionDenied { key: "registers/rtdb/cell/c/db".into(), message: "HTTP 403".into() }.into();
        assert_eq!(register_error(denied), RegisterError::denied(ObjectOperation::Get, "registers/rtdb/cell/c/db"));
        let unknown = Anomaly::from_code(rtdb_value::error::Kind::Unavailable(UnavailableKind::OutcomeUnknown).code(), "lost reply");
        assert_eq!(register_error(unknown), RegisterError::Ambiguous);
    }
}

use rtdb_value::error::{Anomaly, AnomalyCategory, Kind};

use super::{anomaly_refusal, proto::{Empty, refusal::Reason}};

/// The adapter refusal for an anomaly a lifecycle request raised, chosen by its kind.
pub fn refusal(error: &Anomaly) -> Reason {
    if let Some(reason) = anomaly_refusal(error) {
        return reason;
    }
    if let Kind::NotFound(missing) = error.kind {
        return rtdb_adapter_api::status::absent_reason(missing);
    }
    match error.category() {
        AnomalyCategory::Forbidden => Reason::Forbidden(Empty {}),
        AnomalyCategory::Incorrect => Reason::InvalidRequest(Default::default()),
        _ => unavailable(),
    }
}

pub fn unavailable() -> Reason {
    Reason::Unavailable(Empty {})
}

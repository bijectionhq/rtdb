use rtdb_value::error::{Anomaly, AnomalyCategory};

use super::{anomaly_refusal, proto::{self, Empty, refusal::Reason}};

/// The adapter refusal for an anomaly a lifecycle request raised, chosen by its kind.
pub fn refusal(error: &Anomaly) -> Reason {
    if let Some(reason) = anomaly_refusal(error) {
        return reason;
    }
    match error.category() {
        AnomalyCategory::Forbidden => Reason::Forbidden(Empty {}),
        AnomalyCategory::Incorrect => Reason::InvalidRequest(Empty {}),
        AnomalyCategory::NotFound => crate::protocol::gone(proto::refusal::GoneCause::Unspecified),
        _ => unavailable(),
    }
}

pub(crate) fn unavailable() -> Reason {
    Reason::Unavailable(Empty {})
}

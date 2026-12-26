use rtdb_value::error::Anomaly;

use super::{proto::{Empty, refusal::Reason}, status::{RefusalSite, routed_refusal}};

/// The adapter refusal for an anomaly a lifecycle request raised, chosen by its kind.
pub fn refusal(error: &Anomaly) -> Reason {
    routed_refusal(RefusalSite::Lifecycle, error)
}

pub fn unavailable() -> Reason {
    Reason::Unavailable(Empty {})
}

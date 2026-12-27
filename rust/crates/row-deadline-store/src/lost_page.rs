//! Tells a page that a sweep took from a page that is lost.

use rtdb_log::head_snapshot::{HeadRevision, HeadSnapshots};
use rtdb_value::error::Anomaly;

use super::errors::{PAGE_LOST, PAGE_MISSING};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lost_page_step;

/// The error of a read over the head `seen`. A sweep takes only what the head does not name. So a page that is missing while the
/// head has not moved is lost, and a repeat does not find it. A head that can not be read decides nothing.
pub(crate) async fn judged(error: Anomaly, log: &dyn HeadSnapshots, seen: HeadRevision) -> Anomaly {
    if error.code != PAGE_MISSING { return error; }
    let stood = match log.head_snapshot().await {
        Ok(now) => Some(now.revision() == seen),
        Err(_) => None,
    };
    if lost_page_step::is_lost(stood) { lost(error) } else { error }
}

fn lost(missing: Anomaly) -> Anomaly {
    Anomaly {
        context: missing.context, ..Anomaly::from_code(PAGE_LOST, "The head names a page of the deadline index that is not stored")
    }
}

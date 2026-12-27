//! Tells a page that a sweep took from a page that is lost.

use rtdb_log::{DatabaseLog, head_snapshot::HeadRevision};
use rtdb_value::error::Anomaly;

use super::errors::{PAGE_LOST, PAGE_MISSING};

/// The error of a read over the head `seen`. A sweep takes only what the head does not name. So a page that is missing while the
/// head has not moved is lost, and a repeat does not find it. A head that can not be read decides nothing.
pub(crate) async fn judged(error: Anomaly, log: &DatabaseLog, seen: HeadRevision) -> Anomaly {
    if error.code != PAGE_MISSING { return error; }
    match log.head_snapshot().await {
        Ok(now) if now.revision() == seen => Anomaly {
            context: error.context, ..Anomaly::from_code(PAGE_LOST, "The head names a page of the deadline index that is not stored")
        },
        _ => error,
    }
}

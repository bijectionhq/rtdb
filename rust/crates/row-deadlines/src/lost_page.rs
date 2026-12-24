//! Tells a page that a sweep took from a page that is lost.

use logkeeper_contract::HeadVersion;
use rtdb_log::DatabaseLog;
use rtdb_value::error::Anomaly;

use super::errors::{PAGE_LOST, PAGE_MISSING};

/// The error of a read over the head `seen`. A sweep takes only what the head does not name. So a page that is missing while the
/// head has not moved is lost, and a repeat does not find it. A head that can not be read decides nothing.
pub(crate) async fn judged(error: Anomaly, log: &DatabaseLog, seen: HeadVersion) -> Anomaly {
    if error.code != PAGE_MISSING { return error; }
    match log.observe_head().await {
        Ok(now) if now.head.version == seen => Anomaly {
            context: error.context, ..Anomaly::from_code(PAGE_LOST, "The head names a page of the deadline index that is not stored")
        },
        _ => error,
    }
}

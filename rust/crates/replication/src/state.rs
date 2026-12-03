use std::collections::VecDeque;
use std::sync::Arc;

use rtdb_types::Anomaly;

pub(crate) fn fail_pending(pending: &mut VecDeque<Arc<crate::appender::PendingWrite>>, error: Anomaly) {
    for write in pending.drain(..) { write.finish(Err(error.clone())); }
}

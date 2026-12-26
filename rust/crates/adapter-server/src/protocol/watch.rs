use std::sync::Arc;

use bytes::Bytes;

use super::{interests::admission_step::cursor_room, proto};

const WATCH_SESSION_BYTES: usize = 64 * 1024 * 1024;
pub const WATCH_FRAME_BYTES: usize = 80 * 1024;

/// The largest encoded watch-session command a session admits.
pub const MAX_WATCH_COMMAND_BYTES: usize = WATCH_SESSION_BYTES / 4;

/// The largest database resume cursor that fits a Subscribe command at its full credentials and cut size.
pub fn watch_resume_bytes() -> usize {
    use prost::{Message as _, encoding::{key_len, uint64}, length_delimiter_len};

    static MAX: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
        let database_id = Bytes::from_static(&[0; 16]);
        let subscribe = proto::SubscribeRequest {
            from: Some(proto::Cut { database_id: database_id.clone(), position: Some(u64::MAX), time_micros: Some(i64::MIN) }),
            database_id,
            capability_chain: Bytes::from_static(&[0; rtdb_auth::MAX_CAPABILITY_CHAIN_HEADER_BYTES]),
            resume_cursor: Bytes::new(),
        };
        // The command wraps Subscribe at field 2 and the resume bytes are Subscribe field 3.
        let delimiter = length_delimiter_len(WATCH_FRAME_BYTES);
        cursor_room(
            WATCH_FRAME_BYTES, uint64::encoded_len(1, &u64::MAX), key_len(2), subscribe.encoded_len(), key_len(3), delimiter,
        )
    });
    *MAX
}

pub fn watch_memory(node: &Arc<rtdb_budget::memory::MemoryBudget>) -> Arc<rtdb_budget::memory::MemoryBudget> {
    node.scope_with_limit(WATCH_SESSION_BYTES)
}

pub fn watch_bytes_refusal() -> proto::refusal::Reason {
    proto::refusal::Reason::Overloaded(proto::refusal::Overloaded {
        dimension: proto::refusal::OverloadDimension::WatchSessionBytes as i32,
    })
}

pub fn watch_subscription_refusal(error: &rtdb_value::error::Anomaly) -> proto::refusal::Reason {
    use proto::{Empty, refusal::Reason};
    use rtdb_value::error::{AnomalyCategory, FaultKind, Kind};
    match error.category() {
        _ if error.is(&Kind::Fault(FaultKind::Internal)) => Reason::Internal(Empty {}),
        AnomalyCategory::Forbidden => Reason::Forbidden(Empty {}),
        AnomalyCategory::Incorrect => match super::anomaly_refusal(error) {
            Some(cured @ Reason::InvalidRequest(_)) => cured,
            _ => Reason::InvalidRequest(Default::default()),
        },
        _ => super::anomaly_refusal(error).unwrap_or(Reason::Unavailable(Empty {})),
    }
}

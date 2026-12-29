//! Positions, valid slices and scope checks shared by stored and live feed reads.

use rtdb_domain::scope::ScopeFilter;
use rtdb_format::event::{StoredEvent, StoredOperation, written_basis};
use rtdb_schema::model::ValidTime;
use rtdb_storage_encoding::{coord::Cut as Basis, id::TableRef};
use rtdb_value::{time::Interval, timestamp::Timestamp};

use crate::line_point::recorded_version;
use crate::read_capture::CapturedHead;

/// The position of the batch that wrote `event`, where it records one. Versions that tie a system time (SHARD-v2 V11)
/// are told apart by it alone, so a window over positions never drops or repeats a version at a tie.
pub(crate) fn recorded_position(event: &StoredEvent) -> Option<u64> {
    recorded_version(written_basis(event).map(Basis::position), event.position.map(|position| position.transaction.0))
}

pub(crate) fn valid_slice(interval: Interval) -> ValidTime {
    ValidTime::stored(interval.lower().0, interval.upper().0)
}

pub(crate) fn readable(head: &CapturedHead, table: &TableRef, event: &StoredEvent, scope: &ScopeFilter) -> bool {
    readable_at(head, table, event, event.system_from, recorded_position(event), scope)
}

pub(crate) fn readable_at(_head: &CapturedHead, _table: &TableRef, event: &StoredEvent, _time: Timestamp, _position: Option<u64>, scope: &ScopeFilter) -> bool {
    matches!(event.operation, StoredOperation::Put(_)) && scope.access().is_allowed()
}

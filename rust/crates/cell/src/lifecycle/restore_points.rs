//! What a restore can land on and what it leaves behind: a database's restore points and a restore's marker.

use serde::{Deserialize, Serialize};

/// The answer to a restore-points request (O7, SPEC §5.9): how far back an as-of read reaches, and the system times
/// a fork or restore can land on now, reported apart.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RestorePoints {
    pub readable_floor: ReadableFloor,
    pub restorable: RestorableRange,
}

/// The marker a restore leaves for every change feed that crosses it (the adapter's `ChangesRestored`, from the fold's
/// `rtdb_fold_persisted::history::Restore`): `cap`, the last commit position visible after the restore; `at`, the position
/// of the restore's own record; and the system time of the batch at `cap`, when storage reports it.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreMark {
    pub cap: u64,
    pub at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap_time_micros: Option<i64>,
}

/// Storage's `history_floor()` and the history window in effect.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReadableFloor {
    /// The earliest system time an as-of read reaches, UTC microseconds.
    pub system_time_micros: i64,
    /// The history window the database keeps, in seconds.
    pub history_window_secs: u64,
}

/// Storage's `restorable_range()`: every system time from `from_micros` through `through_micros` (UTC microseconds,
/// inclusive) is restorable.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RestorableRange {
    pub from_micros: i64,
    pub through_micros: i64,
}

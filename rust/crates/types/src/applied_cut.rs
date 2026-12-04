use crate::{Anomaly, Timestamp, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};

/// An applied transaction cut: the position a request reads or writes at, and its system time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cut {
    pub basis: Basis,
    pub system_time: Timestamp,
}

/// What a change feed reports of a restore it reads across: the batch at `position` at system time `cap` it went back
/// to, and the position `at` of its record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreMark {
    pub position: u64,
    pub cap: Timestamp,
    pub at: u64,
}

pub fn history_window(floor: Timestamp) -> Anomaly {
    Anomaly::incorrect(crate::HISTORY_WINDOW,
        format!("The read's system time is before the database's retained history; the earliest readable system time is {} microseconds since the epoch", floor.0))
        .with_context("earliest-system-time", floor.0.into())
}

#[cfg(test)]
#[test]
fn applied_cut_keeps_the_database_position_and_time() {
    let cut = Cut { basis: Basis::new([3; 16], 4), system_time: Timestamp(7) };
    let encoded = serde_json::to_value(cut).unwrap();
    assert_eq!(encoded["basis"], serde_json::to_value(cut.basis).unwrap());
    assert_eq!(encoded["system_time"], serde_json::to_value(Timestamp(7)).unwrap());
    assert_eq!(serde_json::from_value::<Cut>(encoded).unwrap(), cut);
}

use serde::{Deserialize, Serialize};

use {rtdb_value::{error::Anomaly, timestamp::Timestamp}, crate::{applied_cut::Cut, store::writer::StoreWriterClaim}};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Then,
    Otherwise { failed: Vec<usize> },
    Refused { error: Anomaly },
    StoreDenied,
    StoreWriterClosed { epoch: u64, final_cut: Cut, previous: Option<StoreWriterClaim> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Erasure {
    Pending,
    Armed { unreadable_by: Timestamp },
}

/// What the fold knows of the legal deadline of the erase at a position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EraseBy {
    /// Its deadline has passed, so its generation is due for destruction now.
    Passed,
    Due(Timestamp),
    /// The fold recorded no erase there: one inherited through a fork, before the child's own history.
    Unknown,
}

#[cfg(test)]
#[test]
fn ordered_outcomes_keep_their_receipt_representation() {
    assert_eq!(serde_json::to_value(Outcome::Otherwise { failed: vec![1, 3] }).unwrap(),
        serde_json::json!({"Otherwise": {"failed": [1, 3]}}));
    let encoded = serde_json::json!({"Armed": {"unreadable_by": 40}});
    assert_eq!(serde_json::from_value::<Erasure>(encoded).unwrap(), Erasure::Armed { unreadable_by: Timestamp(40) });
}

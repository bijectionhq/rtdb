use serde::{Deserialize, Serialize};

use {rtdb_value::error::Anomaly, rtdb_value::coord::TimedCut as Cut, rtdb_store::writer::StoreWriterClaim};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Then,
    Otherwise { failed: Vec<usize> },
    Refused { error: Anomaly },
    StoreDenied,
    StoreWriterClosed { epoch: u64, final_cut: Cut, previous: Option<StoreWriterClaim> },
}

#[cfg(test)]
#[test]
fn ordered_outcomes_keep_their_receipt_representation() {
    assert_eq!(serde_json::to_value(Outcome::Otherwise { failed: vec![1, 3] }).unwrap(),
        serde_json::json!({"Otherwise": {"failed": [1, 3]}}));
}

use serde::{Deserialize, Serialize};
use rtdb_value::timestamp::Timestamp;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Erasure {
    Pending,
    Armed { unreadable_by: Timestamp },
}

#[cfg(test)]
#[test]
fn erasure_receipts_keep_their_ordered_representation() {
    let encoded = serde_json::json!({"Armed": {"unreadable_by": 40}});
    assert_eq!(serde_json::from_value::<Erasure>(encoded).unwrap(), Erasure::Armed { unreadable_by: Timestamp(40) });
}

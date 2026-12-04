use rtdb_types::{Result, TransactionKey};

pub(super) fn next_provisional_id(predecessor: Option<TransactionKey>) -> Result<i64> {
    predecessor.map_or(-1, |key| key.tx_id.0).checked_add(1).ok_or_else(super::overflow)
}

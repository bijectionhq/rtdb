use rtdb_value::id::TableRef;

pub const PLACED_ATTEMPT_OUTCOME_TABLE: &str = "placed_attempt_outcomes";

pub fn stores_expiring_transaction_metadata(table: &TableRef) -> bool {
    table.schema == "xt" && matches!(table.table.as_str(),
        "idempotency_receipts" | "bounded_retry_receipts" | "rtdb_replay_keys" | PLACED_ATTEMPT_OUTCOME_TABLE)
}

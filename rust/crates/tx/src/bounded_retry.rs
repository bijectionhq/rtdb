use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::TableRef, timestamp::Timestamp, position::TransactionKey, value::Value};

use rtdb_types::transaction_api::submission::{BOUNDED_RETRY_METADATA_KEY, UserMetadata};

const RECEIPT_TABLE: &str = "bounded_retry_receipts";
const DUPLICATE: &str = "rtdb/idempotency-bounded-duplicate";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BoundedRetry {
    nonce: [u8; 32],
    cutoff: Timestamp,
}

impl BoundedRetry {
    pub(crate) fn from_metadata(metadata: Option<&UserMetadata>) -> Result<Option<Self>> {
        let Some(Value::Struct(fields)) = metadata.map(UserMetadata::value) else { return Ok(None); };
        let Some(value) = fields.get(BOUNDED_RETRY_METADATA_KEY) else { return Ok(None); };
        let Value::Struct(identity) = value else { return Err(invalid()); };
        let (Some(Value::Utf8(nonce)), Some(Value::I64(not_after))) =
            (identity.get("nonce"), identity.get("not_after_micros")) else { return Err(invalid()); };
        if identity.len() != 2 || fields.contains_key("idempotency_key") {
            return Err(invalid());
        }
        Self::new(nonce.as_bytes(), *not_after).map(Some)
    }

    pub(crate) fn new(nonce: &[u8], cutoff: i64) -> Result<Self> {
        let nonce: [u8; 32] = nonce.try_into().map_err(|_| invalid())?;
        if !nonce.iter().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
            || cutoff == i64::MAX
        {
            return Err(invalid());
        }
        Ok(Self { nonce, cutoff: Timestamp(cutoff) })
    }

    pub fn nonce(&self) -> &str { std::str::from_utf8(&self.nonce).expect("validated ASCII nonce") }
    pub fn cutoff(&self) -> Timestamp { self.cutoff }
}

pub fn bounded_receipts_table() -> TableRef { TableRef::new("xt", RECEIPT_TABLE) }
pub fn is_bounded_receipts_table(table: &TableRef) -> bool {
    table.schema == "xt" && table.table == RECEIPT_TABLE
}

pub fn duplicate(original: TransactionKey) -> Anomaly {
    Anomaly::incorrect(DUPLICATE, "The bounded retry identity already has a terminal outcome")
        .with_context("original-tx-id", original.tx_id.0.into())
        .with_context("original-system-time-micros", original.system_time.0.into())
}

pub fn retry_unverifiable(position: impl Into<serde_json::Value>) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/retry-unverifiable",
        "A batch with this key committed at the recorded position and its body comparison has been erased",
    ).with_context("position", position.into())
}

fn invalid() -> Anomaly {
    Anomaly::incorrect("rtdb/invalid-bounded-retry", "rtdb_retry_v1 requires a 32-digit lowercase hex nonce and integer not_after_micros, without an idempotency_key")
}

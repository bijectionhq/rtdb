use std::sync::Arc;

use bytes::Bytes;
use rtdb_budget::{allocation::allocation_overflow, memory::{MemoryBudget, MemoryReservation}};
use rtdb_format::ipc::funded::RetainedBytes;
use rtdb_value::{error::{Anomaly, Result}, position::{TransactionKey, TxId}};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubmittedTx {
    pub tx_id: TxId,
    pub placed_receipt: Option<String>,
    /// The outcome, where the database decided the transaction before its submission returned: a placed Multi
    /// database's writer decides a session write as it is submitted.
    pub settled: Option<TransactionResult>,
}

#[derive(Debug)]
struct AnomalyAllocation { error: Anomaly, wire: Option<Bytes>, reservation: Arc<MemoryReservation> }

#[derive(Clone, Debug)]
pub struct RetainedAnomaly(Arc<AnomalyAllocation>);
impl RetainedAnomaly {
    pub fn new(error: Anomaly, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(anomaly_bytes(&error)?.checked_add(128).ok_or_else(allocation_overflow)?)?;
        Ok(Self(Arc::new(AnomalyAllocation { error, wire: None, reservation })))
    }
    /// Decodes a persisted JSON error representation.
    pub fn from_json(bytes: &[u8], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let _transient = memory.reserve(bytes.len().checked_mul(64).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(allocation_overflow)?)?;
        let error: Anomaly = serde_json::from_slice(bytes)
            .map_err(|error| Anomaly::from_code(crate::errors::INVALID_ANOMALY, error.to_string()))?;
        let reservation = memory.reserve(anomaly_bytes(&error)?.checked_add(bytes.len()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(allocation_overflow)?)?;
        Ok(Self(Arc::new(AnomalyAllocation { error, wire: Some(Bytes::copy_from_slice(bytes)), reservation })))
    }
    pub fn encode(&self) -> Result<RetainedBytes> {
        if let Some(wire) = &self.0.wire {
            return RetainedBytes::from_retained(wire.clone(), Arc::clone(&self.0.reservation));
        }
        let bound = anomaly_bytes(&self.0.error)?.checked_mul(8).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(allocation_overflow)?;
        let reservation = self.0.reservation.budget().reserve(bound)?;
        let encoded = serde_json::to_vec(&self.0.error)
            .map_err(|error| Anomaly::from_code(crate::errors::ENCODE_ANOMALY, error.to_string()))?;
        RetainedBytes::with_reservation(encoded, reservation)
    }
}
impl std::ops::Deref for RetainedAnomaly { type Target = Anomaly; fn deref(&self) -> &Anomaly { &self.0.error } }
impl PartialEq for RetainedAnomaly { fn eq(&self, other: &Self) -> bool { self.0.error == other.0.error } }
impl Eq for RetainedAnomaly {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransactionResult { Committed { tx_key: TransactionKey }, Aborted { tx_key: TransactionKey, error: Option<RetainedAnomaly> } }
impl TransactionResult {
    pub fn tx_key(&self) -> TransactionKey { match self { Self::Committed { tx_key } | Self::Aborted { tx_key, .. } => *tx_key } }
    pub fn committed(&self) -> bool { matches!(self, Self::Committed { .. }) }
    pub fn error(&self) -> Option<&Anomaly> { match self { Self::Committed { .. } => None, Self::Aborted { error, .. } => error.as_deref() } }
    pub fn encoded_error(&self) -> Result<Option<RetainedBytes>> { match self { Self::Committed { .. } => Ok(None), Self::Aborted { error, .. } => error.as_ref().map(RetainedAnomaly::encode).transpose() } }
}

pub fn anomaly_bytes(error: &Anomaly) -> Result<usize> {
    fn json(value: &serde_json::Value) -> Result<usize> {
        match value {
            serde_json::Value::String(value) => value.capacity().checked_add(128).ok_or_else(allocation_overflow),
            serde_json::Value::Array(values) => values.iter().try_fold(values.capacity().checked_mul(std::mem::size_of::<serde_json::Value>()).ok_or_else(allocation_overflow)?, |bytes, value| bytes.checked_add(json(value)?).ok_or_else(allocation_overflow)),
            serde_json::Value::Object(values) => values.iter().try_fold(128usize, |bytes, (key, value)| bytes.checked_add(key.capacity()).and_then(|bytes| bytes.checked_add(256)).and_then(|bytes| bytes.checked_add(json(value).ok()?)).ok_or_else(allocation_overflow)),
            _ => Ok(128),
        }
    }
    error.context.iter().try_fold(error.code.capacity().checked_add(error.message.as_ref().map_or(0, String::capacity)).and_then(|bytes| bytes.checked_add(256)).ok_or_else(allocation_overflow)?, |bytes, (key, value)| bytes.checked_add(key.capacity()).and_then(|bytes| bytes.checked_add(256)).and_then(|bytes| bytes.checked_add(json(value).ok()?)).ok_or_else(allocation_overflow))
}

#[cfg(test)]
#[test]
fn empty_allocated_messages_retain_their_capacity_and_absent_messages_allocate_none() {
    const TEST_ERROR: rtdb_value::error::Code =
        rtdb_value::error::Code::new("test/error", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
    let absent = Anomaly { message: None, ..Anomaly::from_code(TEST_ERROR, "") };
    let capacity = String::with_capacity(4096);
    let bytes = capacity.capacity();
    let present = Anomaly { message: Some(capacity), ..Anomaly::from_code(TEST_ERROR, "") };
    assert_eq!(anomaly_bytes(&present).unwrap() - anomaly_bytes(&absent).unwrap(), bytes);
    let memory = MemoryBudget::new(anomaly_bytes(&absent).unwrap() + 128);
    assert!(RetainedAnomaly::new(present, &memory).is_err());
    assert_eq!(memory.used_bytes(), 0);
    let retained = RetainedAnomaly::new(absent, &memory).unwrap();
    assert!(memory.used_bytes() > 0);
    drop(retained); assert_eq!(memory.used_bytes(), 0);
}

#[cfg(test)]
#[test]
fn anomaly_array_charges_the_reserved_slots() {
    fn request(capacity: usize) -> usize {
        let values = Vec::with_capacity(capacity);
        let capacity = values.capacity();
        let anomaly = Anomaly::from_code(rtdb_value::error::Code::new("test/error", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "capacity")
            .with_context("items", serde_json::Value::Array(values));
        anomaly_bytes(&anomaly).unwrap() - capacity * std::mem::size_of::<serde_json::Value>()
    }
    assert_eq!(request(1), request(37));
}

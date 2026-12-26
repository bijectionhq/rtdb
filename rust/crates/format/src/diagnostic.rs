//! A funded anomaly and the JSON encoding used in retained transaction results.

use std::sync::Arc;

use bytes::Bytes;
use rtdb_budget::{allocation::allocation_overflow, memory::{MemoryBudget, MemoryReservation}};
use crate::ipc::funded::RetainedBytes;
use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod charges;

#[derive(Debug)]
struct AnomalyAllocation { error: Anomaly, wire: Option<Bytes>, reservation: Arc<MemoryReservation> }

#[derive(Clone, Debug)]
pub struct RetainedAnomaly(Arc<AnomalyAllocation>);
impl RetainedAnomaly {
    pub fn new(error: Anomaly, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(charges::retained(anomaly_bytes(&error)?, None).ok_or_else(allocation_overflow)?)?;
        Ok(Self(Arc::new(AnomalyAllocation { error, wire: None, reservation })))
    }
    /// Decodes a persisted JSON error representation.
    pub fn from_json(bytes: &[u8], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let _transient = memory.reserve(charges::reading(bytes.len()).ok_or_else(allocation_overflow)?)?;
        let error: Anomaly = serde_json::from_slice(bytes)
            .map_err(|error| Anomaly::from_code(crate::errors::INVALID_ANOMALY, error.to_string()))?;
        let charge = charges::retained(anomaly_bytes(&error)?, Some(bytes.len())).ok_or_else(allocation_overflow)?;
        let reservation = memory.reserve(charge)?;
        Ok(Self(Arc::new(AnomalyAllocation { error, wire: Some(Bytes::copy_from_slice(bytes)), reservation })))
    }
    pub fn encode(&self) -> Result<RetainedBytes> {
        if let Some(wire) = &self.0.wire {
            return RetainedBytes::from_retained(wire.clone(), Arc::clone(&self.0.reservation));
        }
        let bound = charges::writing(anomaly_bytes(&self.0.error)?).ok_or_else(allocation_overflow)?;
        let reservation = self.0.reservation.budget().reserve(bound)?;
        let encoded = serde_json::to_vec(&self.0.error)
            .map_err(|error| Anomaly::from_code(crate::errors::ENCODE_ANOMALY, error.to_string()))?;
        RetainedBytes::with_reservation(encoded, reservation)
    }
}
impl std::ops::Deref for RetainedAnomaly { type Target = Anomaly; fn deref(&self) -> &Anomaly { &self.0.error } }
impl PartialEq for RetainedAnomaly { fn eq(&self, other: &Self) -> bool { self.0.error == other.0.error } }
impl Eq for RetainedAnomaly {}

fn anomaly_bytes(error: &Anomaly) -> Result<usize> {
    fn json(value: &serde_json::Value) -> Result<usize> {
        use charges::{Storage, node};
        use serde_json::Value;

        match value {
            Value::String(value) => node(Storage::String(value.capacity())).ok_or_else(allocation_overflow),
            Value::Array(values) => {
                let storage = Storage::Array { capacity: values.capacity(), slot: std::mem::size_of::<Value>() };
                let slots = node(storage).ok_or_else(allocation_overflow)?;
                values.iter().try_fold(slots, |bytes, value| {
                    charges::with_child(bytes, json(value)?).ok_or_else(allocation_overflow)
                })
            }
            Value::Object(values) => {
                let base = node(Storage::Object).ok_or_else(allocation_overflow)?;
                values.iter().try_fold(base, |bytes, (key, value)| {
                    let keyed = charges::with_key(bytes, key.capacity()).ok_or_else(allocation_overflow)?;
                    charges::with_child(keyed, json(value)?).ok_or_else(allocation_overflow)
                })
            }
            Value::Null | Value::Bool(_) | Value::Number(_) => node(Storage::Scalar).ok_or_else(allocation_overflow),
        }
    }
    let base = charges::header(error.message.as_ref().map_or(0, String::capacity), error.diagnostics.retained_bytes())
        .ok_or_else(allocation_overflow)?;
    error.context.iter().try_fold(base, |bytes, (key, value)| {
        let keyed = charges::with_key(bytes, key.capacity()).ok_or_else(allocation_overflow)?;
        charges::with_child(keyed, json(value)?).ok_or_else(allocation_overflow)
    })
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
fn a_forwarded_busy_code_charges_its_retained_capacity() {
    use rtdb_value::error::{BusyKind, Kind};

    let bare = Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), "busy");
    let mut code = String::with_capacity(4096);
    code.push_str("rtdb.shard/merge-folding");
    let bytes = code.capacity();
    let forwarded = bare.clone().with_busy_code(code);
    assert_eq!(anomaly_bytes(&forwarded).unwrap() - anomaly_bytes(&bare).unwrap(), bytes);
    let memory = MemoryBudget::new(anomaly_bytes(&bare).unwrap() + 128);
    assert!(RetainedAnomaly::new(forwarded, &memory).is_err());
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

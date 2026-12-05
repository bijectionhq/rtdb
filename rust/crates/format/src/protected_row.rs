use rtdb_value::{ordered::StructFields, value::Value, position::WireBasis as Basis};
use serde::{Deserialize, Serialize};

use crate::data::{StoredEvent, StoredOperation};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CustodyPayload {
    pub binding: [u8; 32],
    pub envelope: Vec<u8>,
}

/// The binding a protected payload was sealed under.
pub const CUSTODY_BINDING_COLUMN: &str = "_rtdb_custody_binding";
/// The sealed payload of a protected row version.
pub const CUSTODY_PAYLOAD_COLUMN: &str = "_rtdb_custody_payload";

pub fn cells(event: &StoredEvent) -> Option<&StructFields<Value>> {
    match &event.operation {
        StoredOperation::Put(cells) => Some(cells),
        StoredOperation::Delete | StoredOperation::Erase | StoredOperation::Redacted => None,
    }
}

fn binary<'a>(cells: &'a StructFields<Value>, column: &str) -> Option<&'a [u8]> {
    match cells.get(column)? {
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => Some(bytes),
        _ => None,
    }
}

pub fn written_basis(event: &StoredEvent) -> Option<Basis> {
    Basis::from_bytes(binary(cells(event)?, WRITTEN_BASIS_COLUMN)?).ok()
}

pub fn custody_payload(event: &StoredEvent) -> Option<CustodyPayload> {
    let cells = cells(event)?;
    Some(CustodyPayload {
        binding: binary(cells, CUSTODY_BINDING_COLUMN)?.try_into().ok()?,
        envelope: binary(cells, CUSTODY_PAYLOAD_COLUMN)?.to_vec(),
    })
}

pub const WRITTEN_BASIS_COLUMN: &str = "_rtdb_written_basis";

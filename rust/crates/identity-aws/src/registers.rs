//! Bounded point reads of the home cell's admission records.

#[path = "registers_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registers_step;

use rtdb_identity_records::issuer_records::IssuerRegisterStore;
use rtdb_value::error::Result;

const MAX_RECORD_BYTES: i64 = 4096;

pub struct S3IssuerRegisters(Box<dyn IssuerRegisterStore>);

impl S3IssuerRegisters {
    pub fn new(reader: impl IssuerRegisterStore + 'static) -> Self { Self(Box::new(reader)) }

    pub async fn read(&self, relative_key: &str) -> Result<Option<Vec<u8>>> {
        let valid = |length| {
            let (present, bytes) = registers_step::declared_len(length);
            crate::aws_step::register_size_valid(present, bytes, MAX_RECORD_BYTES)
        };
        let result = self.0.read(relative_key, valid).await.map_err(|error| {
            if error.code == rtdb_unit_contract::error::REMOTE { super::unavailable(crate::errors::ISSUANCE, error) }
            else { error }
        })?;
        if result.as_ref().is_some_and(|body| !valid(Some(registers_step::arrived_len(body.len())))) {
            return Err(super::unavailable(crate::errors::ISSUANCE, "Invalid issuer register body"));
        }
        Ok(result)
    }
}

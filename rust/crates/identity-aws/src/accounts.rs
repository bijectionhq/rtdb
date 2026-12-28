//! Point reads of Control's durable account view over the issuer's read-only S3 grant.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_identity_records::issuer_records::accounts::{CellAccountSource, account_key, decode_account};
use rtdb_domain::cell_account::{AccountId, CellAccount};
use rtdb_value::error::Result;

#[path = "accounts_w44_step.rs"]
#[allow(clippy::indexing_slicing, reason = "The loop invariant proves the digit index is in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod accounts_w44_step;

/// Accept only AWS account numbers at the AWS attestation boundary.
pub fn aws_account_id(text: &str) -> Result<AccountId> {
    if !accounts_w44_step::is_account_number(text.as_bytes()) {
        return Err(rtdb_value::error::Anomaly::from_code(
            rtdb_value::errors::ACCOUNT_ID, "Expected a twelve-digit AWS account id",
        ));
    }
    AccountId::parse(text)
}

#[test]
fn aws_account_numbers_require_exactly_twelve_ascii_digits() {
    assert_eq!(aws_account_id("000123456789").unwrap().as_str(), "000123456789");
    for invalid in [
        "project-east", "00012345678", "0001234567890", "00012345678a", "/00123456789", "00012345678:", "0001234567é",
    ] {
        assert!(aws_account_id(invalid).is_err());
    }
}

pub struct S3CellAccounts {
    registers: Arc<crate::registers::S3IssuerRegisters>,
    cell: String,
}

impl S3CellAccounts {
    pub fn new(registers: Arc<crate::registers::S3IssuerRegisters>, cell: String) -> Self {
        Self { registers, cell }
    }
}

#[async_trait]
impl CellAccountSource for S3CellAccounts {
    async fn current(&self, account: &AccountId) -> Result<Option<CellAccount>> {
        let key = account_key(&self.cell, account)?;
        self.registers.read(key.as_str()).await?.map(|bytes| decode_account(&bytes)).transpose()
    }
}

//! Point reads of Control's durable account view over the issuer's read-only S3 grant.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_identity::issuer_records::accounts::{CellAccountSource, account_key, decode_account};
use rtdb_domain::cell_account::{AccountId, CellAccount};
use rtdb_value::error::Result;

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

//! Account values shared by cell administration and certificate admission.

use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};

use rtdb_value::error::{Anomaly, Result};

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct AccountId(String);

impl AccountId {
    pub fn parse(account: &str) -> Result<Self> {
        if account.len() != 12 || !account.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(Anomaly::from_code(rtdb_value::errors::ACCOUNT_ID, "Expected a twelve-digit AWS account id"));
        }
        Ok(Self(account.to_owned()))
    }

    pub fn as_str(&self) -> &str { &self.0 }
}

impl TryFrom<String> for AccountId {
    type Error = Anomaly;

    fn try_from(account: String) -> Result<Self> { Self::parse(&account) }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum CellAccountState {
    Open,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CellAccount {
    pub revision: NonZeroU64,
    pub state: CellAccountState,
}

/// A live page of the cell's account registers in ascending account-id order.
#[derive(Debug)]
pub struct CellAccountPage {
    pub accounts: Vec<(AccountId, CellAccount)>,
    pub next_after: Option<AccountId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccountEdit {
    Recorded(CellAccount),
    Conflict(Option<CellAccount>),
}

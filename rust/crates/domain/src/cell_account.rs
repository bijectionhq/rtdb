//! Account values shared by cell administration and certificate admission.

#![allow(unexpected_cfgs)]

use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};

use rtdb_value::error::{Anomaly, Result};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

use crate::names::syntax::is_account_id;
#[cfg(verus_keep_ghost)]
use crate::names::syntax::account_id;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Deserialize)))]
pub struct AccountId(String);

#[cfg(verus_keep_ghost)]
verus! {

impl AccountId {
    pub closed spec fn text(self) -> Seq<char> { self.0@ }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AccountId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> account_id(encode_utf8(account@)),
        out matches Ok(id) ==> id.text() == account@,
        out matches Err(refusal) ==> refusal.raised_by(rtdb_value::errors::ACCOUNT_ID) && refusal.message is Some,
    ))]
    pub fn parse(account: &str) -> Result<Self> {
        if !is_account_id(account) {
            return Err(Anomaly::from_code(rtdb_value::errors::ACCOUNT_ID, "Expected an account id of 1 to 63 lowercase letters, digits or hyphens"));
        }
        Ok(Self(account.to_owned()))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.text()))]
    pub fn as_str(&self) -> &str { self.0.as_str() }
}

#[cfg(verus_keep_ghost)]
verus! {

impl vstd::std_specs::convert::TryFromSpecImpl<String> for AccountId {
    open spec fn obeys_try_from_spec() -> bool { false }
    closed spec fn try_from_spec(_v: String) -> Result<Self> { arbitrary() }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TryFrom<String> for AccountId {
    type Error = Anomaly;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> account_id(encode_utf8(account@)),
        out matches Ok(id) ==> id.text() == account@,
        out matches Err(refusal) ==> refusal.raised_by(rtdb_value::errors::ACCOUNT_ID) && refusal.message is Some,
    ))]
    fn try_from(account: String) -> Result<Self> { Self::parse(account.as_str()) }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_ids_preserve_provider_names_and_fit_one_segment() {
        let account = "000123456789";
        assert_eq!(AccountId::parse(account).unwrap().as_str(), account);
        assert_eq!(AccountId::parse("project-east-7").unwrap().as_str(), "project-east-7");
        for bad in ["", "../owner", "a/b", "abc.def", "0001234567é", &"a".repeat(64)] {
            assert!(AccountId::parse(bad).is_err());
            assert!(AccountId::try_from(bad.to_owned()).is_err());
        }
    }
}

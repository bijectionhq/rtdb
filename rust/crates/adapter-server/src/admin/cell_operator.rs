//! Cell administration on Control's operator listener.

use std::sync::Arc;

use rtdb_adapter_api::{operator::v1 as proto, data::v1 as data};
use rtdb_cell::control::ControlPlane;
use rtdb_cell::lifecycle::region_recovery::OperatorRecovery;
use rtdb_domain::cell_account::{AccountEdit, AccountId, CellAccount, CellAccountState};
use rtdb_value::error::Anomaly;
use tonic::Status;

use super::account_state_step::{Ordered, ordered};
use super::operator_reads::OperatorReads;
use crate::protocol::{RefusalEffect, status::{WriteStatus, status_from_anomaly, unsupported_status}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod order_step;

#[derive(Clone)]
pub(super) struct CellOperatorService {
    pub plane: Arc<ControlPlane>,
    pub home: Option<AccountId>,
    pub recovery: OperatorRecovery,
}

impl CellOperatorService {
    pub(super) async fn set(&self, body: proto::SetCellAccountRequest) -> Result<proto::SetCellAccountReply, WriteStatus> {
        let (home, account) = told(|| Ok((
            managing(self.home.as_ref(), "SetCellAccount")?, AccountId::parse(&body.account_id).map_err(not_applied)?,
        )))?;
        let state = match ordered(body.state) {
            Some(Ordered::Open) => CellAccountState::Open,
            Some(Ordered::Closed) => CellAccountState::Closed,
            None => {
                return Err(WriteStatus::refused(crate::protocol::status::status_from_refusal(
                    crate::protocol::status::settled_refusal(data::refusal::Reason::InvalidRequest(Default::default())),
                    "The cell account state must be open or closed",
                )));
            }
        };
        use proto::set_cell_account_reply::Outcome;
        let outcome = self.plane.desk().set_cell_account(home, &account, body.expected_revision, state).await
            .map_err(WriteStatus::edited)?;
        let answer = match outcome {
            AccountEdit::Recorded(record) => Outcome::Recorded(encode_record(record)),
            AccountEdit::Conflict(current) => Outcome::Conflict(proto::CellAccountConflict { current: current.map(encode_record) }),
        };
        Ok(proto::SetCellAccountReply { outcome: Some(answer) })
    }
}

impl OperatorReads<'_> {
    pub(super) async fn get(&self, body: proto::GetCellAccountRequest) -> Result<proto::GetCellAccountReply, Status> {
        let home = managing(self.home(), "GetCellAccount")?;
        let account = AccountId::parse(&body.account_id).map_err(not_applied)?;
        let current = self.account(home, &account).await.map_err(not_applied)?;
        Ok(proto::GetCellAccountReply { current: current.map(encode_record) })
    }

    pub(super) async fn list(&self, body: proto::ListCellAccountsRequest) -> Result<proto::ListCellAccountsReply, Status> {
        let home = managing(self.home(), "ListCellAccounts")?;
        let after = body.after_account_id.as_deref().map(AccountId::parse).transpose().map_err(not_applied)?;
        let page = self.accounts(home, after.as_ref(), body.limit).await.map_err(not_applied)?;
        Ok(proto::ListCellAccountsReply {
            accounts: page.accounts.into_iter().map(|(account, record)| proto::CellAccountEntry {
                account_id: account.as_str().to_owned(),
                record: Some(encode_record(record)),
            }).collect(),
            next_after_account_id: page.next_after.map(|account| account.as_str().to_owned()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_account_opens_only_by_the_number_that_says_open() {
        assert_eq!(ordered(proto::CellAccountState::Open.into()), Some(Ordered::Open));
        assert_eq!(ordered(proto::CellAccountState::Closed.into()), Some(Ordered::Closed));
        for unsaid in [proto::CellAccountState::Unspecified.into(), -1, 3] { assert_eq!(ordered(unsaid), None); }
    }
}

/// The account that owns the cell, for a call about the accounts that it manages.
fn managing<'a>(home: Option<&'a AccountId>, method: &'static str) -> Result<&'a AccountId, Status> {
    home.ok_or_else(|| unsupported_status(method, "This cell does not manage AWS cell accounts"))
}

pub(super) fn not_applied(error: Anomaly) -> Status {
    status_from_anomaly(error, RefusalEffect::NotApplied)
}

/// What an edit reads of its request before anything is handed on.
pub(super) fn told<T>(read: impl FnOnce() -> Result<T, Status>) -> Result<T, WriteStatus> { read().map_err(WriteStatus::refused) }

fn encode_record(record: CellAccount) -> proto::CellAccountRecord {
    let state = order_step::state_number(matches!(record.state, CellAccountState::Open));
    proto::CellAccountRecord { revision: record.revision.get(), state }
}

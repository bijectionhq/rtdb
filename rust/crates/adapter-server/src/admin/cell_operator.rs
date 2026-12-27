//! Cell administration on Control's operator listener.

use std::sync::Arc;

use rtdb_adapter_api::{operator::v1 as proto, cell::v1 as cell, data::v1 as data, status::invalid_request_status};
use rtdb_adapter_api::evidence::{recovery_certificate, recovery_certificate_read, recovery_envelope::RecoveryCertificateEnvelope};
use rtdb_cell::control::ControlPlane;
use rtdb_cell::lifecycle::region_recovery::{DestroyedRegionRequest, OperatorRecovery, SurvivingCertificateRequest};
use rtdb_keys::family_head::recovery::CertificateReadRefusal;
use rtdb_domain::cell_account::{AccountEdit, AccountId, CellAccount, CellAccountState};
use rtdb_value::error::Anomaly;
use tonic::Status;

use super::account_state_step::{Ordered, ordered};
use super::operator_reads::OperatorReads;
use crate::protocol::{RefusalEffect, status::{WriteStatus, status_from_anomaly, unsupported_status}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order_step;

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

    pub(super) async fn record_destroyed_region(&self, body: proto::RecordDestroyedRegionRequest) -> Result<proto::DestroyedRegion, WriteStatus> {
        let (port, request) = told(|| {
            let port = self.recovery.service().map_err(not_applied)?;
            let database = uuid::Uuid::from_slice(&body.database_id)
                .map_err(|_| invalid_request_status("A replacement database ID is required"))?;
            let loss = uuid::Uuid::from_slice(&body.loss_operation_id)
                .map_err(|_| invalid_request_status("The operation ID of the declared loss is required"))?;
            Ok((port, DestroyedRegionRequest {
                database, source_cell: body.source_cell, loss, statement: body.statement,
            }))
        })?;
        let recorded = port.record_destroyed(request).await.map_err(WriteStatus::edited)?;
        let destroyed = recorded.statement.destroyed;
        Ok(proto::DestroyedRegion {
            source_cell: destroyed.source_cell,
            loss_operation_id: destroyed.loss.as_bytes().to_vec(),
            replacement_cell: destroyed.replacement_cell,
            statement: destroyed.statement,
            signature: recorded.statement.signature,
            recorded_micros: recorded.recorded_at.0,
        })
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

    pub(super) async fn read_recovery(&self, body: proto::ReadCellRecoveryRequest) -> Result<proto::ReadCellRecoveryReply, Status> {
        if !order_step::names_cell(body.source_cell.len()) { return Err(invalid_request_status("A source Cell is required")); }
        let port = self.coverage().map_err(not_applied)?;
        let Some((certificate, view)) = port.latest(&body.source_cell).await.map_err(not_applied)? else {
            let kind = rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::IncompleteHistory);
            return Err(not_applied(Anomaly::from_code(kind.code(), "The source Cell has no certified recovery cut")));
        };
        recovery_certificate::verify_latest_cell_cut(&certificate, &body.source_cell, &view).map_err(not_applied)?;
        Ok(proto::ReadCellRecoveryReply {
            certificate: Some(RecoveryCertificateEnvelope::hosted_quorum(&certificate).to_wire()),
            view: Some(recovery_certificate::encode_view(&view)),
        })
    }

    pub(super) async fn read_surviving_certificate(
        &self, body: proto::ReadSurvivingRecoveryCertificateRequest,
    ) -> Result<proto::ReadSurvivingRecoveryCertificateReply, Status> {
        use proto::read_surviving_recovery_certificate_reply::Outcome;

        let source_cell = rtdb_domain::names::CellName::try_from(body.source_cell)
            .map_err(|_| invalid_request_status("A valid source Cell is required"))?;
        let source_database = uuid::Uuid::from_slice(&body.source_database_id).ok().filter(|id| !id.is_nil())
            .ok_or_else(|| invalid_request_status("A nonzero source database UUID is required"))?;
        let manifest_digest = body.manifest_digest.as_slice().try_into()
            .map_err(|_| invalid_request_status("A 32-byte manifest digest is required"))?;
        let replacement = body.replacement.as_ref().map(recovery_certificate::decode_birth).transpose().map_err(invalid_evidence)?;
        let request = SurvivingCertificateRequest { source_cell, source_database, manifest_digest, replacement };

        let outcome = match self.surviving_certificate(request).await {
            Ok(opened) => Outcome::Certificate(encode_surviving(opened)),
            Err(CertificateReadRefusal::Unavailable(_)) => Outcome::RecoveryCertificateUnavailable(data::Empty {}),
            Err(CertificateReadRefusal::Integrity(_)) => Outcome::RecoveryCertificateIntegrity(data::Empty {}),
        };
        Ok(proto::ReadSurvivingRecoveryCertificateReply { outcome: Some(outcome) })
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

fn invalid_evidence(_: Anomaly) -> Status {
    invalid_request_status("Regional recovery evidence is malformed")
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

fn encode_surviving(opened: rtdb_cell::lifecycle::region_recovery::SurvivingCertificate) -> proto::SurvivingRecoveryCertificate {
    proto::SurvivingRecoveryCertificate {
        cell_recovery: Some(proto::ReadCellRecoveryReply {
            certificate: Some(RecoveryCertificateEnvelope::hosted_quorum(&opened.certificate).to_wire()),
            view: Some(recovery_certificate::encode_view(&opened.view)),
        }),
        checked_root: opened.checked_root.map(|root| root.to_vec()),
        control_spki: opened.control_spki,
        sealed_certificate: opened.database.certificate.to_vec(),
        certified_head: Some(recovery_certificate_read::encode_certified_head(&opened.database)),
        checked_family_head: Some(recovery_certificate_read::encode_family_head(opened.database.checked_head)),
        witnessed_now_micros: opened.database.witnessed_now.0,
    }
}

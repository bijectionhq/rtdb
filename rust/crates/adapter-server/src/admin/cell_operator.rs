//! Cell administration on Control's operator listener.

use std::sync::Arc;

use rtdb_adapter_api::{carried::{self, ImportForm}, operator::v1 as proto, cell::v1 as cell, data::v1 as data, status::{field_refused, invalid_request_status}};
use rtdb_adapter_api::evidence::{recovery_certificate, recovery_certificate_read};
use rtdb_cell::control::ControlPlane;
use rtdb_keys::family_head::recovery::replaced::RegionHoldDecision;
use rtdb_cell::lifecycle::region_recovery::installer::ReleaseOrder;
use rtdb_cell::lifecycle::region_recovery::{DestroyedRegionRequest, ImportRequest, OperatorRecovery, SurvivingCertificateRequest};
use rtdb_keys::family_head::recovery::{CertificateReadRefusal, cell::AdmittedLoss};
use rtdb_domain::cell_account::{AccountEdit, AccountId, CellAccount, CellAccountState};
use rtdb_value::{error::Anomaly, outcome::Fate, timestamp::Timestamp};
use rtdb_wire::told::holds::{RegionForm, RegionRuling, region_of};
use tonic::Status;

use super::account_state_step::{Ordered, ordered};
use super::operator_reads::OperatorReads;
use crate::protocol::{RefusalEffect, status::{status_from_anomaly, unsupported_status}};

mod fence_rebuild;

#[derive(Clone)]
pub(super) struct CellOperatorService {
    pub plane: Arc<ControlPlane>,
    pub home: Option<AccountId>,
    pub recovery: OperatorRecovery,
}

impl CellOperatorService {
    pub(super) async fn set(&self, body: proto::SetCellAccountRequest) -> Result<proto::SetCellAccountReply, Status> {
        let home = managing(self.home.as_ref(), "SetCellAccount")?;
        let account = AccountId::parse(&body.account_id).map_err(not_applied)?;
        let state = match ordered(body.state) {
            Some(Ordered::Open) => CellAccountState::Open,
            Some(Ordered::Closed) => CellAccountState::Closed,
            None => {
                return Err(crate::protocol::status::status_from_refusal(
                    crate::protocol::status::settled_refusal(data::refusal::Reason::InvalidRequest(Default::default())),
                    "The cell account state must be open or closed",
                ));
            }
        };
        use proto::set_cell_account_reply::Outcome;
        let outcome = self.plane.desk().set_cell_account(home, &account, body.expected_revision, state).await
            .map_err(edit_refusal)?;
        let answer = match outcome {
            AccountEdit::Recorded(record) => Outcome::Recorded(encode_record(record)),
            AccountEdit::Conflict(current) => Outcome::Conflict(proto::CellAccountConflict { current: current.map(encode_record) }),
        };
        Ok(proto::SetCellAccountReply { outcome: Some(answer) })
    }

    pub(super) async fn fence_recovery(&self, body: proto::FenceRegionLossRequest) -> Result<cell::RegionLossReaderGrant, Status> {
        let port = self.recovery.service().map_err(not_applied)?;
        let loss = recovery_certificate::decode_loss(required(body.loss.as_ref())?).map_err(invalid_evidence)?;
        if body.reader_expires_at_micros <= 0 {
            return Err(invalid_request_status("A region loss fence names its partner reader expiry"));
        }
        let admitted = AdmittedLoss { loss, reader_expires_at: Timestamp(body.reader_expires_at_micros) };
        let certificate = recovery_certificate::decode(required(body.certificate.as_ref())?).map_err(invalid_evidence)?;
        let grant = port.fence(admitted, certificate).await.map_err(edit_refusal)?;
        Ok(recovery_certificate::encode_grant(&grant))
    }

    pub(super) async fn import_recovery(&self, body: proto::RegionRecoveryImportRequest) -> Result<cell::DeclaredLossBirth, Status> {
        let port = self.recovery.service().map_err(not_applied)?;
        let fence = recovery_certificate::decode_fence(required(body.fence.as_ref())?).map_err(invalid_evidence)?;
        let certificate = recovery_certificate::decode(required(body.certificate.as_ref())?).map_err(invalid_evidence)?;
        let ImportForm { source, replacement } = carried::import(&body);
        let source = uuid::Uuid::from_slice(source)
            .map_err(|_| invalid_request_status("A source database ID is required"))?;
        let replacement = uuid::Uuid::from_slice(replacement)
            .map_err(|_| invalid_request_status("A replacement database ID is required"))?;
        let receipt = port.import(ImportRequest { certificate, fence, source, replacement }).await.map_err(edit_refusal)?;
        Ok(recovery_certificate::encode_birth(&receipt))
    }

    pub(super) async fn record_destroyed_region(&self, body: proto::RecordDestroyedRegionRequest) -> Result<proto::DestroyedRegion, Status> {
        let port = self.recovery.service().map_err(not_applied)?;
        let database = uuid::Uuid::from_slice(&body.database_id)
            .map_err(|_| invalid_request_status("A replacement database ID is required"))?;
        let loss = uuid::Uuid::from_slice(&body.loss_operation_id)
            .map_err(|_| invalid_request_status("The operation ID of the declared loss is required"))?;
        let recorded = port.record_destroyed(DestroyedRegionRequest {
            database, source_cell: body.source_cell, loss, statement: body.statement, holds: decode_holds(body.holds)?,
        }).await.map_err(edit_refusal)?;
        let destroyed = recorded.statement.destroyed;
        Ok(proto::DestroyedRegion {
            source_cell: destroyed.source_cell,
            loss_operation_id: destroyed.loss.as_bytes().to_vec(),
            replacement_cell: destroyed.replacement_cell,
            statement: destroyed.statement,
            signature: recorded.statement.signature,
            recorded_micros: recorded.recorded_at.0,
            holds: Some(encode_holds(destroyed.holds)),
        })
    }

    pub(super) async fn release_region_import(&self, body: proto::ReleaseRegionImportRequest) -> Result<proto::RegionImportReleased, Status> {
        let port = self.recovery.service().map_err(not_applied)?;
        let id = |bytes: &[u8], what: &'static str| uuid::Uuid::from_slice(bytes).map_err(|_| invalid_request_status(what));
        let order = ReleaseOrder {
            operation: id(&body.loss_operation_id, "The operation ID of the declared loss is required")?,
            source: id(&body.source_database_id, "A source database ID is required")?,
            replacement: id(&body.replacement_database_id, "A replacement database ID is required")?,
            source_cell: body.source_cell,
        };
        port.release_import(order.clone()).await.map_err(edit_refusal)?;
        let ReleaseOrder { source_cell, source, replacement, .. } = order;
        let looked_at = format!(
            "The import record of {source} named {replacement} without a receipt, the ID {replacement} was spent without a birth from \
             this import, and the witness of {source_cell} named no replacement for {source}",
        );
        tracing::warn!(%source, %replacement, source_cell, "An operator freed a source database from its import: {looked_at}");
        Ok(proto::RegionImportReleased { looked_at })
    }
}

fn decode_holds(holds: Option<proto::RegionHoldDecision>) -> Result<RegionHoldDecision, Status> {
    use proto::region_hold_decision::Decision;
    let told = holds.and_then(|holds| holds.decision);
    let form = told.as_ref().map(|told| match told {
        Decision::NoneStands(none) => RegionForm::NoneStands { readings: &none.readings_digest, read_micros: none.read_micros },
        Decision::Released(released) => RegionForm::Released { statement: &released.statement_digest },
        Decision::NoInstallation(_) => RegionForm::NoInstallation,
    });
    Ok(match region_of(form).map_err(field_refused)? {
        RegionRuling::NoneStands { readings, read_micros } => RegionHoldDecision::NoneStands { readings, read_at: Timestamp(read_micros) },
        RegionRuling::Released { statement } => RegionHoldDecision::Released { statement },
        RegionRuling::NoInstallation => RegionHoldDecision::NoInstallation,
    })
}

fn encode_holds(holds: RegionHoldDecision) -> proto::RegionHoldDecision {
    proto::RegionHoldDecision::of(&match holds {
        RegionHoldDecision::NoneStands { readings, read_at } => RegionRuling::NoneStands { readings, read_micros: read_at.0 },
        RegionHoldDecision::Released { statement } => RegionRuling::Released { statement },
        RegionHoldDecision::NoInstallation => RegionRuling::NoInstallation,
    })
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

    /// The stable fence actor digest of one operator-named identity in this cell, by the same derivation that identity's
    /// own authenticated calls use. It grants nothing: a forced swap or rebuild still names the digest explicitly.
    pub(super) async fn resolve_fence_actor(&self, body: proto::ResolveFenceActorRequest) -> Result<proto::ResolveFenceActorReply, Status> {
        let realm = rtdb_domain::names::CellName::try_from(self.cell().to_owned()).map_err(not_applied)?;
        resolve_fence_actor(&realm, body)
    }

    pub(super) async fn read_recovery(&self, body: proto::ReadCellRecoveryRequest) -> Result<proto::ReadCellRecoveryReply, Status> {
        if body.source_cell.is_empty() { return Err(invalid_request_status("A source Cell is required")); }
        let port = self.coverage().map_err(not_applied)?;
        let Some((certificate, view)) = port.latest(&body.source_cell).await.map_err(not_applied)? else {
            let kind = rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::IncompleteHistory);
            return Err(not_applied(Anomaly::from_code(kind.code(), "The source Cell has no certified recovery cut")));
        };
        recovery_certificate::verify_latest_cell_cut(&certificate, &body.source_cell, &view).map_err(not_applied)?;
        Ok(proto::ReadCellRecoveryReply {
            certificate: Some(recovery_certificate::encode(&certificate)),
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
        let installation = body.installation.as_ref().map(recovery_certificate::decode_birth).transpose().map_err(invalid_evidence)?;
        let request = SurvivingCertificateRequest { source_cell, source_database, manifest_digest, installation };

        let outcome = match self.surviving_certificate(request).await {
            Ok(opened) => Outcome::Certificate(proto::SurvivingRecoveryCertificate {
                cell_recovery: Some(proto::ReadCellRecoveryReply {
                    certificate: Some(recovery_certificate::encode(&opened.certificate)),
                    view: Some(recovery_certificate::encode_view(&opened.view)),
                }),
                checked_root: opened.checked_root.map(|root| root.to_vec()),
                control_spki: opened.control_spki,
                sealed_certificate: opened.database.certificate.to_vec(),
                certified_head: Some(recovery_certificate_read::encode_certified_head(&opened.database)),
                checked_family_head: Some(recovery_certificate_read::encode_family_head(opened.database.checked_head)),
                witnessed_now_micros: opened.database.witnessed_now.0,
            }),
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
    fn the_operator_fence_actor_read_resolves_the_digest_a_capability_holder_derives_for_itself() {
        use cell::identity_selector::{CapabilityKey, Identity};
        use rtdb_domain::{names::CellName, tenant::TenantSelector};

        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let named = |cell: &str, key_digest: Vec<u8>| proto::ResolveFenceActorRequest {
            identity: Some(cell::IdentitySelector {
                identity: Some(Identity::CapabilityKey(CapabilityKey { cell: cell.into(), key_digest: key_digest.into() })),
            }),
        };
        let resolved = resolve_fence_actor(&cell, named("cell", vec![7; 32])).unwrap();
        let derived = rtdb_auth::fence_actor_digest(Some(TenantSelector::CapabilityKey { cell: cell.clone(), key_digest: [7; 32] }))
            .unwrap();
        assert_eq!(resolved.fence_actor.as_slice(), &derived);
        assert_ne!(resolve_fence_actor(&cell, named("cell", vec![8; 32])).unwrap().fence_actor, resolved.fence_actor);

        let elsewhere = resolve_fence_actor(&cell, named("other", vec![7; 32])).unwrap_err();
        assert_eq!(elsewhere.code(), tonic::Code::PermissionDenied, "another cell's key has no stable actor here");
        assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&elsewhere).unwrap().kind, rtdb_auth::errors::NO_STABLE_ACTOR.kind);
        assert!(resolve_fence_actor(&cell, named("cell", vec![7; 31])).is_err(), "a key digest is 32 bytes");
        assert_eq!(resolve_fence_actor(&cell, proto::ResolveFenceActorRequest::default()).unwrap_err().code(),
            tonic::Code::InvalidArgument);
    }

    #[test]
    fn an_account_opens_only_by_the_number_that_says_open() {
        assert_eq!(ordered(proto::CellAccountState::Open.into()), Some(Ordered::Open));
        assert_eq!(ordered(proto::CellAccountState::Closed.into()), Some(Ordered::Closed));
        for unsaid in [proto::CellAccountState::Unspecified.into(), -1, 3] { assert_eq!(ordered(unsaid), None); }
    }

    #[test]
    fn an_edit_that_ran_out_of_time_may_have_applied_and_a_conflicting_one_did_not() {
        use rtdb_value::error::{ConflictKind, InterruptedKind, Kind};

        let effect = |kind: Kind| crate::protocol::status::decode_status_refusal(&edit_refusal(Anomaly::from_code(kind.code(), "refused")))
            .expect("a typed refusal").effect();
        for interrupted in [InterruptedKind::DeadlineExceeded, InterruptedKind::Cancelled, InterruptedKind::CompletionUnknown] {
            assert_eq!(effect(Kind::Interrupted(interrupted)), data::refusal::Effect::MayHaveApplied);
        }
        assert_eq!(effect(Kind::Conflict(ConflictKind::Conflict)), data::refusal::Effect::NotApplied);
    }
}

/// Decodes the named identity and resolves its fence actor in `realm`: a malformed selector is refused with its typed
/// selector code, and one that is no member of `realm` with `rtdb.auth/no-stable-actor`.
fn resolve_fence_actor(
    realm: &rtdb_domain::names::CellName, body: proto::ResolveFenceActorRequest,
) -> Result<proto::ResolveFenceActorReply, Status> {
    let identity = body.identity.ok_or_else(|| invalid_request_status("A fence actor read names one identity"))?;
    let selector = crate::protocol::decode::cell::identity_selector(identity).map_err(not_applied)?;
    let actor = rtdb_auth::fence_actor_digest(rtdb_auth::named_stable_actor(realm, &selector)).map_err(not_applied)?;
    Ok(proto::ResolveFenceActorReply {
        fence_actor: crate::protocol::fences::actor_to_wire(rtdb_typed::fence::FenceActor::new(actor)).to_vec(),
    })
}

/// The account that owns the cell, for a call about the accounts that it manages.
fn managing<'a>(home: Option<&'a AccountId>, method: &'static str) -> Result<&'a AccountId, Status> {
    home.ok_or_else(|| unsupported_status(method, "This cell does not manage AWS cell accounts"))
}

fn required<T>(field: Option<&T>) -> Result<&T, Status> {
    field.ok_or_else(|| invalid_request_status("Regional recovery evidence is required"))
}

fn invalid_evidence(_: Anomaly) -> Status {
    invalid_request_status("Regional recovery evidence is malformed")
}

pub(super) fn not_applied(error: Anomaly) -> Status {
    status_from_anomaly(error, RefusalEffect::NotApplied)
}

/// The refusal of an edit that was handed to its owner. An edit that was cancelled or ran out of time may have applied.
pub(super) fn edit_refusal(error: Anomaly) -> Status {
    let effect = match error.fate_after_send() {
        Fate::Unknown { .. } => RefusalEffect::MayHaveApplied,
        Fate::Refused | Fate::Transient => RefusalEffect::NotApplied,
    };
    status_from_anomaly(error, effect)
}

fn encode_record(record: CellAccount) -> proto::CellAccountRecord {
    let state = match record.state {
        CellAccountState::Open => proto::CellAccountState::Open,
        CellAccountState::Closed => proto::CellAccountState::Closed,
    };
    proto::CellAccountRecord { revision: record.revision.get(), state: state as i32 }
}

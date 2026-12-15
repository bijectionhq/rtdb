//! Cell lifecycle operations on the same-cell control mTLS listener.

use std::{
    sync::Arc,
};

use rtdb_adapter_api::{cell::v1 as proto, cell_paths, data::v1 as data, status::invalid_request_status};
use rtdb_adapter_api::evidence::{recovery_certificate, recovery_certificate_read};
use rtdb_cell::control::ControlPlane;
use rtdb_cell::lifecycle::region_recovery::{ImportRequest, OperatorRecovery, SurvivingCertificateRequest};
use rtdb_keys::family_head::recovery::{CertificateReadRefusal, cell::AdmittedLoss};
use rtdb_domain::cell_account::{AccountEdit, AccountId, CellAccount, CellAccountState};
use rtdb_value::{error::{Anomaly, OutcomeEffect}, timestamp::Timestamp};
use tonic::{
    Request, Response, Status,
    body::Body,
    server::NamedService,
};
use tonic_prost::ProstCodec;
use crate::dispatch::streaming_route;

use crate::protocol::{RefusalEffect, status::{status_from_anomaly, unsupported_status}};

mod fence_rebuild;


#[derive(Clone)]
pub(super) struct CellOperatorService {
    pub accounts: Option<(Arc<ControlPlane>, Option<AccountId>)>,
    pub recovery: OperatorRecovery,
}

impl CellOperatorService {
    fn configured_accounts(&self, method: &'static str) -> Result<(&ControlPlane, &AccountId), Status> {
        self.accounts.as_ref().and_then(|(plane, home)| home.as_ref().map(|home| (plane.as_ref(), home)))
            .ok_or_else(|| unsupported_status(method, "This cell does not manage AWS cell accounts"))
    }

    async fn set(&self, body: proto::SetCellAccountRequest) -> Result<proto::SetCellAccountReply, Status> {
        let (plane, home) = self.configured_accounts("SetCellAccount")?;
        let account = AccountId::parse(&body.account_id).map_err(not_applied)?;
        let state = match proto::CellAccountState::try_from(body.state) {
            Ok(proto::CellAccountState::Open) => CellAccountState::Open,
            Ok(proto::CellAccountState::Closed) => CellAccountState::Closed,
            Ok(proto::CellAccountState::Unspecified) | Err(_) => {
                return Err(crate::protocol::status::status_from_refusal(
                    data::Refusal::new(data::refusal::Reason::InvalidRequest(data::Empty {}), RefusalEffect::NotApplied),
                    "The cell account state must be open or closed",
                ));
            }
        };
        use proto::set_cell_account_reply::Outcome;
        let outcome = plane.desk().set_cell_account(home, &account, body.expected_revision, state).await
            .map_err(edit_refusal)?;
        let answer = match outcome {
            AccountEdit::Recorded(record) => Outcome::Recorded(encode_record(record)),
            AccountEdit::Conflict(current) => Outcome::Conflict(proto::CellAccountConflict { current: current.map(encode_record) }),
        };
        Ok(proto::SetCellAccountReply { outcome: Some(answer) })
    }

    async fn get(&self, body: proto::GetCellAccountRequest) -> Result<proto::GetCellAccountReply, Status> {
        let (plane, home) = self.configured_accounts("GetCellAccount")?;
        let account = AccountId::parse(&body.account_id).map_err(not_applied)?;
        let current = plane.desk().get_cell_account(home, &account).await.map_err(not_applied)?;
        Ok(proto::GetCellAccountReply { current: current.map(encode_record) })
    }

    async fn list(&self, body: proto::ListCellAccountsRequest) -> Result<proto::ListCellAccountsReply, Status> {
        let (plane, home) = self.configured_accounts("ListCellAccounts")?;
        let after = body.after_account_id.as_deref().map(AccountId::parse).transpose().map_err(not_applied)?;
        let page = plane.desk().list_cell_accounts(home, after.as_ref(), body.limit).await.map_err(not_applied)?;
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
    async fn resolve_fence_actor(&self, body: proto::ResolveFenceActorRequest) -> Result<proto::ResolveFenceActorReply, Status> {
        let (plane, _) = self.accounts.as_ref()
            .ok_or_else(|| unsupported_status("ResolveFenceActor", "This listener hosts no control plane"))?;
        let realm = rtdb_domain::names::CellName::try_from(plane.desk().cell().as_str().to_owned()).map_err(not_applied)?;
        resolve_fence_actor(&realm, body)
    }

    async fn read_recovery(&self, body: proto::ReadCellRecoveryRequest) -> Result<proto::ReadCellRecoveryReply, Status> {
        if body.source_cell.is_empty() { return Err(invalid_request_status("A source Cell is required")); }
        let port = self.recovery.service().map_err(not_applied)?;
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

    async fn read_surviving_certificate(
        &self, body: proto::ReadSurvivingRecoveryCertificateRequest,
    ) -> Result<proto::ReadSurvivingRecoveryCertificateReply, Status> {
        use proto::read_surviving_recovery_certificate_reply::Outcome;

        let source_cell = rtdb_domain::names::CellName::try_from(body.source_cell)
            .map_err(|_| invalid_request_status("A valid source Cell is required"))?;
        let source_database = uuid::Uuid::from_slice(&body.source_database_id).ok().filter(|id| !id.is_nil())
            .ok_or_else(|| invalid_request_status("A nonzero source database UUID is required"))?;
        let manifest_digest = body.manifest_digest.as_ref().try_into()
            .map_err(|_| invalid_request_status("A 32-byte manifest digest is required"))?;
        let request = SurvivingCertificateRequest { source_cell, source_database, manifest_digest };

        let checked = match self.recovery.service() {
            Ok(port) => port.read_surviving_certificate(request).await,
            Err(error) => Err(error.into()),
        };
        let outcome = match checked {
            Ok(opened) => Outcome::Certificate(proto::SurvivingRecoveryCertificate {
                cell_recovery: Some(proto::ReadCellRecoveryReply {
                    certificate: Some(recovery_certificate::encode(&opened.certificate)),
                    view: Some(recovery_certificate::encode_view(&opened.view)),
                }),
                sealed_certificate: bytes::Bytes::copy_from_slice(opened.database.sealed_certificate()),
                certified_head: Some(recovery_certificate_read::encode_certified_head(&opened.database)),
                checked_family_head: Some(recovery_certificate_read::encode_family_head(opened.database.checked_head())),
                witnessed_now_micros: opened.database.witnessed_now().0,
            }),
            Err(CertificateReadRefusal::Unavailable(_)) => Outcome::RecoveryCertificateUnavailable(data::Empty {}),
            Err(CertificateReadRefusal::Integrity(_)) => Outcome::RecoveryCertificateIntegrity(data::Empty {}),
        };
        Ok(proto::ReadSurvivingRecoveryCertificateReply { outcome: Some(outcome) })
    }

    async fn fence_recovery(&self, body: proto::FenceRegionLossRequest) -> Result<proto::RegionLossWriterFence, Status> {
        let port = self.recovery.service().map_err(not_applied)?;
        let loss = recovery_certificate::decode_loss(required(body.loss.as_ref())?).map_err(invalid_evidence)?;
        if body.reader_expires_at_micros <= 0 {
            return Err(invalid_request_status("A region loss fence names its partner reader expiry"));
        }
        let admitted = AdmittedLoss { loss, reader_expires_at: Timestamp(body.reader_expires_at_micros) };
        let certificate = recovery_certificate::decode(required(body.certificate.as_ref())?).map_err(invalid_evidence)?;
        let fence = port.fence(admitted, certificate).await.map_err(edit_refusal)?;
        Ok(recovery_certificate::encode_fence(&fence))
    }

    async fn import_recovery(&self, body: proto::RegionRecoveryImportRequest) -> Result<proto::DeclaredLossBirth, Status> {
        let port = self.recovery.service().map_err(not_applied)?;
        let fence = recovery_certificate::decode_fence(required(body.fence.as_ref())?).map_err(invalid_evidence)?;
        let certificate = recovery_certificate::decode(required(body.certificate.as_ref())?).map_err(invalid_evidence)?;
        let source = uuid::Uuid::from_slice(&body.source_database_id)
            .map_err(|_| invalid_request_status("A source database ID is required"))?;
        let replacement = uuid::Uuid::from_slice(&body.replacement_database_id)
            .map_err(|_| invalid_request_status("A replacement database ID is required"))?;
        let receipt = port.import(ImportRequest { certificate, fence, source, replacement }).await.map_err(edit_refusal)?;
        Ok(recovery_certificate::encode_birth(&receipt))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn whole_cell_recovery_refuses_while_the_activation_gate_is_closed() {
        let service = CellOperatorService { accounts: None, recovery: OperatorRecovery::Disabled };
        let read = service.read_recovery(proto::ReadCellRecoveryRequest { source_cell: "source".into() }).await.unwrap_err();
        let fence = service.fence_recovery(proto::FenceRegionLossRequest::default()).await.unwrap_err();
        let import = service.import_recovery(proto::RegionRecoveryImportRequest::default()).await.unwrap_err();
        for refusal in [read, fence, import] {
            assert_eq!(refusal.code(), tonic::Code::Unavailable);
        }
    }

    #[tokio::test]
    async fn a_fence_actor_read_needs_the_control_plane() {
        let service = CellOperatorService { accounts: None, recovery: OperatorRecovery::Disabled };
        let refused = service.resolve_fence_actor(proto::ResolveFenceActorRequest::default()).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Unimplemented);
    }

    #[test]
    fn the_operator_fence_actor_read_resolves_the_digest_a_capability_holder_derives_for_itself() {
        use proto::identity_selector::{CapabilityKey, Identity};
        use rtdb_domain::{names::CellName, tenant::TenantSelector};

        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let named = |cell: &str, key_digest: Vec<u8>| proto::ResolveFenceActorRequest {
            identity: Some(proto::IdentitySelector {
                identity: Some(Identity::CapabilityKey(CapabilityKey { cell: cell.into(), key_digest: key_digest.into() })),
            }),
        };
        let resolved = resolve_fence_actor(&cell, named("cell", vec![7; 32])).unwrap();
        let derived = rtdb_auth::fence_actor_digest(Some(TenantSelector::CapabilityKey { cell: cell.clone(), key_digest: [7; 32] }))
            .unwrap();
        assert_eq!(resolved.fence_actor.as_ref(), &derived);
        assert_ne!(resolve_fence_actor(&cell, named("cell", vec![8; 32])).unwrap().fence_actor, resolved.fence_actor);

        let elsewhere = resolve_fence_actor(&cell, named("other", vec![7; 32])).unwrap_err();
        assert_eq!(elsewhere.code(), tonic::Code::PermissionDenied, "another cell's key has no stable actor here");
        assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&elsewhere).unwrap().kind, rtdb_auth::errors::NO_STABLE_ACTOR.kind);
        assert!(resolve_fence_actor(&cell, named("cell", vec![7; 31])).is_err(), "a key digest is 32 bytes");
        assert_eq!(resolve_fence_actor(&cell, proto::ResolveFenceActorRequest::default()).unwrap_err().code(),
            tonic::Code::InvalidArgument);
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
        fence_actor: crate::protocol::fences::actor_to_wire(rtdb_typed::fence::FenceActor::new(actor)),
    })
}

fn required<T>(field: Option<&T>) -> Result<&T, Status> {
    field.ok_or_else(|| invalid_request_status("Regional recovery evidence is required"))
}

fn invalid_evidence(_: Anomaly) -> Status {
    invalid_request_status("Regional recovery evidence is malformed")
}

fn not_applied(error: Anomaly) -> Status {
    status_from_anomaly(error, RefusalEffect::NotApplied)
}

fn edit_refusal(error: Anomaly) -> Status {
    let effect = match error.effect() {
        OutcomeEffect::MayHaveApplied => RefusalEffect::MayHaveApplied,
        OutcomeEffect::NotApplied => RefusalEffect::NotApplied,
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

impl NamedService for CellOperatorService {
    const NAME: &'static str = cell_paths::SERVICE;
}

crate::dispatch::http_service!(CellOperatorService);

impl CellOperatorService {
    fn dispatch(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        match request.uri().path() {
            cell_paths::SET_CELL_ACCOUNT =>
                {
                let service = self.clone();
                streaming_route!(unary, request, move |request: Request<proto::SetCellAccountRequest>| async move {
                    service.set(request.into_inner()).await.map(Response::new)
                }, ProstCodec::default(), Some(1024), Some(crate::cell::service::MAX_MESSAGE_BYTES))
            },
            cell_paths::GET_CELL_ACCOUNT =>
                {
                let service = self.clone();
                streaming_route!(unary, request, move |request: Request<proto::GetCellAccountRequest>| async move {
                    service.get(request.into_inner()).await.map(Response::new)
                }, ProstCodec::default(), Some(1024), Some(crate::cell::service::MAX_MESSAGE_BYTES))
            },
            cell_paths::LIST_CELL_ACCOUNTS =>
                {
                let service = self.clone();
                streaming_route!(unary, request, move |request: Request<proto::ListCellAccountsRequest>| async move {
                    service.list(request.into_inner()).await.map(Response::new)
                }, ProstCodec::default(), Some(1024), Some(crate::cell::service::MAX_MESSAGE_BYTES))
            },
            cell_paths::RESOLVE_FENCE_ACTOR =>
                {
                let service = self.clone();
                streaming_route!(unary, request, move |request: Request<proto::ResolveFenceActorRequest>| async move {
                    service.resolve_fence_actor(request.into_inner()).await.map(Response::new)
                }, ProstCodec::default(), Some(1024), Some(crate::cell::service::MAX_MESSAGE_BYTES))
            },
            cell_paths::REBUILD_FENCE_REGISTERS =>
                {
                let service = self.clone();
                streaming_route!(unary, request, move |request: Request<proto::RebuildFenceRegistersRequest>| async move {
                    let operator = request.extensions().get::<rtdb_trust::operator::FramedOperator>().cloned();
                    service.rebuild_fence_registers(operator, request.into_inner()).await.map(Response::new)
                }, ProstCodec::default(), Some(1024), Some(crate::cell::service::MAX_MESSAGE_BYTES))
            },
            cell_paths::READ_FENCE_REBUILD =>
                {
                let service = self.clone();
                streaming_route!(unary, request, move |request: Request<proto::ReadFenceRebuildRequest>| async move {
                    let operator = request.extensions().get::<rtdb_trust::operator::FramedOperator>().cloned();
                    service.read_fence_rebuild(operator, request.into_inner()).await.map(Response::new)
                }, ProstCodec::default(), Some(1024), Some(crate::cell::service::MAX_MESSAGE_BYTES))
            },
            cell_paths::DISPOSE_FENCE_REBUILD_MEMBER =>
                {
                let service = self.clone();
                streaming_route!(unary, request, move |request: Request<proto::DisposeFenceRebuildMemberRequest>| async move {
                    let operator = request.extensions().get::<rtdb_trust::operator::FramedOperator>().cloned();
                    service.dispose_fence_rebuild_member(operator, request.into_inner()).await.map(Response::new)
                }, ProstCodec::default(), Some(1024), Some(crate::cell::service::MAX_MESSAGE_BYTES))
            },
            cell_paths::READ_CELL_RECOVERY =>
                {
                let service = self.clone();
                streaming_route!(unary, request, move |request: Request<proto::ReadCellRecoveryRequest>| async move {
                    service.read_recovery(request.into_inner()).await.map(Response::new)
                }, ProstCodec::default(), Some(1024), Some(crate::cell::service::MAX_MESSAGE_BYTES))
            },
            cell_paths::READ_SURVIVING_RECOVERY_CERTIFICATE =>
                {
                let service = self.clone();
                streaming_route!(unary, request, move |request: Request<proto::ReadSurvivingRecoveryCertificateRequest>| async move {
                    service.read_surviving_certificate(request.into_inner()).await.map(Response::new)
                }, ProstCodec::default(), Some(1024), Some(crate::cell::service::MAX_MESSAGE_BYTES))
            },
            cell_paths::FENCE_REGION_LOSS =>
                {
                let service = self.clone();
                streaming_route!(unary, request, move |request: Request<proto::FenceRegionLossRequest>| async move {
                    service.fence_recovery(request.into_inner()).await.map(Response::new)
                }, ProstCodec::default(), Some(crate::cell::service::MAX_MESSAGE_BYTES), Some(crate::cell::service::MAX_MESSAGE_BYTES))
            },
            cell_paths::IMPORT_REGION_LOSS =>
                {
                let service = self.clone();
                streaming_route!(unary, request, move |request: Request<proto::RegionRecoveryImportRequest>| async move {
                    service.import_recovery(request.into_inner()).await.map(Response::new)
                }, ProstCodec::default(), Some(crate::cell::service::MAX_MESSAGE_BYTES), Some(crate::cell::service::MAX_MESSAGE_BYTES))
            },
            _ => Box::pin(async { Ok(unsupported_status("cell.method", "Unknown cell operator RPC method").into_http()) }),
        }
    }
}

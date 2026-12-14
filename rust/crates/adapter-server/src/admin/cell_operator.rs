//! Cell lifecycle operations on the same-cell control mTLS listener.

use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use rtdb_adapter_api::{cell::v1 as proto, cell_paths, data::v1 as data, status::invalid_request_status};
use rtdb_adapter_api::evidence::recovery_certificate::{self, CellCoverageRead};
use rtdb_cell::control::ControlPlane;
use rtdb_cell::lifecycle::region_recovery::{ImportRequest, RegionalRecovery};
use rtdb_value::cell_account::{AccountEdit, AccountId, CellAccount, CellAccountState};
use rtdb_value::error::{Anomaly, OutcomeEffect};
use tonic::{
    Request, Response, Status,
    body::Body,
    server::{Grpc, NamedService, UnaryService},
};
use tonic_prost::ProstCodec;
use tower::Service;

use rtdb_adapter_protocol::{RefusalEffect, status::{status_from_anomaly, unsupported_status}};

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

#[derive(Clone)]
pub(super) struct CellOperatorService {
    pub accounts: Option<(Arc<ControlPlane>, Option<AccountId>)>,
    pub recovery: OperatorRecovery,
}

#[derive(Clone, Default)]
pub struct OperatorRecovery {
    pub coverage: Option<Arc<dyn CellCoverageRead>>,
    pub lifecycle: Option<Arc<dyn RegionalRecovery>>,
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
                return Err(rtdb_adapter_protocol::status::status_from_refusal(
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

    async fn read_recovery(&self, body: proto::ReadCellRecoveryRequest) -> Result<proto::ReadCellRecoveryReply, Status> {
        let port = self.recovery.coverage.as_ref()
            .ok_or_else(|| unsupported_status("ReadCellRecovery", "This listener has no Cell recovery witness"))?;
        if body.source_cell.is_empty() { return Err(invalid_request_status("A source Cell is required")); }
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

    async fn fence_recovery(&self, body: proto::FenceRegionLossRequest) -> Result<proto::RegionLossWriterFence, Status> {
        let port = self.recovery.lifecycle.as_ref()
            .ok_or_else(|| unsupported_status("FenceRegionLoss", "This listener has no regional recovery authority"))?;
        let loss = recovery_certificate::decode_loss(required(body.loss.as_ref())?).map_err(invalid_evidence)?;
        let certificate = recovery_certificate::decode(required(body.certificate.as_ref())?).map_err(invalid_evidence)?;
        let fence = port.fence(loss, certificate).await.map_err(edit_refusal)?;
        Ok(recovery_certificate::encode_fence(&fence))
    }

    async fn import_recovery(&self, body: proto::RegionRecoveryImportRequest) -> Result<proto::DeclaredLossBirth, Status> {
        let port = self.recovery.lifecycle.as_ref()
            .ok_or_else(|| unsupported_status("ImportRegionLoss", "This listener has no regional recovery authority"))?;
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

macro_rules! unary {
    ($service:expr, $request:expr, $handler:ident, $req:ty, $reply:ty, $limit:expr) => {{
        struct Method(CellOperatorService);

        impl UnaryService<$req> for Method {
            type Response = $reply;
            type Future = BoxFuture<Result<Response<Self::Response>, Status>>;

            fn call(&mut self, request: Request<$req>) -> Self::Future {
                let service = self.0.clone();
                Box::pin(async move { service.$handler(request.into_inner()).await.map(Response::new) })
            }
        }

        let method = Method($service);
        let request = $request;
        Box::pin(async move {
            let mut grpc = Grpc::new(ProstCodec::default()).max_decoding_message_size($limit).max_encoding_message_size(crate::cell::service::MAX_MESSAGE_BYTES);
            Ok(grpc.unary(method, request).await)
        })
    }};
}

impl Service<http::Request<Body>> for CellOperatorService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        match request.uri().path() {
            cell_paths::SET_CELL_ACCOUNT =>
                unary!(self.clone(), request, set, proto::SetCellAccountRequest, proto::SetCellAccountReply, 1024),
            cell_paths::GET_CELL_ACCOUNT =>
                unary!(self.clone(), request, get, proto::GetCellAccountRequest, proto::GetCellAccountReply, 1024),
            cell_paths::LIST_CELL_ACCOUNTS =>
                unary!(self.clone(), request, list, proto::ListCellAccountsRequest, proto::ListCellAccountsReply, 1024),
            cell_paths::READ_CELL_RECOVERY =>
                unary!(self.clone(), request, read_recovery, proto::ReadCellRecoveryRequest, proto::ReadCellRecoveryReply, 1024),
            cell_paths::FENCE_REGION_LOSS =>
                unary!(self.clone(), request, fence_recovery, proto::FenceRegionLossRequest, proto::RegionLossWriterFence, crate::cell::service::MAX_MESSAGE_BYTES),
            cell_paths::IMPORT_REGION_LOSS =>
                unary!(self.clone(), request, import_recovery, proto::RegionRecoveryImportRequest, proto::DeclaredLossBirth, crate::cell::service::MAX_MESSAGE_BYTES),
            _ => Box::pin(async { Ok(unsupported_status("cell.method", "Unknown cell operator RPC method").into_http()) }),
        }
    }
}

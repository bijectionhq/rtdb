//! Cell lifecycle operations on the same-cell control mTLS listener.

use std::{
    convert::Infallible,
    future::Future,
    num::{NonZeroU32, NonZeroU64},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use rtdb_adapter_api::{cell::v1 as proto, cell_paths, data::v1 as data, status::invalid_request_status};
use rtdb_cell::{control::ControlPlane, records::{Db, ReservationLimitEdit, ReservationLimitRecord}};
use rtdb_identity::accounts::{AccountEdit, AccountId, MemberAccount, MemberState};
use rtdb_typed::reservation::{ChargingLimits, StockLimit};
use rtdb_value::error::{Anomaly, OutcomeEffect};
use tonic::{
    Request, Response, Status,
    body::Body,
    server::{Grpc, NamedService, UnaryService},
};
use tonic_prost::ProstCodec;
use tower::Service;

use crate::protocol::{RefusalEffect, status::{status_from_anomaly, unsupported_status}};

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

#[derive(Clone)]
pub(super) struct CellOperatorService(pub Option<(Arc<ControlPlane>, Option<AccountId>)>);

impl CellOperatorService {
    fn configured_accounts(&self, method: &'static str) -> Result<(&ControlPlane, &AccountId), Status> {
        self.0.as_ref().and_then(|(plane, home)| home.as_ref().map(|home| (plane.as_ref(), home)))
            .ok_or_else(|| unsupported_status(method, "This cell does not manage AWS member accounts"))
    }

    async fn set(&self, body: proto::SetMemberAccountRequest) -> Result<proto::SetMemberAccountReply, Status> {
        let (plane, home) = self.configured_accounts("SetMemberAccount")?;
        let account = AccountId::parse(&body.account_id).map_err(not_applied)?;
        let state = match proto::MemberAccountState::try_from(body.state) {
            Ok(proto::MemberAccountState::Open) => MemberState::Open,
            Ok(proto::MemberAccountState::Closed) => MemberState::Closed,
            Ok(proto::MemberAccountState::Unspecified) | Err(_) => {
                return Err(crate::protocol::status::status_from_refusal(
                    data::Refusal::new(data::refusal::Reason::InvalidRequest(data::Empty {}), RefusalEffect::NotApplied),
                    "The member account state must be open or closed",
                ));
            }
        };
        use proto::set_member_account_reply::Outcome;
        let outcome = plane.desk().set_member_account(home, &account, body.expected_revision, state).await
            .map_err(edit_refusal)?;
        let answer = match outcome {
            AccountEdit::Recorded(record) => Outcome::Recorded(encode_record(record)),
            AccountEdit::Conflict(current) => Outcome::Conflict(proto::MemberAccountConflict { current: current.map(encode_record) }),
        };
        Ok(proto::SetMemberAccountReply { outcome: Some(answer) })
    }

    async fn get(&self, body: proto::GetMemberAccountRequest) -> Result<proto::GetMemberAccountReply, Status> {
        let (plane, home) = self.configured_accounts("GetMemberAccount")?;
        let account = AccountId::parse(&body.account_id).map_err(not_applied)?;
        let current = plane.desk().get_member_account(home, &account).await.map_err(not_applied)?;
        Ok(proto::GetMemberAccountReply { current: current.map(encode_record) })
    }

    async fn list(&self, body: proto::ListMemberAccountsRequest) -> Result<proto::ListMemberAccountsReply, Status> {
        let (plane, home) = self.configured_accounts("ListMemberAccounts")?;
        let after = body.after_account_id.as_deref().map(AccountId::parse).transpose().map_err(not_applied)?;
        let page = plane.desk().list_member_accounts(home, after.as_ref(), body.limit).await.map_err(not_applied)?;
        Ok(proto::ListMemberAccountsReply {
            accounts: page.accounts.into_iter().map(|(account, record)| proto::MemberAccountEntry {
                account_id: account.as_str().to_owned(),
                record: Some(encode_record(record)),
            }).collect(),
            next_after_account_id: page.next_after.map(|account| account.as_str().to_owned()),
        })
    }

    async fn set_reservation_limits(&self, body: proto::SetReservationLimitsRequest) -> Result<proto::SetReservationLimitsReply, Status> {
        let (plane, _) = self.0.as_ref()
            .ok_or_else(|| unsupported_status("SetReservationLimits", "This listener does not host a control plane"))?;
        let database = uuid::Uuid::from_slice(&body.database_id).map(Db)
            .map_err(|_| invalid_request_status("Expected a 16-byte database id"))?;
        let limits = body.limits.map(decode_limits).transpose()?;
        let (recorded, current) = match plane.desk().set_reservation_limits(database, body.expected_revision, limits).await.map_err(edit_refusal)? {
            ReservationLimitEdit::Recorded(current) => (true, Some(current)),
            ReservationLimitEdit::Conflict(current) => (false, current),
        };
        Ok(proto::SetReservationLimitsReply { recorded, current: current.map(encode_reservation_record) })
    }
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

fn decode_limits(wire: proto::ReservationLimits) -> Result<ChargingLimits, Status> {
    let invalid = || invalid_request_status("Enabled reservation limits must be positive absolute amounts");
    Ok(ChargingLimits {
        attempt_lease_micros: NonZeroU64::new(wire.attempt_lease_micros).ok_or_else(invalid)?,
        holder: StockLimit {
            count: NonZeroU32::new(wire.holder_count).ok_or_else(invalid)?,
            lease_micros: NonZeroU64::new(wire.holder_lease_micros).ok_or_else(invalid)?,
        },
        tier: StockLimit {
            count: NonZeroU32::new(wire.tier_count).ok_or_else(invalid)?,
            lease_micros: NonZeroU64::new(wire.tier_lease_micros).ok_or_else(invalid)?,
        },
    })
}

fn encode_reservation_record(record: ReservationLimitRecord) -> proto::ReservationLimitRecord {
    proto::ReservationLimitRecord {
        revision: record.revision.get(),
        limits: record.limits.map(|limits| proto::ReservationLimits {
            attempt_lease_micros: limits.attempt_lease_micros.get(),
            holder_count: limits.holder.count.get(),
            holder_lease_micros: limits.holder.lease_micros.get(),
            tier_count: limits.tier.count.get(),
            tier_lease_micros: limits.tier.lease_micros.get(),
        }),
    }
}

fn encode_record(record: MemberAccount) -> proto::MemberAccountRecord {
    let state = match record.state {
        MemberState::Open => proto::MemberAccountState::Open,
        MemberState::Closed => proto::MemberAccountState::Closed,
    };
    proto::MemberAccountRecord { revision: record.revision.get(), state: state as i32 }
}

impl NamedService for CellOperatorService {
    const NAME: &'static str = cell_paths::SERVICE;
}

macro_rules! unary {
    ($service:expr, $request:expr, $handler:ident, $req:ty, $reply:ty) => {{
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
            let mut grpc = Grpc::new(ProstCodec::default()).max_decoding_message_size(1024);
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
            cell_paths::SET_MEMBER_ACCOUNT =>
                unary!(self.clone(), request, set, proto::SetMemberAccountRequest, proto::SetMemberAccountReply),
            cell_paths::GET_MEMBER_ACCOUNT =>
                unary!(self.clone(), request, get, proto::GetMemberAccountRequest, proto::GetMemberAccountReply),
            cell_paths::LIST_MEMBER_ACCOUNTS =>
                unary!(self.clone(), request, list, proto::ListMemberAccountsRequest, proto::ListMemberAccountsReply),
            cell_paths::SET_RESERVATION_LIMITS =>
                unary!(self.clone(), request, set_reservation_limits, proto::SetReservationLimitsRequest, proto::SetReservationLimitsReply),
            _ => Box::pin(async { Ok(unsupported_status("cell.method", "Unknown cell operator RPC method").into_http()) }),
        }
    }
}

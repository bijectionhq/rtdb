//! Member account edits on the same-cell control mTLS listener.

use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use rtdb_adapter_api::{cell::v1 as proto, cell_paths};
use rtdb_cell::control::ControlPlane;
use rtdb_identity::accounts::{AccountEdit, AccountId, MemberAccount, MemberState};
use rtdb_value::error::OutcomeEffect;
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
pub(super) struct MemberAccountsService(pub Option<(Arc<ControlPlane>, AccountId)>);

impl MemberAccountsService {
    async fn set(&self, body: proto::SetMemberAccountRequest) -> Result<proto::SetMemberAccountReply, Status> {
        let (plane, home) = self.0.as_ref()
            .ok_or_else(|| unsupported_status("SetMemberAccount", "This cell does not manage AWS member accounts"))?;
        let pre = |error| status_from_anomaly(error, RefusalEffect::NotApplied);
        let account = AccountId::parse(&body.account_id).map_err(pre)?;
        let state = match proto::MemberAccountState::try_from(body.state) {
            Ok(proto::MemberAccountState::Open) => MemberState::Open,
            Ok(proto::MemberAccountState::Closed) => MemberState::Closed,
            Ok(proto::MemberAccountState::Unspecified) | Err(_) => {
                return Err(crate::protocol::status::status_from_refusal(
                    proto::Refusal::new(proto::refusal::Reason::InvalidRequest(proto::Empty {}), RefusalEffect::NotApplied),
                    "The member account state must be open or closed",
                ));
            }
        };
        use proto::set_member_account_reply::Outcome;
        let outcome = plane.desk().set_member_account(home, &account, body.expected_revision, state).await
            .map_err(|error| {
                let effect = match error.effect() {
                    OutcomeEffect::MayHaveApplied => RefusalEffect::MayHaveApplied,
                    OutcomeEffect::NotApplied => RefusalEffect::NotApplied,
                };
                status_from_anomaly(error, effect)
            })?;
        let answer = match outcome {
            AccountEdit::Recorded(record) => Outcome::Recorded(recorded(record)),
            AccountEdit::Conflict(current) => Outcome::Conflict(proto::MemberAccountConflict { current: current.map(recorded) }),
        };
        Ok(proto::SetMemberAccountReply { outcome: Some(answer) })
    }
}

fn recorded(record: MemberAccount) -> proto::MemberAccountRecord {
    let state = match record.state {
        MemberState::Open => proto::MemberAccountState::Open,
        MemberState::Closed => proto::MemberAccountState::Closed,
    };
    proto::MemberAccountRecord { revision: record.revision.get(), state: state as i32 }
}

impl NamedService for MemberAccountsService {
    const NAME: &'static str = cell_paths::SERVICE;
}

impl Service<http::Request<Body>> for MemberAccountsService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        if request.uri().path() != cell_paths::SET_MEMBER_ACCOUNT {
            return Box::pin(async { Ok(unsupported_status("cell.method", "Only SetMemberAccount is served on this listener").into_http()) });
        }

        struct Method(MemberAccountsService);

        impl UnaryService<proto::SetMemberAccountRequest> for Method {
            type Response = proto::SetMemberAccountReply;
            type Future = BoxFuture<Result<Response<Self::Response>, Status>>;

            fn call(&mut self, request: Request<proto::SetMemberAccountRequest>) -> Self::Future {
                let service = self.0.clone();
                Box::pin(async move { service.set(request.into_inner()).await.map(Response::new) })
            }
        }

        let method = Method(self.clone());
        Box::pin(async move {
            let mut grpc = Grpc::new(ProstCodec::default()).max_decoding_message_size(1024);
            Ok(grpc.unary(method, request).await)
        })
    }
}

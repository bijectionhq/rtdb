//! Control’s unary clients. Each response must be whole and match the declared reply schema.

use tonic::{
    IntoRequest, Response, Status,
    client::{Grpc, GrpcService},
    codegen::{Body, Bytes, StdError, http::uri::PathAndQuery},
};
use crate::{admin::v1 as admin, operator::v1 as operator, whole_stream::WholeAnswers};

use crate::reply::{CheckedReplyCodec, ReplyFields};

/// The two founder calls share the same answer.
pub enum FounderCall {
    Read(operator::FounderRequest),
    Raise(operator::RaiseBoundRequest),
}

/// The full adapter also understands the retirement refusal and the validated founder order.
pub trait OperatorOrders: ReplyFields {
    type Retirement: prost::Name + Default + 'static;
    type Order: Copy;
    type Bound;

    fn founder_call(order: Self::Order) -> Result<FounderCall, Status>;
    fn founder_bound(order: Self::Order, answer: operator::StaleWorkBound) -> Result<Self::Bound, Status>;
}

/// gRPC paths of `rtdb.admin.v1.RegionAdmin`, which Control serves to operators.
pub mod region_admin_paths {
    pub const SERVICE: &str = "rtdb.admin.v1.RegionAdmin";
    pub const FAILOVER_REGION: &str = "/rtdb.admin.v1.RegionAdmin/FailoverRegion";
}

/// The operator methods that carry only Control messages. Retirement also carries a data refusal.
#[macro_export]
macro_rules! control_methods {
    ($visit:ident) => {
        $visit! {
            create CREATE Create(CreateRequest) -> Creation,
            drop_database DROP Drop(DropRequest) -> Completed,
            fork FORK Fork(ForkRequest) -> Creation,
            restore RESTORE Restore(RestoreRequest) -> Restoration,
            move_pool MOVE_POOL MovePool(MovePoolRequest) -> RouteResult,
            declare_loss DECLARE_LOSS DeclareLoss(DeclareLossRequest) -> Creation,
            route ROUTE Route(RouteRequest) -> RouteResult,
            set_history_window SET_HISTORY_WINDOW SetHistoryWindow(SetHistoryWindowRequest) -> HistoryResult,
            restore_points RESTORE_POINTS RestorePoints(NameRequest) -> PointsResult,
            resolve RESOLVE Resolve(NameRequest) -> Resolved,
            read_stale_work_bound READ_STALE_WORK_BOUND ReadStaleWorkBound(FounderRequest) -> StaleWorkBound,
            raise_stale_work_bound RAISE_STALE_WORK_BOUND RaiseStaleWorkBound(RaiseBoundRequest) -> StaleWorkBound,
            rotate_founder_trust ROTATE_FOUNDER_TRUST RotateFounderTrust(RotateTrustRequest) -> TrustRotated,
            read_quarantine READ_QUARANTINE ReadQuarantine(NameRequest) -> QuarantineResult,
            read_lost_erases READ_LOST_ERASES ReadLostErases(NameRequest) -> LostErasesResult,
            accept_quarantine ACCEPT_QUARANTINE AcceptQuarantine(AcceptQuarantineRequest) -> Completed,
            pool_signer POOL_SIGNER PoolSigner(PoolSignerRequest) -> Signer,
            members MEMBERS Members(MembersRequest) -> Membership,
            settle_member SETTLE_MEMBER SettleMember(SettleMemberRequest) -> SettledMember,
            read_pool_kek READ_POOL_KEK ReadPoolKek(PoolRequest) -> PoolKek,
            rotate_pool_kek ROTATE_POOL_KEK RotatePoolKek(RotatePoolKekRequest) -> KekOrder,
            set_account SET_ACCOUNT SetAccount(SetAccountRequest) -> AccountEdit,
            list_accounts LIST_ACCOUNTS ListAccounts(ListAccountsRequest) -> Accounts,
            read_store_admission READ_STORE_ADMISSION ReadStoreAdmission(Empty) -> StoreAdmission,
            set_store_admission SET_STORE_ADMISSION SetStoreAdmission(SetStoreAdmissionRequest) -> StoreAdmission,
            move_database MOVE Move(MoveRequest) -> Completed,
            drain DRAIN Drain(DrainRequest) -> Completed,
            finish_block FINISH_BLOCK FinishBlock(FinishBlockRequest) -> FinishBlockReply,
        }
    };
}

pub mod operator_paths {
    pub const SERVICE: &str = "rtdb.operator.v1.Operator";
    pub const RETIRE_POOL: &str = "/rtdb.operator.v1.Operator/RetirePool";
    macro_rules! paths {
        ($($method:ident $path:ident $rpc:ident($input:ident) -> $output:ident,)*) => {
            $(pub const $path: &str = concat!("/rtdb.operator.v1.Operator/", stringify!($rpc));)*
        };
    }
    control_methods!(paths);
}

#[macro_export]
macro_rules! unary {
    ($(#[$doc:meta])* $name:ident, $path:expr, $request:ty, $reply:ty) => {
        $(#[$doc])*
        pub async fn $name(&mut self, request: impl IntoRequest<$request>) -> Result<Response<$reply>, Status> {
            self.ready().await?;
            let codec = self.reply_codec();
            self.inner.unary(request.into_request(), PathAndQuery::from_static($path), codec).await
        }
    };
}

#[macro_export]
macro_rules! grpc_client {
    ($(#[$doc:meta])* $client:ident $(<$fields:ident>)?, $codec:ident, $constructor:expr) => {
        $(#[$doc])*
        #[derive(Clone)]
        pub struct $client<T $(, $fields)?> {
            inner: Grpc<WholeAnswers<T>>,
            $(fields: std::marker::PhantomData<fn() -> $fields>,)?
        }

        impl<T: std::fmt::Debug $(, $fields)?> std::fmt::Debug for $client<T $(, $fields)?> {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.debug_struct(stringify!($client)).field("inner", &self.inner).finish_non_exhaustive()
            }
        }

        impl<T $(, $fields)?> $client<T $(, $fields)?>
        where
            T: GrpcService<tonic::body::Body>,
            T::Error: Into<StdError>,
            T::ResponseBody: Body<Data = Bytes> + Send + 'static,
            <T::ResponseBody as Body>::Error: Into<StdError> + Send,
        {
            /// Reads replies up to `MAX_MESSAGE_BYTES`, the largest that a service sends.
            pub fn new(inner: T) -> Self {
                Self {
                    inner: Grpc::new(WholeAnswers::of(inner)).max_decoding_message_size($crate::limits::MAX_MESSAGE_BYTES),
                    $(fields: std::marker::PhantomData::<fn() -> $fields>,)?
                }
            }

            fn reply_codec<W, R>(&self) -> $codec<W, R $(, $fields)?> {
                ($constructor)()
            }

            /// Limits the size of a decoded reply message.
            pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
                self.inner = self.inner.max_decoding_message_size(limit);
                self
            }

            /// Limits the size of an encoded request message.
            pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
                self.inner = self.inner.max_encoding_message_size(limit);
                self
            }

            async fn ready(&mut self) -> Result<(), Status> {
                self.inner.ready().await.map_err(|error| Status::unavailable(format!("The connection is not ready: {}", error.into())))
            }
        }
    };
}

grpc_client!(
    /// The client of `rtdb.admin.v1.RegionAdmin`, on the operator listener of Control.
    RegionAdminClient<F>, CheckedReplyCodec, CheckedReplyCodec::new
);

impl<T, F: ReplyFields> RegionAdminClient<T, F>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    unary!(failover_region, region_admin_paths::FAILOVER_REGION, admin::FailoverRegionRequest, admin::FailoverRegionReply);
}

grpc_client!(
    /// The operator plane client, authenticated by Control.
    OperatorClient<F>, CheckedReplyCodec, CheckedReplyCodec::new
);

macro_rules! control_clients {
    ($($method:ident $path:ident $rpc:ident($input:ident) -> $output:ident,)*) => {
        $(unary!($method, operator_paths::$path, operator::$input, operator::$output);)*
    };
}

impl<T, F: ReplyFields> OperatorClient<T, F>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    control_methods!(control_clients);
}

impl<T, F: OperatorOrders> OperatorClient<T, F>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    unary!(retire_pool, operator_paths::RETIRE_POOL, operator::RetirePoolRequest, F::Retirement);

    /// Read or raise a named founder's bound through the authenticated Control service.
    pub async fn founder_bound(&mut self, order: F::Order) -> Result<F::Bound, Status> {
        let reply = match F::founder_call(order)? {
            FounderCall::Read(request) => self.read_stale_work_bound(request).await?,
            FounderCall::Raise(request) => self.raise_stale_work_bound(request).await?,
        };
        F::founder_bound(order, reply.into_inner())
    }
}

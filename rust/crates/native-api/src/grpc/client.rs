//! The client of `rtdb.v1.Rtdb`: hand-written over `tonic::client::Grpc` with a codec that refuses an answer whose field it does
//! not have, one method per RPC, over
//! any `GrpcService` (a `tonic` channel, or an in-process service in tests).
//!
//! `authorization` and the capability chain (`x-rtdb-capability-chain`) stay request metadata; the database is the
//! typed `database` field of each request. An answer that ends without its gRPC status is an error, never a whole one.

use rtdb_wire::whole_stream::WholeAnswers;
use rtdb_adapter_api::{evidence::retired_wire::CheckedReplyCodec};
use rtdb_wire::session::v1::Capabilities;
use tonic::{
    IntoRequest, Response, Status,
    client::{Grpc, GrpcService},
    codec::Streaming,
    codegen::{Body, Bytes, StdError, http::uri::PathAndQuery},
};

use rtdb_wire::v1 as proto;

use crate::grpc::native_paths;

/// The client of `rtdb.v1.Rtdb`: native SQL reads, transactions, receipt reads and the change feed.
#[derive(Clone, Debug)]
pub struct NativeClient<T> {
    inner: Grpc<WholeAnswers<T>>,
}

impl<T> NativeClient<T>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    pub fn new(inner: T) -> Self {
        Self { inner: Grpc::new(WholeAnswers::of(inner)).max_decoding_message_size(rtdb_wire::limits::MAX_MESSAGE_BYTES) }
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

    /// The features `rtdb.v1` serves and the limits it enforces.
    pub async fn capabilities(&mut self, request: impl IntoRequest<proto::CapabilitiesRequest>) -> Result<Response<Capabilities>, Status> {
        self.ready().await?;
        self.inner.unary(request.into_request(), PathAndQuery::from_static(native_paths::CAPABILITIES), CheckedReplyCodec::default()).await
    }

    /// A read-only query: its answer's Arrow IPC messages, then one trailer.
    pub async fn query(&mut self, request: impl IntoRequest<proto::QueryRequest>) -> Result<Response<Streaming<proto::QueryFrame>>, Status> {
        self.ready().await?;
        self.inner.server_streaming(request.into_request(), PathAndQuery::from_static(native_paths::QUERY), CheckedReplyCodec::default()).await
    }

    /// One transaction under its retry key, answered with its receipt.
    pub async fn transact(&mut self, request: impl IntoRequest<proto::TransactRequest>) -> Result<Response<proto::Receipt>, Status> {
        self.ready().await?;
        self.inner.unary(request.into_request(), PathAndQuery::from_static(native_paths::TRANSACT), CheckedReplyCodec::default()).await
    }

    /// The receipt of the transaction a retry key names.
    pub async fn tx_status(&mut self, request: impl IntoRequest<proto::TxStatusRequest>) -> Result<Response<proto::Receipt>, Status> {
        self.ready().await?;
        self.inner.unary(request.into_request(), PathAndQuery::from_static(native_paths::TX_STATUS), CheckedReplyCodec::default()).await
    }

    /// One page of the change feed: its Arrow IPC messages, a restore marker when one falls in it, then one trailer.
    pub async fn changes(&mut self, request: impl IntoRequest<proto::ChangesRequest>) -> Result<Response<Streaming<proto::ChangesFrame>>, Status> {
        self.ready().await?;
        self.inner.server_streaming(request.into_request(), PathAndQuery::from_static(native_paths::CHANGES), CheckedReplyCodec::default()).await
    }
}

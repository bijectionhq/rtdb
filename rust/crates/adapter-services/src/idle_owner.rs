//! Budgeted PeerPort.Mark over an authenticated pool stream.

use std::{convert::Infallible, future::Future, io, pin::Pin, sync::Arc, task::{Context, Poll}};

use rtdb_net::NetStream;
use rtdb_wire::{error_codec::encode_anomaly, idle_owner::{SERVICE, IDLE_OWNER_TIME_PATH, v1::{MarkReply, MarkRequest}}, limits::MAX_MESSAGE_BYTES};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tonic::{Request, Response, Status, body::Body, server::{Grpc, NamedService, UnaryService}, transport::server::Connected};
use tower::Service;

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::{peer::idle_owner::{IdleOwnerTransport, FORBIDDEN, HOME_UNREACHABLE, UNKNOWN_CALL}, seat::Seat};
use rtdb_grpc::request_body::RequestMemory;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::{Anomaly, Result};
use rtdb_wire::error_codec::decode_anomaly;
use tonic::transport::Endpoint;

mod mark_codec;
use mark_codec::MarkCodec;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod idle_owner_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod call_step;

pub struct MarkTransport(RequestMemory);

impl MarkTransport {
    pub fn new(memory: &Arc<MemoryBudget>) -> Arc<Self> {
        Arc::new(Self(RequestMemory::unadmitted(memory, MAX_MESSAGE_BYTES)))
    }
}

#[async_trait::async_trait]
impl IdleOwnerTransport for MarkTransport {
    async fn serve(&self, stream: NetStream, seat: Arc<Seat>) {
        let clock = Arc::clone(stream.monotonic());
        let incoming = tokio_stream::once(Ok::<_, io::Error>(PeerStream(stream)));
        let ended = tonic::transport::Server::builder()
            .add_service(IdleOwnerService(seat, self.0.clone(), clock)).serve_with_incoming(incoming).await;
        if let Some(error) = idle_owner_step::session_failure(ended) {
            tracing::debug!(%error, "A single-log owner reader's connection ended");
        }
    }

    async fn mark(&self, stream: NetStream, through: Version) -> Result<(u64, Option<i64>)> {
        let channel = rtdb_grpc::client::channel(Endpoint::from_static("http://idle-owner.rtdb"), stream).await
            .map_err(|error| Anomaly::from_code(HOME_UNREACHABLE, error.to_string()))?;
        let decoding = self.0.decoding();
        let mut grpc = tonic::client::Grpc::new(channel)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        grpc.ready().await.map_err(|error| {
            Anomaly::from_code(HOME_UNREACHABLE, format!("A shard peer connection is not ready: {error}"))
        })?;
        let request = MarkRequest { through: through.0 };
        let reply: MarkReply = grpc.unary(Request::new(request), http::uri::PathAndQuery::from_static(IDLE_OWNER_TIME_PATH), MarkCodec::new(decoding.clone()))
            .await.map_err(call_error)?.into_inner();
        idle_owner_step::mark_result(reply.w, reply.time_micros, reply.error)
            .map_err(|error| decode_anomaly(&error))
    }
}

#[derive(Clone)]
struct IdleOwnerService(Arc<Seat>, RequestMemory, Arc<dyn bijection_effects::Monotonic>);

impl NamedService for IdleOwnerService {
    const NAME: &'static str = SERVICE;
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

impl Service<http::Request<Body>> for IdleOwnerService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        if !call_step::mark_path(request.uri().path().as_bytes(), IDLE_OWNER_TIME_PATH.as_bytes()) {
            return Box::pin(async { Ok(non_mark_refusal().into_http()) });
        }
        let request = self.1.meter(request, false, Arc::clone(&self.2));
        let decoding = self.1.decoding();
        let method = IdleOwnerMark(Arc::clone(&self.0));
        Box::pin(async move {
            let mut grpc = Grpc::new(MarkCodec::new(decoding.clone()))
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES);
            Ok(grpc.unary(method, request).await)
        })
    }
}

struct IdleOwnerMark(Arc<Seat>);

impl UnaryService<MarkRequest> for IdleOwnerMark {
    type Response = MarkReply;
    type Future = BoxFuture<std::result::Result<Response<MarkReply>, Status>>;

    fn call(&mut self, request: Request<MarkRequest>) -> Self::Future {
        let seat = Arc::clone(&self.0);
        Box::pin(async move {
            let through = Version(request.into_inner().through);
            let result = seat.advance_idle_owner_time(Version(0), through).await
                .map(|mark| mark.map(|mark| (mark.at.0, mark.time.0)))
                .map_err(|error| encode_anomaly(&error));
            let (w, time_micros, error) = idle_owner_step::mark_reply(result);
            Ok(Response::new(MarkReply { w, time_micros, error }))
        })
    }
}

struct PeerStream(NetStream);

impl Connected for PeerStream {
    type ConnectInfo = ();
    fn connect_info(&self) {}
}

impl AsyncRead for PeerStream {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for PeerStream {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

fn non_mark_refusal() -> Status {
    Status::permission_denied("This Home serves owner time")
}

fn call_error(status: Status) -> Anomaly {
    match call_step::call_fault(status.code() as i32) {
        call_step::CallFault::Forbidden => Anomaly::from_code(FORBIDDEN, status.message().to_owned()),
        call_step::CallFault::Unknown => Anomaly::from_code(UNKNOWN_CALL, status.message().to_owned()),
        call_step::CallFault::Lost => Anomaly::from_code(HOME_UNREACHABLE, format!("A shard peer call was lost: {status}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mark_preserves_a_zero_time_and_an_error_overrides_both_fields() {
        use idle_owner_step::{mark_reply, mark_result};

        assert_eq!(mark_reply::<u8>(Ok(None)), (0, None, None));
        assert_eq!(mark_reply(Err(7)), (0, None, Some(7)));
        let (w, time, error) = mark_reply::<u8>(Ok(Some((9, 0))));
        assert_eq!(mark_result(w, time, error), Ok((9, Some(0))));
        assert_eq!(mark_result(w, time, Some(7)), Err(7));
    }

    #[test]
    fn refuses_every_other_method() {
        let path = IDLE_OWNER_TIME_PATH.as_bytes();
        assert!(call_step::mark_path(path, path));
        assert!(!call_step::mark_path(b"/rtdb.peer.v1.PeerPort/mark", path));
        assert!(!call_step::mark_path(b"/rtdb.peer.v1.PeerPort/Mark/", path));
        assert_eq!(non_mark_refusal().code(), tonic::Code::PermissionDenied);
    }

    #[test]
    fn a_status_is_told_by_what_asking_again_can_change() {
        let told = |code| call_error(Status::new(code, "refused")).code;
        assert_eq!(told(tonic::Code::PermissionDenied), FORBIDDEN);
        assert_eq!(told(tonic::Code::Unimplemented), UNKNOWN_CALL);
        assert_eq!(told(tonic::Code::InvalidArgument), UNKNOWN_CALL);
        for lost in [tonic::Code::Unavailable, tonic::Code::DeadlineExceeded, tonic::Code::Internal, tonic::Code::Unknown] {
            assert_eq!(told(lost), HOME_UNREACHABLE);
        }
    }
}

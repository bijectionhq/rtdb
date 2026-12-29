//! Shared tonic dispatch for the adapter's HTTP services.

use std::{convert::Infallible, future::Future};

use futures::{Stream, future::BoxFuture};
use tonic::{
    Request, Response, Status, Streaming,
    codec::Codec,
    server::{Grpc, ServerStreamingService, StreamingService, UnaryService},
};

pub const MAX_MESSAGE_BYTES: usize = rtdb_wire::limits::MAX_MESSAGE_BYTES;

pub type HttpReply = BoxFuture<'static, Result<http::Response<tonic::body::Body>, Infallible>>;

pub fn grpc<C: Codec>(codec: C, decode: Option<usize>, encode: Option<usize>) -> Grpc<C> {
    let mut grpc = Grpc::new(codec);
    if let Some(limit) = decode {
        grpc = grpc.max_decoding_message_size(limit);
    }
    if let Some(limit) = encode {
        grpc = grpc.max_encoding_message_size(limit);
    }
    grpc
}

/// Where the requests of a call are charged, by the shape of the call.
pub mod memory {
    use rtdb_grpc_transport::request_body::DecodeMemory;

    /// The handler has the one request for as long as it runs.
    pub fn unary(call: &http::Extensions) -> DecodeMemory { DecodeMemory::of(call) }

    pub fn server_streaming(call: &http::Extensions) -> DecodeMemory { DecodeMemory::of(call) }

    /// The handler charges what it keeps of each request.
    pub fn streaming(call: &http::Extensions) -> DecodeMemory { DecodeMemory::of(call).passing() }
}

pub struct Handler<F>(Option<F>);

impl<F> Handler<F> {
    pub fn new(call: F) -> Self {
        Self(Some(call))
    }

    #[allow(clippy::expect_used, reason = "tonic calls the handler of one request once, and `call` has no error to return.")]
    fn take(&mut self) -> F {
        self.0.take().expect("tonic calls each dispatched handler once")
    }
}

impl<M, R, F, Fut> UnaryService<M> for Handler<F>
where
    F: FnOnce(Request<M>) -> Fut,
    Fut: Future<Output = Result<Response<R>, Status>>,
{
    type Response = R;
    type Future = Fut;

    fn call(&mut self, request: Request<M>) -> Fut {
        self.take()(request)
    }
}

impl<M, R, S, F, Fut> ServerStreamingService<M> for Handler<F>
where
    F: FnOnce(Request<M>) -> Fut,
    Fut: Future<Output = Result<Response<S>, Status>>,
    S: Stream<Item = Result<R, Status>>,
{
    type Response = R;
    type ResponseStream = S;
    type Future = Fut;

    fn call(&mut self, request: Request<M>) -> Fut {
        self.take()(request)
    }
}

impl<M, R, S, F, Fut> StreamingService<M> for Handler<F>
where
    F: FnOnce(Request<Streaming<M>>) -> Fut,
    Fut: Future<Output = Result<Response<S>, Status>>,
    S: Stream<Item = Result<R, Status>>,
{
    type Response = R;
    type ResponseStream = S;
    type Future = Fut;

    fn call(&mut self, request: Request<Streaming<M>>) -> Fut {
        self.take()(request)
    }
}

#[macro_export]
macro_rules! streaming_route {
    ($shape:ident, $request:expr, $call:expr, $codec:expr, $decode:expr, $encode:expr) => {{
        let method = $crate::dispatch::Handler::new($call);
        let request = $request;
        Box::pin(async move {
            let codec = ($codec).charging($crate::dispatch::memory::$shape(request.extensions()));
            let mut grpc = $crate::dispatch::grpc(codec, $decode, $encode);
            Ok(grpc.$shape(method, request).await)
        })
    }};
}

#[macro_export]
macro_rules! unary_route {
    ($service:expr, $request:expr, $handler:ident, $req:ty, $reply:ty, $codec:expr) => {
        $crate::unary_route!(
            $service, $request, $handler, $req, $reply, $codec,
            Some($crate::dispatch::MAX_MESSAGE_BYTES),
            Some($crate::dispatch::MAX_MESSAGE_BYTES)
        )
    };
    ($service:expr, $request:expr, $handler:ident, $req:ty, $reply:ty, $codec:expr, $decode:expr, $encode:expr) => {{
        let service = $service;
        $crate::streaming_route!(
            unary, $request, move |request: tonic::Request<$req>| async move {
                let response: tonic::Response<$reply> = service.$handler(request).await?;
                Ok(response)
            }, $codec, $decode, $encode
        )
    }};
}

#[macro_export]
macro_rules! http_service {
    ($service:ty) => {
        impl tower::Service<http::Request<tonic::body::Body>> for $service {
            type Response = http::Response<tonic::body::Body>;
            type Error = std::convert::Infallible;
            type Future = $crate::dispatch::HttpReply;

            fn poll_ready(&mut self, _: &mut std::task::Context<'_>) -> std::task::Poll<std::result::Result<(), Self::Error>> {
                std::task::Poll::Ready(Ok(()))
            }

            fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
                self.dispatch(request)
            }
        }
    };
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use tonic::{Request, Response, Status, server::UnaryService};

    use super::Handler;

    #[test]
    fn unary_dispatch_preserves_the_request_and_the_handlers_refusal() {
        let mut handler = Handler::new(|request: Request<u64>| async move {
            assert_eq!(request.into_inner(), 17);
            Err::<Response<()>, _>(Status::permission_denied("denied"))
        });
        let refused = UnaryService::call(&mut handler, Request::new(17)).now_or_never().unwrap().unwrap_err();
        assert_eq!(refused.code(), tonic::Code::PermissionDenied);
    }
}

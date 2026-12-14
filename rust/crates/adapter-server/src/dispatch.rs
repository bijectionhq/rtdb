//! The Tower HTTP service shared by the adapter bindings.

use std::convert::Infallible;

use futures::future::BoxFuture;
use tonic::body::Body;

pub(crate) type HttpReply = BoxFuture<'static, Result<http::Response<Body>, Infallible>>;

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

pub(crate) use http_service;

//! The client half of gRPC over one connected byte stream: the stream's leaf (a dial, a TLS handshake, a relay or the
//! cell ingress) has already authenticated it, and the channel is one HTTP/2 connection over it.

use std::{io, sync::{Mutex, PoisonError}};

use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};
use tonic::transport::{Channel, Endpoint, Error};

/// One HTTP/2 connection over `stream`, configured by `endpoint` (whose URI only names the calls' authority). The
/// channel never redials: once the stream ends, a call fails instead of opening another connection.
pub async fn channel(endpoint: Endpoint, stream: impl AsyncRead + AsyncWrite + Send + Unpin + 'static) -> Result<Channel, Error> {
    let stream = Mutex::new(Some(stream).filter(|_| !rtdb_buggify::buggify!("grpc::closed_channel_on_connect")));
    endpoint
        .connect_with_connector(tower::service_fn(move |_: http::Uri| {
            let stream = stream.lock().unwrap_or_else(PoisonError::into_inner).take();
            std::future::ready(stream.map(TokioIo::new).ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotConnected, "The channel's one connection has closed")
            }))
        }))
        .await
}

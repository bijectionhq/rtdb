//! The client half of gRPC over one connected byte stream: the stream's leaf (a dial, a TLS handshake, a relay or the
//! cell ingress) has already authenticated it, and the channel is one HTTP/2 connection over it.

use std::{io, sync::{Mutex, PoisonError}};

use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};
use tonic::transport::{Channel, Endpoint, Error};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stream_step;

/// One HTTP/2 connection over `stream`, configured by `endpoint` (whose URI only names the calls' authority). The
/// channel never redials: once the stream ends, a call fails instead of opening another connection.
pub async fn channel(endpoint: Endpoint, stream: impl AsyncRead + AsyncWrite + Send + Unpin + 'static) -> Result<Channel, Error> {
    let stream = Mutex::new(stream_step::initial_stream(stream, rtdb_buggify::buggify!("grpc::closed_channel_on_connect")));
    endpoint
        .connect_with_connector(tower::service_fn(move |_: http::Uri| {
            let stream = stream_step::take_stream(&mut stream.lock().unwrap_or_else(PoisonError::into_inner));
            std::future::ready(stream.map(TokioIo::new).ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotConnected, "The channel's one connection has closed")
            }))
        }))
        .await
}

#[cfg(test)]
mod tests {
    use super::stream_step::{initial_stream, take_stream};

    #[test]
    fn only_the_first_attempt_receives_the_open_stream() {
        let mut slot = initial_stream(String::from("connected"), false);
        assert_eq!(take_stream(&mut slot).as_deref(), Some("connected"));
        assert_eq!(take_stream(&mut slot), None);
    }

    #[test]
    fn closed_on_connect_refuses_even_the_first_attempt() {
        let mut slot = initial_stream(42, true);
        assert_eq!(take_stream(&mut slot), None);
    }
}

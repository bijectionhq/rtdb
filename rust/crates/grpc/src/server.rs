//! HTTP/2 carriage for accepted streams, from either a listener or a peer relay.

use std::{
    future::Future, io, pin::Pin,
    task::{Context, Poll},
};

use futures::StreamExt as _;
use rtdb_value::error::{Anomaly, Result};
use tokio::{io::{AsyncRead, AsyncWrite, ReadBuf}, sync::mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{service::Routes, transport::server::Connected};

use crate::{origin::RequestOrigin, router::GrpcPathRouter};

#[derive(Clone)]
pub(crate) struct ConnectionExtensions(pub http::Extensions);

pub struct ConnectionIngress<S> {
    connections: mpsc::Sender<ConnectionIo<S>>,
    cancellation: CancellationToken,
}

impl<S> Clone for ConnectionIngress<S> {
    fn clone(&self) -> Self {
        Self { connections: self.connections.clone(), cancellation: self.cancellation.clone() }
    }
}

impl<S> ConnectionIngress<S> {
    pub fn serve(&self, stream: S, origin: RequestOrigin, mut extensions: http::Extensions) -> Result<()> {
        extensions.insert(origin);
        self.connections.try_send(ConnectionIo {
            stream,
            cancellation: Box::pin(self.cancellation.clone().cancelled_owned()),
            extensions: ConnectionExtensions(extensions),
        }).map_err(|_| network("The pool Flight listener cannot accept this connection"))
    }
}

pub struct Incoming<S> {
    connections: mpsc::Receiver<ConnectionIo<S>>,
    cancellation: CancellationToken,
}

impl<S> Incoming<S>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    pub fn channel(cancellation: CancellationToken) -> (ConnectionIngress<S>, Self) {
        let (send, receive) = mpsc::channel(32);
        (
            ConnectionIngress { connections: send, cancellation: cancellation.clone() },
            Self { connections: receive, cancellation },
        )
    }

    pub async fn serve(self, router: GrpcPathRouter) -> Result<()> {
        let mut http = tonic::transport::Server::builder().http2_max_header_list_size(8192);
        // Every path reaches the assembled router.
        let routes = Routes::default().into_axum_router().fallback_service(router);
        let incoming = ReceiverStream::new(self.connections).map(io::Result::Ok);
        http.add_routes(Routes::from(routes))
            .serve_with_incoming_shutdown(incoming, self.cancellation.cancelled_owned())
            .await
            .map_err(network)
    }
}

struct ConnectionIo<S> {
    stream: S,
    cancellation: Pin<Box<dyn Future<Output = ()> + Send>>,
    extensions: ConnectionExtensions,
}

impl<S> Connected for ConnectionIo<S> {
    type ConnectInfo = ConnectionExtensions;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.extensions.clone()
    }
}

impl<S> ConnectionIo<S> {
    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if self.cancellation.as_mut().poll(cx).is_ready() {
            return Err(io::Error::new(io::ErrorKind::ConnectionAborted, "Flight server stopped"));
        }
        Ok(())
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for ConnectionIo<S> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buffer: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_read(cx, buffer)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for ConnectionIo<S> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

fn network(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::TRANSPORT, error.to_string())
}

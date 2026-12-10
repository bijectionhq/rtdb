//! HTTP/2 carriage for accepted streams, from either a listener or a peer relay.

use std::{
    future::Future, io, pin::Pin, sync::Arc,
    task::{Context, Poll},
};

use futures::StreamExt as _;
use rtdb_cell::{
    database_handle::delivery::egress::{ConnectionEgress, EgressIo},
    peer::Transport,
};
use rtdb_net::listen::Listening;
use rtdb_value::error::{Anomaly, Result};
use tokio::{io::{AsyncRead, AsyncWrite, ReadBuf}, sync::mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{service::Routes, transport::server::Connected};

use crate::{origin::{Connection, RequestOrigin}, router::GrpcPathRouter};

#[derive(Clone)]
pub struct ConnectionIngress {
    connections: mpsc::Sender<ConnectionIo>,
    cancellation: CancellationToken,
}

impl ConnectionIngress {
    pub fn serve(&self, stream: Box<dyn Transport>, origin: RequestOrigin) -> Result<()> {
        self.connections.try_send(ConnectionIo {
            stream: EgressIo::new(stream, Arc::new(ConnectionEgress::default())),
            cancellation: Box::pin(self.cancellation.clone().cancelled_owned()),
            origin,
        }).map_err(|_| network("The pool Flight listener cannot accept this connection"))
    }

    pub async fn listen(self, listener: Listening) -> Result<()> {
        listener.run(
            move |stream| {
                let ingress = self.clone();
                async move {
                    if let Ok(proof) = stream.connection_proof() {
                        let remote = stream.peer_addr().as_tcp();
                        let _ = ingress.serve(Box::new(stream), RequestOrigin {
                            proof,
                            remote,
                            relayed: false,
                        });
                    }
                }
            },
            |_| async {},
        ).await
    }
}

pub struct Incoming {
    connections: mpsc::Receiver<ConnectionIo>,
    cancellation: CancellationToken,
}

impl Incoming {
    pub fn channel(cancellation: CancellationToken) -> (ConnectionIngress, Self) {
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

struct ConnectionIo {
    stream: EgressIo<Box<dyn Transport>>,
    cancellation: Pin<Box<dyn Future<Output = ()> + Send>>,
    origin: RequestOrigin,
}

impl Connected for ConnectionIo {
    type ConnectInfo = Connection;

    fn connect_info(&self) -> Self::ConnectInfo {
        Connection { origin: self.origin, egress: Arc::clone(self.stream.egress()) }
    }
}

impl ConnectionIo {
    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if self.cancellation.as_mut().poll(cx).is_ready() {
            return Err(io::Error::new(io::ErrorKind::ConnectionAborted, "Flight server stopped"));
        }
        Ok(())
    }
}

impl AsyncRead for ConnectionIo {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buffer: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_read(cx, buffer)
    }
}

impl AsyncWrite for ConnectionIo {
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

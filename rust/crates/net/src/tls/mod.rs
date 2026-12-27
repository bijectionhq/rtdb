pub mod errors;
pub mod pem;
pub mod validation;

use std::{future::Future, sync::Arc, time::Duration};

use rtdb_value::error::{Anomaly, Result};
use rustls::{ClientConfig, ServerConfig, server::Acceptor};
use rustls_pki_types::ServerName;
use tokio_rustls::{LazyConfigAcceptor, TlsAcceptor, TlsConnector};

use bijection_effects::WireStream;
use crate::{NetStream, TlsFacts, errors::{TLS_ACCEPT_FAILED, TLS_DIAL_FAILED}, timeout};

pub enum Acceptance {
    Tls(Arc<ServerConfig>),
    ByHello(Arc<dyn HelloPolicy>),
}

pub struct Hello<'a> {
    pub server_name: Option<&'a str>,
    pub alpn: Vec<&'a [u8]>,
}

/// Selects the TLS configuration before any server handshake bytes are sent.
pub trait HelloPolicy: Send + Sync {
    fn choose(&self, hello: &Hello<'_>) -> Result<Arc<ServerConfig>>;
}

impl<F> HelloPolicy for F
where
    F: Fn(&Hello<'_>) -> Result<Arc<ServerConfig>> + Send + Sync,
{
    fn choose(&self, hello: &Hello<'_>) -> Result<Arc<ServerConfig>> {
        self(hello)
    }
}

/// One parsed ClientHello, still bound to the exact transport and first flight it came from.
pub struct PendingTls {
    stream: NetStream,
    first: Vec<u8>,
    accepted: rustls::server::Accepted,
}

impl PendingTls {
    /// Reads at most `limit` bytes without sending a server response, even for malformed TLS.
    pub async fn read(mut stream: NetStream, limit: u64) -> Result<Self> {
        use tokio::io::AsyncReadExt;
        if stream.is_tls() {
            return Err(Anomaly::from_code(TLS_ACCEPT_FAILED, "Stream already uses TLS"));
        }
        let mut first = Vec::new();
        let reader = tokio_util::io::InspectReader::new((&mut stream).take(limit), |bytes: &[u8]| first.extend_from_slice(bytes));
        // Until termination is chosen the endpoint owns all replies, including TLS alerts.
        let io = tokio::io::join(reader, tokio::io::sink());
        let accepted = LazyConfigAcceptor::new(Acceptor::default(), io).await.map_err(tls_accept_failed)?.accepted;
        Ok(Self { stream, first, accepted })
    }

    pub fn hello(&self) -> rustls::server::ClientHello<'_> {
        self.accepted.client_hello()
    }

    /// The caller forwards the entire first flight before copying from the stream.
    pub fn into_splice(self) -> (NetStream, Vec<u8>) {
        (self.stream, self.first)
    }

    /// Continues the parsed handshake with the selected identity.
    pub async fn terminate(self, config: Arc<ServerConfig>) -> Result<NetStream> {
        let Self { stream, accepted, .. } = self;
        stream.server_handshake(|inner| async move {
            tokio_rustls::StartHandshake::from_parts(accepted, inner).into_stream(config).await.map_err(tls_accept_failed)
        }).await
    }
}

impl NetStream {
    pub async fn secure_server(self, acceptance: &Acceptance, within: Duration) -> Result<Self> {
        if self.is_tls() {
            return Err(Anomaly::from_code(TLS_ACCEPT_FAILED, "Stream already uses TLS"));
        }
        let clock = Arc::clone(&self.monotonic);
        let handshake = self.server_handshake(|inner| async move {
            let stream = match acceptance {
                Acceptance::Tls(config) => TlsAcceptor::from(config.clone()).accept(inner).await,
                Acceptance::ByHello(policy) => {
                    let start = LazyConfigAcceptor::new(Acceptor::default(), inner)
                        .await
                        .map_err(tls_accept_failed)?;
                    let hello = start.client_hello();
                    let config = policy.choose(&Hello {
                        server_name: hello.server_name(),
                        alpn: hello.alpn().map(Iterator::collect).unwrap_or_default(),
                    })?;
                    start.into_stream(config).await
                }
            };
            stream.map_err(tls_accept_failed)
        });
        timeout(clock.as_ref(), within, handshake).await
            .ok_or_else(|| Anomaly::from_code(TLS_ACCEPT_FAILED, "TLS accept timed out"))?
    }

    async fn server_handshake<F>(self, handshake: impl FnOnce(Box<dyn WireStream>) -> F) -> Result<Self>
    where
        F: Future<Output = Result<tokio_rustls::server::TlsStream<Box<dyn WireStream>>>>,
    {
        let Self { inner, peer, monotonic, permit, guards, tls: _, expiry } = self;
        let stream = handshake(inner).await?;
        let conn = stream.get_ref().1;
        let tls = Some(TlsFacts {
            chain: conn.peer_certificates().map(<[_]>::to_vec),
            sni: conn.server_name().map(str::to_owned),
            alpn: conn.alpn_protocol().map(<[_]>::to_vec),
        });
        Ok(Self { inner: Box::new(stream), peer, monotonic, tls, permit, guards, expiry })
    }

    pub async fn secure_client(
        self,
        name: ServerName<'static>,
        config: Arc<ClientConfig>,
        within: Duration,
    ) -> Result<Self> {
        if self.is_tls() {
            return Err(Anomaly::from_code(TLS_DIAL_FAILED, "Stream already uses TLS"));
        }
        let Self { inner, peer, monotonic, permit, guards, tls: _, expiry } = self;
        let handshake = TlsConnector::from(config).connect(name, inner);
        let stream = timeout(monotonic.as_ref(), within, handshake).await
            .ok_or_else(|| Anomaly::from_code(TLS_DIAL_FAILED, "TLS dial timed out"))?
            .map_err(|error| Anomaly::from_code(TLS_DIAL_FAILED, error.to_string()))?;
        let conn = stream.get_ref().1;
        let tls = Some(TlsFacts {
            chain: conn.peer_certificates().map(<[_]>::to_vec),
            sni: None,
            alpn: conn.alpn_protocol().map(<[_]>::to_vec),
        });
        Ok(Self { inner: Box::new(stream), peer, monotonic, tls, permit, guards, expiry })
    }
}

fn tls_accept_failed(error: std::io::Error) -> Anomaly {
    Anomaly::from_code(TLS_ACCEPT_FAILED, error.to_string())
}

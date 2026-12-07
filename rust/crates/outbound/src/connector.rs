use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpStream, lookup_host},
    time::timeout,
};
use tokio_rustls::{TlsConnector, client::TlsStream};

use crate::{Destination, EgressPolicy, NonZeroTimeout, TransportSecurity};

/// Unified outbound stream over TCP or verified rustls TLS.
pub enum OutboundStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for OutboundStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for OutboundStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

/// Passive outbound connector enforcing [`EgressPolicy`], [`Destination`] admission,
/// [`NonZeroTimeout`], and rustls [`TransportSecurity`] on every socket open.
#[derive(Clone, Debug)]
pub struct OutboundConnector {
    policy: Arc<EgressPolicy>,
}

impl OutboundConnector {
    pub fn new(policy: Arc<EgressPolicy>) -> Self {
        Self { policy }
    }

    pub fn policy(&self) -> &EgressPolicy {
        &self.policy
    }

    /// Resolves `destination`, verifies every resolved address against [`EgressPolicy`], and opens
    /// a bounded TCP connection.
    pub async fn connect_tcp(
        &self,
        destination: &Destination,
        connect_timeout: NonZeroTimeout,
    ) -> Result<TcpStream> {
        let authority = destination.authority();
        let addrs: Vec<_> = timeout(connect_timeout.as_duration(), lookup_host(&authority))
            .await
            .map_err(|_| transport_error(format!("DNS lookup timed out for {authority}")))?
            .map_err(|e| transport_error(format!("DNS lookup failed for {authority}: {e}")))?
            .collect();
        if addrs.is_empty() {
            return Err(transport_error(format!("DNS lookup returned no addresses for {authority}")));
        }
        let mut admitted = Vec::with_capacity(addrs.len());
        for addr in addrs {
            admitted.push(self.policy.admit_socket_addr(addr)?);
        }
        let mut last_error = None;
        for addr in admitted {
            match timeout(connect_timeout.as_duration(), TcpStream::connect(addr)).await {
                Ok(Ok(stream)) => {
                    let _ = stream.set_nodelay(true);
                    return Ok(stream);
                }
                Ok(Err(e)) => last_error = Some(format!("{addr}: {e}")),
                Err(_) => last_error = Some(format!("{addr}: connect timed out")),
            }
        }
        Err(transport_error(format!(
            "Failed to connect to {authority}: {}",
            last_error.unwrap_or_else(|| "no reachable address".into())
        )))
    }

    /// Opens a TCP connection and immediately performs a verified rustls handshake when
    /// `security` is [`TransportSecurity::VerifiedTls`].
    pub async fn connect(
        &self,
        destination: &Destination,
        security: &TransportSecurity,
        connect_timeout: NonZeroTimeout,
    ) -> Result<OutboundStream> {
        let tcp = self.connect_tcp(destination, connect_timeout).await?;
        match security {
            TransportSecurity::Plaintext => Ok(OutboundStream::Plain(tcp)),
            TransportSecurity::VerifiedTls { .. } => {
                self.upgrade_tls(tcp, destination, security, connect_timeout).await
            }
        }
    }

    /// Upgrades an already-connected TCP stream (e.g. after Postgres `SSLRequest`) to verified TLS.
    pub async fn upgrade_tls(
        &self,
        tcp: TcpStream,
        destination: &Destination,
        security: &TransportSecurity,
        handshake_timeout: NonZeroTimeout,
    ) -> Result<OutboundStream> {
        let (config, server_name) = security.build_rustls_config(destination.host())?;
        let connector = TlsConnector::from(config);
        let tls = timeout(handshake_timeout.as_duration(), connector.connect(server_name, tcp))
            .await
            .map_err(|_| transport_error(format!("TLS handshake timed out for {}", destination.authority())))?
            .map_err(|e| transport_error(format!("TLS handshake failed for {}: {e}", destination.authority())))?;
        Ok(OutboundStream::Tls(Box::new(tls)))
    }
}

pub(crate) fn transport_error(message: impl Into<String>) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/outbound-transport", message)
}

//! Passive stream fault decorator over any [`Network`], constructible only from
//! [`Consultation`] (Pass O §3.2, N10(b)).

use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use async_trait::async_trait;
use rtdb_effects::deterministic::{Consultation, ProcessIdentity, StreamDecision, StreamSite};
use rtdb_value::error::Result;
use rustls::{ClientConfig, ServerConfig};
use rustls_pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::{BoundListener, NetAddress, NetStream, Network, TransportStream, net_unavailable};

/// Passive [`Network`] decorator consulting [`Consultation`] on stream bind, accept, dial, read, and write.
pub struct Faulty<N> {
    inner: N,
    consultation: Consultation,
    process: ProcessIdentity,
}

impl<N> Faulty<N> {
    pub fn new(inner: N, consultation: Consultation, process: ProcessIdentity) -> Self {
        Self {
            inner,
            consultation,
            process,
        }
    }
}

struct FaultyListener {
    inner: Box<dyn BoundListener>,
    consultation: Consultation,
    process: ProcessIdentity,
}

#[async_trait]
impl BoundListener for FaultyListener {
    fn local_addr(&self) -> NetAddress {
        self.inner.local_addr()
    }

    async fn accept(&mut self) -> Result<NetStream> {
        let site = StreamSite::new("network", "accept", self.inner.local_addr().to_string());
        if self
            .consultation
            .consult_stream_async(&self.process, &site)
            .await
        {
            return Err(net_unavailable(
                "rtdb.net/stream-severed",
                "Deterministic fault severed accepted stream",
            ));
        }
        let stream = self.inner.accept().await?;
        Ok(wrap_stream(stream, self.consultation.clone(), self.process.clone()))
    }
}

#[async_trait]
impl<N: Network + Send + Sync> Network for Faulty<N> {
    async fn bind(
        &self,
        addr: NetAddress,
        tls: Option<Arc<ServerConfig>>,
    ) -> Result<Box<dyn BoundListener>> {
        let site = StreamSite::new("network", "bind", addr.to_string());
        if self
            .consultation
            .consult_stream_async(&self.process, &site)
            .await
        {
            return Err(net_unavailable(
                "rtdb.net/stream-severed",
                format!("Deterministic fault severed bind on {addr}"),
            ));
        }
        let listener = self.inner.bind(addr, tls).await?;
        Ok(Box::new(FaultyListener {
            inner: listener,
            consultation: self.consultation.clone(),
            process: self.process.clone(),
        }))
    }

    async fn dial(
        &self,
        addr: &NetAddress,
        server_name: Option<ServerName<'static>>,
        tls: Option<Arc<ClientConfig>>,
    ) -> Result<NetStream> {
        let site = StreamSite::new("network", "dial", addr.to_string());
        if self
            .consultation
            .consult_stream_async(&self.process, &site)
            .await
        {
            return Err(net_unavailable(
                "rtdb.net/stream-severed",
                format!("Deterministic fault severed dial to {addr}"),
            ));
        }
        let stream = self.inner.dial(addr, server_name, tls).await?;
        Ok(wrap_stream(stream, self.consultation.clone(), self.process.clone()))
    }
}

fn wrap_stream(
    stream: NetStream,
    consultation: Consultation,
    process: ProcessIdentity,
) -> NetStream {
    let (inner, peer, proof, sni, alpn, tls) = stream.into_parts();
    let wrapped = FaultyStream {
        inner,
        peer_label: peer.to_string(),
        consultation,
        process,
        severed: false,
    };
    NetStream::new(wrapped, peer, proof, sni, alpn, tls)
}

struct FaultyStream {
    inner: Box<dyn TransportStream>,
    peer_label: String,
    consultation: Consultation,
    process: ProcessIdentity,
    severed: bool,
}

impl FaultyStream {
    fn check(&mut self, operation: &'static str) -> io::Result<()> {
        if self.severed {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "stream severed by deterministic fault",
            ));
        }
        let site = StreamSite::new("network", operation, self.peer_label.clone());
        match self.consultation.consult_stream(&self.process, &site) {
            StreamDecision::Proceed | StreamDecision::Delay(_) => Ok(()),
            StreamDecision::Sever => {
                self.severed = true;
                Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "stream severed by deterministic fault",
                ))
            }
        }
    }
}

impl AsyncRead for FaultyStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if let Err(err) = self.check("read") {
            return Poll::Ready(Err(err));
        }
        Pin::new(&mut *self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for FaultyStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if let Err(err) = self.check("write") {
            return Poll::Ready(Err(err));
        }
        Pin::new(&mut *self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.severed {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "stream severed by deterministic fault",
            )));
        }
        Pin::new(&mut *self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_shutdown(cx)
    }
}

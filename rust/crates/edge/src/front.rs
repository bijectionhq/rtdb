//! The node terminates client TLS for its pool and hands the accepted stream to pgwire or Flight SQL in-process.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{LazyConfigAcceptor, server::TlsStream};
use tokio_rustls::rustls::{ServerConfig, server::Acceptor};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// ALPN of pgwire over direct TLS (PostgreSQL 17 `sslnegotiation=direct`).
pub const PGWIRE_ALPN: &[u8] = b"postgresql";
/// ALPN of Flight SQL's HTTP/2.
pub const FLIGHT_ALPN: &[u8] = b"h2";

/// How long a client may take to send its ClientHello.
const HELLO_WITHIN: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol { Pgwire, FlightSql }

impl Protocol {
    /// The protocol the client's ALPN offers, pgwire first.
    pub fn offered<'a>(alpn: impl Iterator<Item = &'a [u8]>) -> Option<Self> {
        let offered: Vec<&[u8]> = alpn.collect();
        if offered.contains(&PGWIRE_ALPN) { return Some(Protocol::Pgwire); }
        offered.contains(&FLIGHT_ALPN).then_some(Protocol::FlightSql)
    }

    fn alpn(self) -> &'static [u8] {
        match self {
            Protocol::Pgwire => PGWIRE_ALPN,
            Protocol::FlightSql => FLIGHT_ALPN,
        }
    }
}

pub trait PgwireIngress: Send + Sync {
    fn client(&self, stream: TlsStream<TcpStream>, remote: SocketAddr) -> Result<()>;
}

pub trait FlightIngress: Send + Sync {
    fn client(&self, stream: TlsStream<TcpStream>, remote: SocketAddr) -> Result<()>;
    fn peer(&self, stream: Box<dyn rtdb_cell::peer::Transport>,
        client_certificate: Option<[u8; 32]>, client_addr: Option<SocketAddr>) -> Result<()>;
}

pub struct Front {
    pub pool: String,
    /// The certificate for the pool hostname.
    pub tls: Arc<ServerConfig>,
    pub pgwire: Option<Arc<dyn PgwireIngress>>,
    pub flight: Option<Arc<dyn FlightIngress>>,
}

/// Serves client connections on `listener` until cancelled.
pub async fn serve(listener: TcpListener, front: Arc<Front>, cancellation: CancellationToken) -> Result<()> {
    let tasks = TaskTracker::new();
    loop {
        let (client, _) = tokio::select! {
            biased;
            _ = cancellation.cancelled() => break,
            accepted = listener.accept() => match accepted { Ok(accepted) => accepted, Err(_) => continue },
        };
        let _ = client.set_nodelay(true);
        let front = Arc::clone(&front);
        let cancellation = cancellation.child_token();
        tasks.spawn(async move {
            if let Some(Err(error)) = cancellation.run_until_cancelled(front.connection(client)).await {
                tracing::debug!(target: "rtdb_edge::front", code = %error.code, "Client connection ended");
            }
        });
    }
    tasks.close();
    tasks.wait().await;
    Ok(())
}

impl Front {
    async fn connection(&self, client: TcpStream) -> Result<()> {
        let remote = client.peer_addr().map_err(io)?;
        let start = tokio::time::timeout(HELLO_WITHIN, LazyConfigAcceptor::new(Acceptor::default(), client)).await
            .map_err(|_| refused("The client did not send its ClientHello in time"))?.map_err(io)?;
        let hello = start.client_hello();
        if hello.server_name().and_then(crate::ingress::sni_pool).as_deref() != Some(self.pool.as_str()) {
            return Err(refused("The client must name this node's pool by SNI"));
        }
        let protocol = hello.alpn().and_then(Protocol::offered)
            .ok_or_else(|| refused("The client offered neither ALPN postgresql nor h2"))?;
        let mut config = (*self.tls).clone();
        config.alpn_protocols = vec![protocol.alpn().to_vec()];
        match protocol {
            Protocol::FlightSql => {
                let flight = self.flight.as_ref().ok_or_else(|| refused("This node serves no Flight SQL"))?;
                let stream = start.into_stream(Arc::new(config)).await.map_err(io)?;
                flight.client(stream, remote)?;
            }
            Protocol::Pgwire => {
                let pgwire = self.pgwire.as_ref().ok_or_else(|| refused("This node serves no pgwire"))?;
                let stream = start.into_stream(Arc::new(config)).await.map_err(io)?;
                pgwire.client(stream, remote)?;
            }
        }
        Ok(())
    }
}

fn refused(message: &str) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.edge/front-refused", message.to_owned()) }
fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.edge/front-io", error.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alpn_chooses_the_protocol() {
        let offered = |alpn: &[&'static [u8]]| Protocol::offered(alpn.iter().copied());
        assert_eq!(offered(&[b"h2", b"postgresql"]), Some(Protocol::Pgwire));
        assert_eq!(offered(&[b"h2"]), Some(Protocol::FlightSql));
        assert_eq!(offered(&[b"http/1.1"]), None);
    }
}

//! The node terminates client TLS for its pool and hands the accepted stream to pgwire or Flight SQL in-process.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rtdb_value::error::{Anomaly, Result};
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

/// The client protocol a connection speaks, holding the node's ingress for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Served<P, F> { Pgwire(P), FlightSql(F) }

impl<P, F> Served<P, F> {
    /// The protocol the client's ALPN offers that the node serves, pgwire first. A node that serves no pgwire (its
    /// `process.node.pgwire` is off) never chooses it, so a client offering both speaks Flight SQL.
    fn chosen(offered: &[&[u8]], pgwire: Option<P>, flight: Option<F>) -> Option<Self> {
        match (pgwire, flight) {
            (Some(pgwire), _) if offered.contains(&PGWIRE_ALPN) => Some(Served::Pgwire(pgwire)),
            (_, Some(flight)) if offered.contains(&FLIGHT_ALPN) => Some(Served::FlightSql(flight)),
            _ => None,
        }
    }

    fn alpn(&self) -> &'static [u8] {
        match self {
            Served::Pgwire(_) => PGWIRE_ALPN,
            Served::FlightSql(_) => FLIGHT_ALPN,
        }
    }
}

pub trait PgwireIngress: Send + Sync {
    fn client(&self, stream: TlsStream<TcpStream>, remote: SocketAddr) -> Result<()>;
}

pub trait FlightIngress: Send + Sync {
    fn client(&self, stream: TlsStream<TcpStream>, remote: SocketAddr) -> Result<()>;
    fn peer(&self, stream: Box<dyn rtdb_cell::peer::Transport>,
        proof: rtdb_crypto::ConnectionProof, client_addr: Option<SocketAddr>) -> Result<()>;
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
                tracing::debug!(target: "rtdb_edge::front", code = %error.code.name, "Client connection ended");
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
        let offered: Vec<&[u8]> = hello.alpn().map(Iterator::collect).unwrap_or_default();
        let served = Served::chosen(&offered, self.pgwire.as_ref(), self.flight.as_ref())
            .ok_or_else(|| refused("The client offered no ALPN this node serves (postgresql or h2)"))?;
        let mut config = (*self.tls).clone();
        config.alpn_protocols = vec![served.alpn().to_vec()];
        let stream = start.into_stream(Arc::new(config)).await.map_err(io)?;
        match served {
            Served::Pgwire(pgwire) => pgwire.client(stream, remote)?,
            Served::FlightSql(flight) => flight.client(stream, remote)?,
        }
        Ok(())
    }
}

fn refused(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::FRONT_REFUSED, message.to_owned()) }
fn io(error: std::io::Error) -> Anomaly { Anomaly::from_code(crate::errors::FRONT_IO, error.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alpn_chooses_a_served_protocol_pgwire_first() {
        let chosen = |alpn: &[&'static [u8]], pgwire: bool, flight: bool| {
            Served::chosen(alpn, pgwire.then_some("pgwire"), flight.then_some("flight"))
        };
        assert_eq!(chosen(&[b"h2", b"postgresql"], true, true), Some(Served::Pgwire("pgwire")));
        assert_eq!(chosen(&[b"h2"], true, true), Some(Served::FlightSql("flight")));
        assert_eq!(chosen(&[b"http/1.1"], true, true), None);
        assert_eq!(chosen(&[b"h2", b"postgresql"], false, true), Some(Served::FlightSql("flight")), "pgwire off");
        assert_eq!(chosen(&[b"postgresql"], false, true), None, "a node with pgwire off never speaks it");
    }
}

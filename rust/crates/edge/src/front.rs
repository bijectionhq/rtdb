//! The node terminates client TLS for its pool and passes the negotiated protocol to its loopback listener.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, pg::{CAPABILITY_PARAMETER, REQUIRED_INSTALLATION_PARAMETER, VERIFIED_INSTALLATION_PARAMETER}};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{LazyConfigAcceptor, server::TlsStream};
use tokio_rustls::rustls::{ServerConfig, server::Acceptor};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use rtdb_cell::peer::{Verdict, catalog_name};
use rtdb_value::lineage::LineageDbId;

/// ALPN of pgwire over direct TLS (PostgreSQL 17 `sslnegotiation=direct`).
pub const PGWIRE_ALPN: &[u8] = b"postgresql";
/// ALPN of Flight SQL's HTTP/2.
pub const FLIGHT_ALPN: &[u8] = b"h2";

/// How long a client may take to send its ClientHello and, once served, its startup.
const HELLO_WITHIN: Duration = Duration::from_secs(10);
const MAXIMUM_STARTUP_BYTES: usize = 10_000;
const PROTOCOL_3: i32 = 196_608;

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

/// The databases this node writes, as the front serves clients from them.
#[async_trait::async_trait]
pub trait Holdings: Send + Sync {
    async fn database(&self, name: &str) -> Result<Option<LineageDbId>>;
    /// Activates `db_id` here if its head lets this node.
    async fn wake(&self, db_id: LineageDbId) -> Result<Verdict>;
}

pub trait FlightIngress: Send + Sync {
    fn client(&self, stream: TlsStream<TcpStream>, remote: SocketAddr) -> Result<()>;
    fn peer(&self, stream: Box<dyn rtdb_cell::peer::Transport>,
        client_certificate: Option<[u8; 32]>, client_addr: Option<SocketAddr>) -> Result<()>;
}

pub struct Front {
    pub holdings: Arc<dyn Holdings>,
    pub pool: String,
    /// The certificate for the pool hostname.
    pub tls: Arc<ServerConfig>,
    pub pgwire: SocketAddr,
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
                tracing::debug!(target: "rtdb_multi::front", code = %error.code, "Client connection ended");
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
                let mut client = start.into_stream(Arc::new(config)).await.map_err(io)?;
                let startup = tokio::time::timeout(HELLO_WITHIN, self.pgwire_startup(&mut client)).await
                    .map_err(|_| refused("The client did not send its startup in time"))??;
                let mut local = TcpStream::connect(self.pgwire).await.map_err(io)?;
                let _ = local.set_nodelay(true);
                local.write_all(&startup).await.map_err(io)?;
                let _ = tokio::io::copy_bidirectional(&mut client, &mut local).await;
            }
        }
        Ok(())
    }

    async fn pgwire_startup(&self, client: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>> {
        match startup(client).await? {
            Startup::Cancel(message) => Ok(message),
            Startup::Connect(mut parameters) => {
                let name = parameters.get("database").or_else(|| parameters.get("user"))
                    .ok_or_else(|| refused("The startup must name a database"))?;
                let db_id = self.holdings.database(name).await?
                    .ok_or_else(|| refused("This pool serves no database by that name"))?;
                if !matches!(self.holdings.wake(db_id).await?, Verdict::Accept { .. }) {
                    return Err(refused("Another node writes this database"));
                }
                parameters.insert("database".into(), catalog_name(db_id));
                Ok(encode_startup(&parameters))
            }
        }
    }
}

enum Startup { Cancel(Vec<u8>), Connect(BTreeMap<String, String>) }

async fn startup(client: &mut (impl AsyncRead + Unpin)) -> Result<Startup> {
    let length = client.read_i32().await.map_err(io)?;
    let length = usize::try_from(length).ok().filter(|length| (8..=MAXIMUM_STARTUP_BYTES).contains(length))
        .ok_or_else(|| Anomaly::incorrect("rtdb.multi/startup", "Startup message length is out of range"))?;
    let mut body = vec![0; length - 4];
    client.read_exact(&mut body).await.map_err(io)?;
    if i32::from_be_bytes(body[..4].try_into().expect("four bytes")) != PROTOCOL_3 {
        let mut message = (length as i32).to_be_bytes().to_vec();
        message.extend_from_slice(&body);
        return Ok(Startup::Cancel(message));
    }
    let mut parameters = BTreeMap::new();
    let mut fields = body[4..].split(|byte| *byte == 0).map(|field| String::from_utf8_lossy(field).into_owned());
    while let (Some(key), Some(value)) = (fields.next(), fields.next()) {
        if key.is_empty() { break; }
        parameters.insert(key, value);
    }
    parameters.remove(CAPABILITY_PARAMETER);
    parameters.retain(|key, _| !key.eq_ignore_ascii_case(REQUIRED_INSTALLATION_PARAMETER)
        && !key.eq_ignore_ascii_case(VERIFIED_INSTALLATION_PARAMETER));
    Ok(Startup::Connect(parameters))
}

/// A protocol-3 startup message carrying `parameters`.
pub fn encode_startup(parameters: &BTreeMap<String, String>) -> Vec<u8> {
    let mut body = PROTOCOL_3.to_be_bytes().to_vec();
    for (key, value) in parameters { for field in [key, value] { body.extend_from_slice(field.as_bytes()); body.push(0); } }
    body.push(0);
    let mut bytes = ((body.len() + 4) as i32).to_be_bytes().to_vec();
    bytes.extend_from_slice(&body);
    bytes
}

fn refused(message: &str) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/front-refused", message.to_owned()) }
fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/front-io", error.to_string()) }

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

    #[tokio::test]
    async fn a_startup_carries_the_database_and_drops_granted_parameters() {
        let sent = encode_startup(&BTreeMap::from([
            ("database".to_owned(), "orders".to_owned()),
            ("user".to_owned(), "alice".to_owned()),
            (CAPABILITY_PARAMETER.to_owned(), "forged".to_owned()),
            (REQUIRED_INSTALLATION_PARAMETER.to_ascii_uppercase(), "forged".to_owned()),
            (VERIFIED_INSTALLATION_PARAMETER.to_ascii_uppercase(), "forged".to_owned()),
        ]));
        let Startup::Connect(parameters) = startup(&mut sent.as_slice()).await.unwrap() else { panic!("expected startup") };
        assert_eq!(parameters, BTreeMap::from([
            ("database".to_owned(), "orders".to_owned()),
            ("user".to_owned(), "alice".to_owned()),
        ]));
        let cancel = [0, 0, 0, 16, 4, 210, 22, 46, 0, 0, 0, 1, 0, 0, 0, 2];
        assert!(matches!(startup(&mut cancel.as_slice()).await.unwrap(), Startup::Cancel(bytes) if bytes == cancel));
    }
}

#[async_trait::async_trait]
impl Holdings for rtdb_cell::agent::Agent {
    async fn database(&self, name: &str) -> Result<Option<LineageDbId>> {
        self.cell().serving_database(name).await
    }

    async fn wake(&self, db_id: LineageDbId) -> Result<Verdict> { self.residency().wake(db_id, rtdb_cell::agent::residency::WakeKind::Demand).await }
}

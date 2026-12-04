//! The node's client front: where client TLS ends, since the edge only splices bytes (`ingress`).
//!
//! The front reads the ClientHello before it answers, takes the database name from the SNI's first label and the
//! protocol from ALPN (`postgresql` for pgwire's direct TLS, `h2` for Flight SQL), and resolves the name in this node's
//! own pool through `name/<pool>/<name>`. It serves the database if this node writes it, or once an activation here
//! wakes it or fails it over. Anything else it refuses by closing before its ServerHello, so the edge, which still
//! holds the ClientHello, offers it to the next ranked node, or closes the client, which reconnects.
//!
//! Past the handshake the front splices the plaintext onto the node's own loopback listener. A pgwire startup is
//! rewritten only so that `database` names the database's catalog name; a capability or installation parameter the
//! client sent is dropped, since only the node grants one.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rtdb_store::directory::{Pool, Registers};
use rtdb_store::directory::registers::name::NameRecord;
use rtdb_types::{Anomaly, AnomalyCategory, CAPABILITY_PARAMETER, REQUIRED_INSTALLATION_PARAMETER, Result, VERIFIED_INSTALLATION_PARAMETER};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::LazyConfigAcceptor;
use tokio_rustls::rustls::{ServerConfig, server::Acceptor};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use rtdb_cell::peer::{Verdict, catalog_name};
use rtdb_types::lineage::LineageDbId;

/// ALPN of pgwire over direct TLS (PostgreSQL 17 `sslnegotiation=direct`).
pub const PGWIRE_ALPN: &[u8] = b"postgresql";
/// ALPN of Flight SQL's HTTP/2.
pub const FLIGHT_ALPN: &[u8] = b"h2";

/// How long a client may take to send its ClientHello and, once served, its startup.
const HELLO_WITHIN: Duration = Duration::from_secs(10);
const MAXIMUM_STARTUP_BYTES: usize = 10_000;
const PROTOCOL_3: i32 = 196_608;

/// The node's own loopback listeners, which only the front reaches.
#[derive(Clone, Debug)]
pub struct Listeners { pub pgwire: SocketAddr, pub flight_sql: Option<SocketAddr> }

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
    /// The pool whose `name/` records the front resolves.
    fn pool(&self) -> &Pool;
    /// Keeps `db_id` in use until the guard drops, if this node writes it.
    fn hold(&self, db_id: LineageDbId) -> Option<Box<dyn Send>>;
    /// Activates `db_id` here if its head lets this node.
    async fn wake(&self, db_id: LineageDbId) -> Result<Verdict>;
}

pub struct Front {
    pub holdings: Arc<dyn Holdings>,
    pub registers: Registers,
    /// The certificate this node presents for its cell's database names: one SAN per name, or `*.<cell domain>`.
    pub tls: Arc<ServerConfig>,
    pub listeners: Listeners,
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
        let start = tokio::time::timeout(HELLO_WITHIN, LazyConfigAcceptor::new(Acceptor::default(), client)).await
            .map_err(|_| refused("The client did not send its ClientHello in time"))?.map_err(io)?;
        let hello = start.client_hello();
        let name = hello.server_name().and_then(crate::ingress::sni_name)
            .ok_or_else(|| refused("The client named no database by SNI"))?;
        let protocol = hello.alpn().and_then(Protocol::offered)
            .ok_or_else(|| refused("The client offered neither ALPN postgresql nor h2"))?;
        let db_id = self.database(&name).await?;
        // Dropping `start` before the handshake closes the connection with no byte sent: the edge's refusal signal.
        let in_use = self.serving(db_id).await?;
        let mut config = (*self.tls).clone();
        config.alpn_protocols = vec![protocol.alpn().to_vec()];
        let mut client = start.into_stream(Arc::new(config)).await.map_err(io)?;
        let target = match protocol {
            Protocol::Pgwire => Some(self.listeners.pgwire),
            Protocol::FlightSql => self.listeners.flight_sql,
        }.ok_or_else(|| refused("This node serves no Flight SQL"))?;
        let mut local = TcpStream::connect(target).await.map_err(io)?;
        let _ = local.set_nodelay(true);
        if protocol == Protocol::Pgwire {
            let startup = tokio::time::timeout(HELLO_WITHIN, startup(&mut client, db_id)).await
                .map_err(|_| refused("The client did not send its startup in time"))??;
            local.write_all(&startup).await.map_err(io)?;
        }
        let _ = tokio::io::copy_bidirectional(&mut client, &mut local).await;
        drop(in_use);
        Ok(())
    }

    /// The database `name` binds in this node's pool. A name another pool serves is refused here.
    async fn database(&self, name: &str) -> Result<LineageDbId> {
        match self.registers.names().name(self.holdings.pool(), name).await?.map(|observed| observed.value) {
            Some(NameRecord::Bound { db, .. }) => Ok(LineageDbId(db.0)),
            _ => Err(refused("This pool serves no database by that name")),
        }
    }

    /// Holds `db_id` in use while this node writes it, activating it here first if the head lets this node.
    async fn serving(&self, db_id: LineageDbId) -> Result<Box<dyn Send>> {
        if let Some(held) = self.holdings.hold(db_id) { return Ok(held); }
        match self.holdings.wake(db_id).await? {
            Verdict::Accept { .. } => self.holdings.hold(db_id).ok_or_else(|| refused("The database moved during activation")),
            _ => Err(refused("Another node writes this database")),
        }
    }
}

/// Reads the client's first message and points it at `db_id`. A cancel request passes unchanged.
async fn startup(client: &mut (impl AsyncRead + Unpin), db_id: LineageDbId) -> Result<Vec<u8>> {
    let length = client.read_i32().await.map_err(io)?;
    let length = usize::try_from(length).ok().filter(|length| (8..=MAXIMUM_STARTUP_BYTES).contains(length))
        .ok_or_else(|| Anomaly::incorrect("rtdb.multi/startup", "Startup message length is out of range"))?;
    let mut body = vec![0; length - 4];
    client.read_exact(&mut body).await.map_err(io)?;
    if i32::from_be_bytes(body[..4].try_into().expect("four bytes")) != PROTOCOL_3 {
        let mut message = (length as i32).to_be_bytes().to_vec();
        message.extend_from_slice(&body);
        return Ok(message);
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
    parameters.insert("database".into(), catalog_name(db_id));
    Ok(encode_startup(&parameters))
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
    async fn a_startup_names_the_catalog_database_and_drops_granted_parameters() {
        let db_id = LineageDbId(uuid::Uuid::from_u128(7));
        let sent = encode_startup(&BTreeMap::from([
            ("database".to_owned(), "orders".to_owned()),
            ("user".to_owned(), "alice".to_owned()),
            (CAPABILITY_PARAMETER.to_owned(), "forged".to_owned()),
            (REQUIRED_INSTALLATION_PARAMETER.to_ascii_uppercase(), "forged".to_owned()),
            (VERIFIED_INSTALLATION_PARAMETER.to_ascii_uppercase(), "forged".to_owned()),
        ]));
        let rewritten = startup(&mut sent.as_slice(), db_id).await.unwrap();
        assert_eq!(rewritten, encode_startup(&BTreeMap::from([
            ("database".to_owned(), catalog_name(db_id)),
            ("user".to_owned(), "alice".to_owned()),
        ])));
        let cancel = [0, 0, 0, 16, 4, 210, 22, 46, 0, 0, 0, 1, 0, 0, 0, 2];
        assert_eq!(startup(&mut cancel.as_slice(), db_id).await.unwrap(), cancel.to_vec());
    }
}

//! The HTTP/2 connections to one cell.
use std::{net::SocketAddr, sync::{Arc, atomic::{AtomicUsize, Ordering}}, time::Duration};

use async_trait::async_trait;
use bijection_effects::{Entropy, Monotonic};
use rtdb_adapter_api::{AdminClient, CellClient, DataClient, RegionAdminClient};
use rtdb_client_api::schema::{Awaited, SchemaHost};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, UnavailableKind};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

use crate::hedge::Hedges;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod connections_step;
use connections_step as step;

/// Calls and feeds have connections of their own. A feed holds its stream for as long as it is followed, and a connection
/// carries a bounded number of streams, so feeds would otherwise take the room of the calls.
const CALL_CONNECTIONS: usize = 8;
const FEED_CONNECTIONS: usize = 4;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// A connection with an open stream that answers no ping for this long is given up.
const PING_EVERY: Duration = Duration::from_secs(15);
const PING_TIMEOUT: Duration = Duration::from_secs(5);
/// The largest window that HTTP/2 has. Each stream is bounded on its own, so a stalled one never holds up the others.
const CONNECTION_WINDOW: u32 = (1 << 31) - 1;
const STREAM_WINDOW: u32 = 256 << 10;
/// The largest message that a server of `rtdb.data.v1` sends.
const MAX_ANSWER_BYTES: usize = 64 << 20;

/// The time and the randomness of the client, which its host supplies.
#[derive(Clone)]
pub struct Effects {
    pub clock: Arc<dyn Monotonic>,
    pub entropy: Arc<dyn Entropy>,
}

#[async_trait]
impl SchemaHost for Effects {
    fn draw(&self) -> Result<[u8; 16], Anomaly> {
        let mut drawn = [0; 16];
        self.entropy.fill_bytes(&mut drawn).map_err(|_| {
            Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "The host has no randomness")
        })?;
        Ok(drawn)
    }

    async fn pause(&self, _: Awaited, pause: Duration) -> bool {
        self.clock.sleep(pause).await;
        true
    }
}

/// Where a cell is reached. Every origin is authenticated or on this machine.
#[derive(Clone, Debug)]
pub struct Origin(Endpoint);

impl Origin {
    /// `uri` has the scheme `https`. `tls` names the authority of the server and holds the certificate of the caller.
    pub fn tls(uri: String, tls: ClientTlsConfig) -> Result<Self, Anomaly> {
        let endpoint = Endpoint::from_shared(uri).map_err(|error| refused(&error.to_string()))?;
        if !step::is_https(endpoint.uri().scheme_str().map(str::as_bytes)) { return Err(refused("A cell is reached over https")); }
        endpoint.tls_config(tls).map(Self).map_err(|error| refused(&error.to_string()))
    }

    /// A cell of this machine without TLS, for development and tests.
    pub fn loopback(address: SocketAddr) -> Result<Self, Anomaly> {
        if !address.ip().is_loopback() { return Err(refused("Only a loopback address is reached without TLS")); }
        Endpoint::from_shared(format!("http://{address}")).map(Self).map_err(|error| refused(&error.to_string()))
    }
}

fn refused(message: &str) -> Anomaly { Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message) }

fn tuned(endpoint: Endpoint) -> Endpoint {
    endpoint.connect_timeout(CONNECT_TIMEOUT).tcp_nodelay(true).initial_connection_window_size(CONNECTION_WINDOW)
        .initial_stream_window_size(STREAM_WINDOW).http2_keep_alive_interval(PING_EVERY).keep_alive_timeout(PING_TIMEOUT)
}

/// Connections that are opened when they are first used and opened again after they end.
struct Lanes {
    first: Channel,
    rest: Vec<Channel>,
    next: AtomicUsize,
}

/// One connection of a set.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Lane(usize);

impl Lane {
    /// The connection beside this one, for a second copy.
    pub(crate) fn beside(self) -> Self { Self(step::beside(self.0)) }
}

impl Lanes {
    fn open(endpoint: &Endpoint, count: usize) -> Self {
        let rest = (0..step::further(count)).map(|_| endpoint.connect_lazy()).collect();
        Self { first: endpoint.connect_lazy(), rest, next: AtomicUsize::new(0) }
    }

    fn turn(&self) -> Lane { Lane(self.next.fetch_add(1, Ordering::Relaxed)) }

    fn channel(&self, lane: Lane) -> Channel {
        step::place(lane.0, self.rest.len()).and_then(|at| self.rest.get(at)).unwrap_or(&self.first).clone()
    }
}

/// Shared HTTP/2 channels for one admitted endpoint. Its owner supplies
/// the endpoint, client credentials, runtime and lifetime. Long-lived
/// watches never occupy the pool used for ordinary calls.
pub struct Channels {
    calls: Lanes,
    feeds: Lanes,
}

impl Channels {
    pub fn open(endpoint: Endpoint) -> Self {
        let endpoint = tuned(endpoint);
        Self { calls: Lanes::open(&endpoint, CALL_CONNECTIONS), feeds: Lanes::open(&endpoint, FEED_CONNECTIONS) }
    }

    pub fn call(&self) -> Channel { self.calls.channel(self.calls.turn()) }

    pub fn feed(&self) -> Channel { self.feeds.channel(self.feeds.turn()) }
}

/// The calls of `rtdb.admin.v1` over one connection.
pub(crate) type AdminCalls = AdminClient<Channel>;

/// The connections of a process to one cell. All its databases there share them and the budget of second copies.
pub struct Connections {
    channels: Channels,
    pub(crate) hedges: Hedges,
    pub(crate) effects: Effects,
}

impl Connections {
    /// Connects to nothing yet. Call it inside a Tokio runtime, which then drives the connections.
    pub fn new(origin: &Origin, effects: Effects) -> Self {
        Self {
            channels: Channels::open(origin.0.clone()), hedges: Hedges::new(), effects,
        }
    }

    pub(crate) fn turn(&self) -> Lane { self.channels.calls.turn() }

    pub(crate) fn call(&self, lane: Lane) -> DataClient<Channel> { DataClient::new(self.channels.calls.channel(lane)).max_decoding_message_size(MAX_ANSWER_BYTES) }

    pub(crate) fn admin(&self, lane: Lane) -> AdminCalls { AdminClient::new(self.channels.calls.channel(lane)) }

    pub(crate) fn cell(&self, lane: Lane) -> CellClient<Channel> { CellClient::new(self.channels.calls.channel(lane)).max_decoding_message_size(MAX_ANSWER_BYTES) }

    pub(crate) fn region_admin(&self, lane: Lane) -> RegionAdminClient<Channel> { RegionAdminClient::new(self.channels.calls.channel(lane)) }

    pub(crate) fn feed(&self) -> DataClient<Channel> { DataClient::new(self.channels.feed()).max_decoding_message_size(MAX_ANSWER_BYTES) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_origin_without_tls_is_on_this_machine() {
        assert!(Origin::loopback("127.0.0.1:7000".parse().unwrap()).is_ok());
        assert!(Origin::loopback("[::1]:7000".parse().unwrap()).is_ok());
        assert!(Origin::loopback("10.0.0.1:7000".parse().unwrap()).is_err());
        assert!(Origin::tls("http://cell.example:7000".into(), ClientTlsConfig::new()).is_err());
    }

    #[test]
    fn a_second_copy_never_shares_the_connection_of_the_first() {
        for at in 0..2 * CALL_CONNECTIONS {
            assert_ne!(Lane(at).0 % CALL_CONNECTIONS, Lane(at).beside().0 % CALL_CONNECTIONS);
        }
    }
}

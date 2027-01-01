//! The HTTP/2 connections to one cell.
use std::{net::SocketAddr, sync::{Arc, atomic::{AtomicUsize, Ordering}}, time::Duration};

use async_trait::async_trait;
use bijection_effects::{Entropy, Monotonic};
use rtdb_adapter_api::{AdminClient, RtdbClient, RegionAdminClient};
use rtdb_client_api::schema::{Awaited, SchemaHost};
use rtdb_net::Network;
use rtdb_outbound::{TransportSecurity, grpc::GrpcOrigin};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, UnavailableKind};
use tonic::transport::{Channel, Uri};

use crate::hedge::{Copied, Hedges};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod connections_step;
use connections_step as step;

/// Calls and feeds have connections of their own. A feed holds its stream for as long as it is followed, and a connection
/// carries a bounded number of streams, so feeds would otherwise take the room of the calls.
const CALL_CONNECTIONS: usize = 8;
const FEED_CONNECTIONS: usize = 4;

/// The time and the randomness of the client, which its host supplies.
#[derive(Clone)]
pub struct Effects {
    pub clock: Arc<dyn Monotonic>,
    pub entropy: Arc<dyn Entropy>,
}

impl Effects {
    /// Use the host clock and operating system entropy outside a simulation.
    pub fn system() -> Self {
        let effects = rtdb_effects::system::effects();
        Self { clock: effects.monotonic().clone(), entropy: effects.entropy().clone() }
    }

    /// Waits out the pause before another send. An empty one does not wait for the clock.
    pub(crate) async fn wait_out(&self, pause: Duration) {
        if !pause.is_zero() { self.clock.sleep(pause).await; }
    }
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

/// Where a cell is reached, and over which network. Every origin is authenticated or on this machine.
#[derive(Clone, Debug)]
pub struct Origin(GrpcOrigin);

impl Origin {
    /// `uri` has the scheme `https`. `tls` holds the anchors of the cell and the certificate of the caller
    /// ([`crate::TrustBundle::tls`]).
    pub fn tls(network: Arc<dyn Network>, uri: &str, tls: TransportSecurity) -> Result<Self, Anomaly> {
        let parsed = uri.parse::<Uri>().map_err(|error| refused(&format!("The address of the cell cannot be read: {error}")))?;
        if !step::is_https(parsed.scheme_str().map(str::as_bytes)) { return Err(refused("A cell is reached over https")); }
        GrpcOrigin::tls(network, uri, tls).map(Self)
    }

    /// A cell of this machine without TLS, for development and tests.
    pub fn loopback(network: Arc<dyn Network>, address: SocketAddr) -> Result<Self, Anomaly> {
        GrpcOrigin::loopback(network, address).map(Self)
    }

    /// A TLS endpoint validated on `wall` under `server_name`, for simulated cells.
    pub fn tls_at(
        network: Arc<dyn Network>, address: rtdb_net::NetAddress, server_name: &str, tls: TransportSecurity,
        wall: Arc<dyn bijection_effects::WallClock>,
    ) -> Result<Self, Anomaly> {
        GrpcOrigin::tls_at(network, address, server_name, tls, wall).map(Self)
    }
}

fn refused(message: &str) -> Anomaly { Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message) }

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

    /// The connection that carries `copy` of a call whose first copy goes over this one.
    pub(crate) fn of(self, copy: Copied) -> Self {
        match copy {
            Copied::First => self,
            Copied::Second => self.beside(),
        }
    }
}

impl Lanes {
    fn open(origin: &GrpcOrigin, count: usize) -> Result<Self, Anomaly> {
        let first = origin.channel()?;
        let rest = (0..step::further(count)).map(|_| origin.channel()).collect::<Result<_, _>>()?;
        Ok(Self { first, rest, next: AtomicUsize::new(0) })
    }

    fn turn(&self) -> Lane { Lane(self.next.fetch_add(1, Ordering::Relaxed)) }

    fn channel(&self, lane: Lane) -> Channel {
        step::place(lane.0, self.rest.len()).and_then(|at| self.rest.get(at)).unwrap_or(&self.first).clone()
    }
}

/// Shared HTTP/2 channels for one admitted origin. Its owner supplies
/// the origin with its network and client credentials, the runtime and the lifetime. Long-lived
/// watches never occupy the pool used for ordinary calls.
struct Channels {
    calls: Lanes,
    feeds: Lanes,
}

impl Channels {
    fn open(origin: &Origin) -> Result<Self, Anomaly> {
        Ok(Self { calls: Lanes::open(&origin.0, CALL_CONNECTIONS)?, feeds: Lanes::open(&origin.0, FEED_CONNECTIONS)? })
    }

    pub fn feed(&self) -> Channel { self.feeds.channel(self.feeds.turn()) }
}

/// The calls of `rtdb.admin.v1` over one connection.
pub(crate) type AdminCalls = AdminClient<Channel>;

/// The connections of a process to one cell. All its databases there share them and the budget of second copies.
pub struct Connections {
    channels: Channels,
    pub(crate) hedges: Hedges,
    pub(crate) submit_hedges: Hedges,
    pub(crate) effects: Effects,
}

impl Connections {
    /// Call inside Tokio to open an HTTPS endpoint with the installation's connection roots.
    pub fn connect(
        uri: &str, anchors: &crate::TrustBundle, identity: Option<crate::ClientIdentity>,
    ) -> Result<Arc<Self>, Anomaly> {
        let effects = Effects::system();
        let network = Arc::new(crate::TcpNetwork::new(effects.clock.clone()));
        let origin = Origin::tls(network, uri, anchors.tls(identity))?;
        Ok(Arc::new(Self::new(&origin, effects)?))
    }

    /// Connects to nothing yet. Call it inside a Tokio runtime, which then drives the connections.
    pub fn new(origin: &Origin, effects: Effects) -> Result<Self, Anomaly> {
        Ok(Self { channels: Channels::open(origin)?, hedges: Hedges::new(), submit_hedges: Hedges::new(), effects })
    }

    pub(crate) fn turn(&self) -> Lane { self.channels.calls.turn() }

    pub(crate) fn call(&self, lane: Lane) -> RtdbClient<Channel> { RtdbClient::new(self.channels.calls.channel(lane)) }

    pub(crate) fn operator(&self) -> rtdb_adapter_api::OperatorClient<Channel> {
        rtdb_adapter_api::OperatorClient::new(self.channels.calls.channel(self.turn()))
    }

    pub(crate) fn admin(&self, lane: Lane) -> AdminCalls { AdminClient::new(self.channels.calls.channel(lane)) }


    pub(crate) fn region_admin(&self, lane: Lane) -> RegionAdminClient<Channel> { RegionAdminClient::new(self.channels.calls.channel(lane)) }

    pub(crate) fn feed(&self) -> RtdbClient<Channel> { RtdbClient::new(self.channels.feed()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn admin_and_database_calls_take_ready_replies_at_the_deadline_and_refuse_silence() {
        use crate::{FixedCredentials, HostedConfig, HostedDatabase, admin::AdminConfig, test_clock::TestClock};
        use rtdb_storage_encoding::coord::DatabaseId;
        use std::future::pending;
        use tokio::time::{Instant, sleep, timeout};

        let effects = Effects { clock: Arc::new(TestClock), entropy: rtdb_effects::system::entropy() };
        let network = Arc::new(rtdb_net::MemoryNetwork::new(effects.clock.clone()));
        let origin = Origin::loopback(network, "127.0.0.1:7000".parse().unwrap()).unwrap();
        let connections = Arc::new(Connections::new(&origin, effects).unwrap());
        let patience = Duration::from_secs(3);
        let admin = crate::AdminClient::new(connections.clone(), AdminConfig {
            login: None, patience,
        });
        let database = HostedDatabase::new(connections, HostedConfig {
            id: DatabaseId([7; 16]), name: "test".to_owned(), credentials: Arc::new(FixedCredentials(None)),
            requires: Default::default(), evidence: None, patience,
        });
        let admin_reply = admin.in_time(async { sleep(patience).await; Ok(tonic::Response::new(1)) });
        let database_reply = database.access.in_time(async { sleep(patience).await; Ok(2) });
        let (first, second) = tokio::join!(admin_reply, database_reply);
        assert_eq!(first.unwrap(), 1);
        assert_eq!(second.unwrap(), 2);

        let start = Instant::now();
        let admin_timeout = timeout(patience * 2, admin.in_time::<()>(pending())).await.unwrap();
        assert_eq!(start.elapsed(), patience);
        let start = Instant::now();
        let database_timeout = timeout(patience * 2, database.access.in_time::<()>(pending())).await.unwrap();
        assert_eq!(start.elapsed(), patience);
        for error in [admin_timeout.unwrap_err(), database_timeout.unwrap_err()] {
            assert_eq!(error.code, crate::answers::unanswered().code);
            assert!(error.prior_use_unknown());
        }
    }

    #[test]
    fn a_cell_is_reached_over_https_or_on_this_machine() {
        let network: Arc<dyn Network> = Arc::new(rtdb_net::MemoryNetwork::new(Arc::new(crate::test_clock::TestClock)));
        assert!(Origin::loopback(Arc::clone(&network), "127.0.0.1:7000".parse().unwrap()).is_ok());
        assert!(Origin::loopback(Arc::clone(&network), "10.0.0.1:7000".parse().unwrap()).is_err());
        assert!(Origin::tls(network, "http://cell.example:7000", TransportSecurity::Plaintext).is_err());
    }

    #[test]
    fn a_second_copy_never_shares_the_connection_of_the_first() {
        for at in 0..2 * CALL_CONNECTIONS {
            assert_ne!(Lane(at).0 % CALL_CONNECTIONS, Lane(at).beside().0 % CALL_CONNECTIONS);
        }
    }
}

//! The node's shard peer front (SHARD-v2 R4): a node that holds the home of a database of more than one shard serves
//! `rtdb.shard.v1.ShardPort` to the shard writers and followers of that database that run on other nodes of its class and storage domain, and
//! a node that runs a shard writer or a follower dials it.
//!
//! There is no listener of its own: a shard peer's connection is one of the node's peer front (`rtdb-shard/1` ALPN), already mutually authenticated. This module decides who the caller is:
//!
//! - the role comes only from the verified certificate ([`Certified::role`]): a [`PoolRole::Follower`] is a
//!   [`CallerRole::Follower`], and a [`PoolRole::Member`] that names no shard (an unseated member: the follower handles of a
//!   node's `PoolReads` and `SeatedFollowers`) is a [`CallerRole::Follower`] too, which makes the follower calls alone
//!   (`FOLLOWER_CALLS`: the read-lease calls, `CutTime`, and the reads of home). Members are checked against their own pool’s membership;
//! - the shard a member claims is checked against home's placement alone: it must be placed in a database of its own,
//!   and placement must seat this node's writer of it ([`rtdb_shard::PlacementView::is_seated`]): the `Place` that gave the shard its
//!   ranges, or the failover's `Place` after it, recorded the node in the same record. A claim that fails is refused
//!   `FORBIDDEN`;
//! - a shard writer’s certified pool must also hold that owner’s installed physical head.
//!
//! The front is opened by the database's writer as it wakes with a shard seated on another node ([`ShardServing`]) and
//! closed by the same writer when it parks or drops; a database of one shard, or whose shards all run in process, never
//! opens one, so N = 1 listens on nothing and builds no endpoint. A peer that dials a parked home goes through the node's
//! wake path ([`ShardWake`]).

use std::{collections::BTreeMap, io, sync::{Arc, Mutex, OnceLock}};

use rtdb_cell::peer::Dialer;
use rtdb_cell::peer::node::{ShardPorts, ShardSession};
use rtdb_identity::{Certified, PoolRole};
use rtdb_store::register::Pool;
use rtdb_cell::shard_node::HomeDial;
use rtdb_shard_api::{CallerRole, Dial, Duplex, ShardId, remote_home, serve_connection};
use rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Result}};
use rtdb_shard::{HomeEndpoint, HomeSide, RemoteShardPort, ShardPort, ShardServing};

use crate::errors::{SHARD_FRONT_FORBIDDEN, SHARD_FRONT_NO_HOME};

/// The shard peer front of one node: the endpoints of the databases whose home it holds.
///
/// A database's writer opens its entry as it wakes with a shard seated on another node, through [`ShardServing`], and
/// closes it when it parks or drops: the front never builds an endpoint itself and never opens one on a request. A peer that
/// dials a database whose home is not awake here goes through the node's wake path ([`ShardWake`]), which wakes the
/// writer, which opens its front; the caller retries the typed retryable refusal the wake raises.
pub struct ShardFront {
    endpoints: Mutex<BTreeMap<DatabaseId, Arc<HomeEndpoint>>>,
    wake: OnceLock<Arc<dyn ShardWake>>,
}

/// How the front asks the node to wake the home of a database a shard peer dials while it is parked.
#[async_trait::async_trait]
pub(crate) trait ShardWake: Send + Sync {
    /// Acquires the use of home's seat for the admitted shard connection.
    async fn hold(&self, db_id: DatabaseId) -> Result<Box<dyn Send>>;
    fn idle_seat(&self, db_id: DatabaseId, pool: &str) -> Option<Arc<rtdb_cell::seat::Seat>>;
}

impl ShardFront {
    pub fn new() -> Self { Self { endpoints: Mutex::new(BTreeMap::new()), wake: OnceLock::new() } }

    /// Installs the node's wake path, once the node's agent exists.
    pub(crate) fn attach_wake(&self, wake: Arc<dyn ShardWake>) { let _ = self.wake.set(wake); }

    /// Serves `db_id`'s home to its shard peers through `endpoint`: called by the database's writer as it wakes with a
    /// shard seated on another node.
    pub fn open(&self, db_id: DatabaseId, endpoint: Arc<HomeEndpoint>) {
        self.endpoints.lock().unwrap_or_else(|error| error.into_inner()).insert(db_id, endpoint);
    }

    /// Stops serving `db_id`'s home: its writer parked or dropped.
    pub fn close(&self, db_id: DatabaseId) { self.endpoints.lock().unwrap_or_else(|error| error.into_inner()).remove(&db_id); }

    /// Whether `db_id`'s home is served.
    #[cfg(test)]
    fn serves(&self, db_id: DatabaseId) -> bool { self.endpoint(db_id).is_some() }

    fn endpoint(&self, db_id: DatabaseId) -> Option<Arc<HomeEndpoint>> {
        self.endpoints.lock().unwrap_or_else(|error| error.into_inner()).get(&db_id).cloned()
    }

    /// The endpoint of `db_id`, waking its home through the node when it is not served: the writer's wake opens the front
    /// before it answers, so the first dial of a parked database finds it.
    async fn endpoint_or_wake(&self, db_id: DatabaseId) -> Result<(Arc<HomeEndpoint>, Box<dyn Send>)> {
        let wake = self.wake.get().ok_or_else(no_home)?;
        let hold = wake.hold(db_id).await?;
        let endpoint = self.endpoint(db_id).ok_or_else(no_home)?;
        Ok((endpoint, hold))
    }
}

fn no_home() -> Anomaly {
    Anomaly::from_code(SHARD_FRONT_NO_HOME, "This node holds no home of a database with a shard seated on another node")
}

/// The node's wake path as the front's: the agent wakes the database for demand, which seats its writer, whose wake opens the
/// front. Held weakly: the agent owns the databases whose writers hold the front.
pub(crate) struct AgentWake(pub(crate) std::sync::Weak<rtdb_cell::agent::Agent>);

#[async_trait::async_trait]
impl ShardWake for AgentWake {
    fn idle_seat(&self, db_id: DatabaseId, pool: &str) -> Option<Arc<rtdb_cell::seat::Seat>> {
        let agent = self.0.upgrade()?;
        if agent.pool().as_str() != pool { return None; }
        agent.seats().held(rtdb_store::register::Db(db_id.uuid()))
    }

    async fn hold(&self, db_id: DatabaseId) -> Result<Box<dyn Send>> {
        let agent = self.0.upgrade().ok_or_else(|| Anomaly::from_code(crate::errors::ADAPTER_STARTING, "The pool node is unavailable"))?;
        let residency = agent.residency();
        let hold = if let Some(hold) = residency.use_holding(db_id)? {
            hold
        } else {
            let (_, hold) = residency.wake(db_id, rtdb_cell::agent::residency::WakeKind::Demand).await?;
            hold.ok_or_else(no_home)?
        };
        Ok(Box::new(hold))
    }
}

impl ShardServing for ShardFront {
    fn open(&self, database: uuid::Uuid, endpoint: Arc<HomeEndpoint>) { ShardFront::open(self, DatabaseId::from_uuid(database), endpoint); }

    fn close(&self, database: uuid::Uuid) { ShardFront::close(self, DatabaseId::from_uuid(database)); }
}

/// Who `peer` is to the home of `endpoint`, from its certificate alone, and the shard a member claims only to be checked.
pub fn caller_role(peer: &Certified, claim: Option<u32>, endpoint: &HomeEndpoint) -> Result<CallerRole> {
    role_of(peer.role, &peer.node.to_string(), claim, endpoint)
}

fn role_of(role: PoolRole, node: &str, claim: Option<u32>, endpoint: &HomeEndpoint) -> Result<CallerRole> {
    let forbidden = |message: &str| Anomaly::from_code(SHARD_FRONT_FORBIDDEN, message.to_owned());
    match (role, claim) {
        (PoolRole::Follower, None) => Ok(CallerRole::Follower),
        (PoolRole::Follower, Some(_)) => Err(forbidden("A follower is not a shard's writer")),
        // An unseated member holds the follower's calls and no more: `CallerRole::Follower` allows only `FOLLOWER_CALLS`.
        (PoolRole::Member, None) => Ok(CallerRole::Follower),
        (PoolRole::Member, Some(shard)) => {
            let shard = ShardId(shard);
            if shard == ShardId::HOME {
                return Err(forbidden("Home is not a remote shard"));
            }
            let placement = endpoint.home().placement();
            if placement.stream_of(shard).is_none() {
                return Err(forbidden("The shard has no database of its own placed"));
            }
            if placement.is_seated(shard, node) {
                Ok(CallerRole::Shard(shard))
            } else {
                Err(forbidden("Home's placement does not seat this node's writer of the shard"))
            }
        }
    }
}

struct Session {
    endpoint: Arc<HomeEndpoint>,
    role: CallerRole,
    _hold: Box<dyn Send>,
}

#[async_trait::async_trait]
impl ShardSession for Session {
    async fn serve(self: Box<Self>, stream: rtdb_net::NetStream) {
        if let Err(error) = serve_connection(self.endpoint, self.role, stream).await {
            tracing::debug!(%error, "A shard peer connection ended");
        }
    }
}

/// The Mark-only peer surface of a node without the placed shard front.
pub(crate) struct IdleOwnerFront(pub(crate) AgentWake);

#[async_trait::async_trait]
impl ShardPorts for IdleOwnerFront {
    async fn admit(&self, peer: &Certified, db_id: DatabaseId, shard: Option<u32>) -> Result<Box<dyn ShardSession>> {
        if shard.is_none() && let Some(seat) = self.0.idle_seat(db_id, peer.scope.pool()) {
            return Ok(Box::new(IdleOwnerSession(seat)));
        }
        Err(no_home())
    }
}

struct IdleOwnerSession(Arc<rtdb_cell::seat::Seat>);

#[async_trait::async_trait]
impl ShardSession for IdleOwnerSession {
    async fn serve(self: Box<Self>, stream: rtdb_net::NetStream) {
        let seat = self.0;
        if let Err(error) = rtdb_shard_api::service::serve_idle_owner_time(move |through| {
            let seat = Arc::clone(&seat);
            async move { seat.advance_idle_owner_time(rtdb_value::coord::Version(0), through).await }
        }, stream).await {
            tracing::debug!(%error, "A single-log owner reader's connection ended");
        }
    }
}

#[async_trait::async_trait]
impl ShardPorts for ShardFront {
    async fn admit(&self, peer: &Certified, db_id: DatabaseId, shard: Option<u32>) -> Result<Box<dyn ShardSession>> {
        if shard.is_none() && self.endpoint(db_id).is_none()
            && let Some(seat) = self.wake.get().and_then(|wake| wake.idle_seat(db_id, peer.scope.pool()))
        {
            return Ok(Box::new(IdleOwnerSession(seat)));
        }
        let (endpoint, hold) = self.endpoint_or_wake(db_id).await?;
        let role = caller_role(peer, shard, &endpoint)?;
        if let CallerRole::Shard(shard) = role
            && !endpoint.owner_pool(shard).await?.is_some_and(|pool| pool.name.as_str() == peer.scope.pool())
        {
            return Err(Anomaly::from_code(SHARD_FRONT_FORBIDDEN, "The certified pool does not hold the shard's installed writer"));
        }
        Ok(Box::new(Session { endpoint, role, _hold: hold }))
    }
}

/// The dial of a shard writer's node, or a follower, to the node that holds the home of `db_id`: one connection of the
/// node's peer front, opened with `rtdb-shard/1` and the node's certificate. The home must certify the routed pool.
pub struct PeerDial {
    dialer: Dialer,
    addr: String,
    pool: Pool,
    db_id: DatabaseId,
    /// The shard whose writer this node runs; `None` for a follower.
    shard: Option<ShardId>,
}

impl PeerDial {
    pub fn new(dialer: Dialer, addr: String, pool: Pool, db_id: DatabaseId, shard: Option<ShardId>) -> Self { Self { dialer, addr, pool, db_id, shard } }
}

#[async_trait::async_trait]
impl Dial for PeerDial {
    async fn dial(&self) -> io::Result<Box<dyn Duplex>> {
        let stream = self.dialer.open_shard(&self.addr, &self.pool, self.db_id, self.shard.map(|shard| shard.0)).await
            .map_err(io::Error::other)?;
        Ok(Box::new(stream))
    }
}

/// A shard writer's dial to the home of its database, re-resolved at every dial: home moves, and a dial asks the node that
/// writes the database now, never one that would wake it (a parked home wakes through the front on the first dial that
/// reaches a node, [`ShardWake`]).
struct RoutedDial {
    route: Arc<rtdb_cell::pool_reads::HomeRoute>,
    dialer: Dialer,
    db_id: DatabaseId,
    shard: ShardId,
}

#[async_trait::async_trait]
impl Dial for RoutedDial {
    async fn dial(&self) -> io::Result<Box<dyn Duplex>> {
        let (pool, addr) = self.route.addr_of(self.db_id).await.map_err(|error| io::Error::other(error.to_string()))?
            .ok_or_else(|| io::Error::other("No node advertises the home of the database"))?;
        PeerDial::new(self.dialer.clone(), addr, pool, self.db_id, Some(self.shard)).dial().await
    }
}

/// How many times a lost call to home is repeated, with its key, before it is the caller's error.
const HOME_ATTEMPTS: usize = 5;

/// The dials of this node's shard writers to the homes of their databases ([`HomeDial`]).
pub(crate) struct PeerHome {
    route: Arc<rtdb_cell::pool_reads::HomeRoute>,
    dialer: Dialer,
}

impl PeerHome {
    pub(crate) fn new(route: Arc<rtdb_cell::pool_reads::HomeRoute>, dialer: Dialer) -> Self { Self { route, dialer } }
}

impl HomeDial for PeerHome {
    fn home_of(&self, database: uuid::Uuid, shard: ShardId) -> Arc<dyn HomeSide> {
        let dial = RoutedDial { route: Arc::clone(&self.route), dialer: self.dialer.clone(), db_id: DatabaseId::from_uuid(database), shard };
        remote_home(Arc::new(dial), HOME_ATTEMPTS)
    }
}

/// A read follower's dial to the home of one database, re-resolved at every dial by the member that writes it now: one connection
/// of the follower's peer front with its own certificate, a follower's or a member's, which names no shard ([`PeerDial`]).
struct FollowerDial {
    route: Arc<rtdb_cell::pool_reads::HomeRoute>,
    dialer: Dialer,
    db_id: DatabaseId,
}

#[async_trait::async_trait]
impl Dial for FollowerDial {
    async fn dial(&self) -> io::Result<Box<dyn Duplex>> {
        let (pool, addr) = self.route.addr_of(self.db_id).await.map_err(|error| io::Error::other(error.to_string()))?
            .ok_or_else(|| io::Error::other("No node advertises the home of the database"))?;
        PeerDial::new(self.dialer.clone(), addr, pool, self.db_id, None).dial().await
    }
}

/// The ports to home of this read follower's followed databases (SHARD-v2 ix-interface 2): one [`RemoteShardPort`] per followed
/// database, since the followed handle is shared by its reads, and nothing dialed until a read takes a lease.
pub(crate) struct FollowerPorts {
    route: Arc<rtdb_cell::pool_reads::HomeRoute>,
    dialer: Dialer,
}

impl FollowerPorts {
    pub(crate) fn new(route: Arc<rtdb_cell::pool_reads::HomeRoute>, dialer: Dialer) -> Self { Self { route, dialer } }

    fn home_of(&self, database: DatabaseId) -> Arc<dyn HomeSide> {
        let dial = FollowerDial { route: Arc::clone(&self.route), dialer: self.dialer.clone(), db_id: database };
        remote_home(Arc::new(dial), HOME_ATTEMPTS)
    }
}

#[async_trait::async_trait]
impl rtdb_cell::head_access::IdleBeacon for FollowerPorts {
    async fn request(&self, database: DatabaseId, through: Version) -> Result<Version> {
        self.home_of(database).mark(through, None).await
    }
}

impl rtdb_shard::OwnerFeedPorts for FollowerPorts {
    fn port_of(&self, database: DatabaseId) -> Arc<dyn ShardPort> {
        Arc::new(RemoteShardPort::new(self.home_of(database)))
    }
}

impl rtdb_cell::pool_reads::FollowerHome for FollowerPorts {
    fn port_of(&self, database: DatabaseId) -> Arc<dyn ShardPort> {
        rtdb_shard::OwnerFeedPorts::port_of(self, database)
    }
}


#[cfg(test)]
mod tests {
    use rtdb_fold_persisted::history::DbHead;
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_value::coord::WriterEpoch;
    use rtdb_shard::{MemoryShardDatabases, ShardDatabases, in_memory_home, prepare_own};

    use super::*;

    /// Home of a database whose shard 1 owns the quarter from `0x40`, with its own database named in a `Stream`.
    async fn endpoint() -> (HomeEndpoint, uuid::Uuid, Arc<dyn ShardDatabases>) {
        let (home, _log) = in_memory_home(WriterEpoch(1), DbHead::genesis([1; 16]));
        let databases = Arc::new(MemoryShardDatabases::new());
        home.place_seated(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1, "a".to_owned()).await.unwrap();
        let database = prepare_own(&home, ShardId(1), &*(Arc::clone(&databases) as Arc<dyn ShardDatabases>), uuid::Uuid::from_u128(7), 16).await.unwrap();
        let databases: Arc<dyn ShardDatabases> = databases;
        (HomeEndpoint::new(home, Arc::clone(&databases)), database, databases)
    }

    #[tokio::test]
    async fn a_follower_is_a_follower_and_only_a_member_names_a_shard() {
        let (endpoint, ..) = endpoint().await;
        assert_eq!(role_of(PoolRole::Follower, "a", None, &endpoint).unwrap(), CallerRole::Follower);
        assert!(role_of(PoolRole::Follower, "a", Some(1), &endpoint).is_err(), "a follower is never a shard's writer");
        assert_eq!(role_of(PoolRole::Member, "z", None, &endpoint).unwrap(), CallerRole::Follower, "an unseated member is a follower, whatever its node");
        assert!(role_of(PoolRole::Member, "a", Some(0), &endpoint).is_err(), "home is not remote");
        assert!(role_of(PoolRole::Member, "a", Some(9), &endpoint).is_err(), "an unplaced shard has no writer");
    }

    /// A member that names no shard is never a shard's writer, even at the node placement seats for a shard: only a claim
    /// that placement corroborates is `Shard(id)`.
    #[tokio::test]
    async fn an_unseated_member_never_holds_a_shard_role() {
        let (endpoint, ..) = endpoint().await;
        for node in ["a", "b", "z"] {
            assert_eq!(role_of(PoolRole::Member, node, None, &endpoint).unwrap(), CallerRole::Follower);
        }
        assert!(role_of(PoolRole::Member, "b", Some(1), &endpoint).is_err(), "claiming a shard the node does not hold is still refused");
    }

    #[tokio::test]
    async fn a_member_is_the_writer_of_a_shard_only_where_placement_seats_it() {
        let (endpoint, ..) = endpoint().await;
        assert_eq!(role_of(PoolRole::Member, "a", Some(1), &endpoint).unwrap(), CallerRole::Shard(ShardId(1)));
        assert!(role_of(PoolRole::Member, "b", Some(1), &endpoint).is_err(), "a node placement does not seat is refused");
        assert!(role_of(PoolRole::Member, "z", Some(1), &endpoint).is_err(), "a node outside the pool is refused");
    }

    #[tokio::test]
    async fn a_failover_moves_the_seat_and_the_old_seat_is_refused() {
        let (endpoint, database, databases) = endpoint().await;
        rtdb_shard::fail_over_remote(endpoint.home(), databases.as_ref(), database, ShardId(1), 1,
            &["b".to_owned()], "a", None).await.unwrap();
        assert_eq!(role_of(PoolRole::Member, "b", Some(1), &endpoint).unwrap(), CallerRole::Shard(ShardId(1)),
            "the failover's Place seats the successor's node");
        assert!(role_of(PoolRole::Member, "a", Some(1), &endpoint).is_err(), "the dead seat's node is no longer the shard's writer");
    }

    #[tokio::test]
    async fn a_shard_placed_with_no_seat_has_no_member_writer() {
        let (home, _log) = in_memory_home(WriterEpoch(1), DbHead::genesis([1; 16]));
        let databases = Arc::new(MemoryShardDatabases::new());
        home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1).await.unwrap();
        prepare_own(&home, ShardId(1), &*(Arc::clone(&databases) as Arc<dyn ShardDatabases>), uuid::Uuid::from_u128(7), 16).await.unwrap();
        let endpoint = HomeEndpoint::new(home, databases as Arc<dyn ShardDatabases>);
        assert!(role_of(PoolRole::Member, "a", Some(1), &endpoint).is_err(), "a shard that runs in home's process is seated on no node");
    }

    #[tokio::test]
    async fn a_node_holding_no_home_of_a_database_admits_no_shard_peer() {
        let front = ShardFront::new();
        assert!(front.endpoint(DatabaseId::from_log_number(1)).is_none(), "nothing is served until a database of shards opens");
        assert!(front.endpoint_or_wake(DatabaseId::from_log_number(1)).await.is_err(), "a node with no wake path opens nothing on a request");
    }

    #[tokio::test]
    async fn the_writer_opens_the_front_and_its_drop_closes_it() {
        let front = ShardFront::new();
        let (endpoint, database, _) = endpoint().await;
        let db_id = DatabaseId::from_uuid(database);
        ShardServing::open(&front, database, Arc::new(endpoint));
        assert!(front.serves(db_id), "the writer's wake serves the database");
        ShardServing::close(&front, database);
        assert!(!front.serves(db_id), "a park or a drop stops serving it");
    }

    /// The node's wake path: waking the database makes its writer open the front, as the writer's wake does.
    struct WakesIntoFront {
        front: std::sync::Weak<ShardFront>,
        parked: Mutex<Option<HomeEndpoint>>,
        wakes: std::sync::atomic::AtomicUsize,
        use_token: Arc<()>,
    }

    #[async_trait::async_trait]
    impl ShardWake for WakesIntoFront {
        fn idle_seat(&self, _: DatabaseId, _: &str) -> Option<Arc<rtdb_cell::seat::Seat>> { None }

        async fn hold(&self, db_id: DatabaseId) -> Result<Box<dyn Send>> {
            if let Some(endpoint) = self.parked.lock().unwrap().take() {
                self.wakes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                ShardServing::open(&*self.front.upgrade().unwrap(), db_id.uuid(), Arc::new(endpoint));
            }
            Ok(Box::new(Arc::clone(&self.use_token)))
        }
    }

    #[tokio::test]
    async fn a_parked_homes_front_opens_through_the_wake_on_the_first_dial() {
        let front = Arc::new(ShardFront::new());
        let (endpoint, database, _) = endpoint().await;
        let db_id = DatabaseId::from_uuid(database);
        let wake = Arc::new(WakesIntoFront {
            front: Arc::downgrade(&front),
            parked: Mutex::new(Some(endpoint)),
            wakes: Default::default(),
            use_token: Arc::new(()),
        });
        front.attach_wake(wake.clone());
        let peer = Certified {
            node: rtdb_value::names::NodeId::new(uuid::Uuid::from_u128(1)).unwrap(),
            scope: rtdb_identity::PoolAddress::new("cell-a", "pool-a").unwrap(),
            role: PoolRole::Follower,
            not_after: std::time::SystemTime::UNIX_EPOCH,
            key: [0; 32],
        };
        assert!(!front.serves(db_id));
        let first = front.admit(&peer, db_id, None).await.unwrap();
        let second = front.admit(&peer, db_id, None).await.unwrap();
        assert_eq!(wake.wakes.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(Arc::strong_count(&wake.use_token), 3);
        drop(first);
        drop(second);
        assert_eq!(Arc::strong_count(&wake.use_token), 1);
        ShardServing::close(&*front, database);
        let Err(error) = front.admit(&peer, db_id, None).await else { panic!("no writer opened the home") };
        assert_eq!(error.code.name, SHARD_FRONT_NO_HOME.name);
        assert_eq!(Arc::strong_count(&wake.use_token), 1);
    }
}

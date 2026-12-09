//! The node's shard peer front (SHARD-v2 R4): a node that holds the home of a database of more than one shard serves
//! `rtdb.shard.v1.ShardPort` to the shard writers and followers of that database that run on other nodes of its pool, and
//! a node that runs a shard writer or a follower dials it.
//!
//! There is no listener of its own: a shard peer's connection is one of the node's peer front ([`Request::ShardPort`]
//! dispatched by `rtdb_edge::relay`), already mutually authenticated. This module decides who the caller is:
//!
//! - the role comes only from the verified certificate ([`Certified::role`]): a [`PoolRole::Follower`] is a
//!   [`CallerRole::Follower`] and a [`PoolRole::Member`] may be the writer of one shard;
//! - the shard a member claims is checked against home's placement alone: it must be placed in a database of its own,
//!   and placement must seat this node's writer of it ([`ShardPlacement::is_seated`]): the `Place` that gave the shard its
//!   ranges, or the failover's `Place` after it, recorded the node in the same record. A claim that fails is refused
//!   `FORBIDDEN`;
//! - the pool is checked before this ([`rtdb_cell::peer::admits`]), and the node's `admits_pool_node` for members.
//!
//! A node of a database of one shard holds no [`HomeEndpoint`] ([`WriterHandle::shard_endpoint`] answers `None`), so it
//! registers none here, and a request for it is refused: N = 1 listens on nothing and builds no endpoint.

use std::{collections::BTreeMap, io, sync::{Arc, Mutex}};

use rtdb_cell::peer::{Answer, Dialer, Request, Transport};
use rtdb_edge::relay::{ShardPorts, ShardSession};
use rtdb_format::log_record::shard::ShardId;
use rtdb_identity::{Certified, PoolRole};
use rtdb_shard_api::{CallerRole, Dial, Duplex, serve_connection};
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}};
use rtdb_writer::{WriterHandle, shard::HomeEndpoint};

use crate::errors::{SHARD_FRONT_FORBIDDEN, SHARD_FRONT_NO_HOME};

/// The shard peer front of one node: the endpoints of the databases whose home it holds.
pub struct ShardFront {
    endpoints: Mutex<BTreeMap<DatabaseId, Arc<HomeEndpoint>>>,
}

impl ShardFront {
    pub fn new() -> Self { Self { endpoints: Mutex::new(BTreeMap::new()) } }

    /// Serves `db_id`'s home to its shard peers if its writer runs more than one shard: asks the writer for its endpoint,
    /// which a database of one shard does not build. Answers whether the database is served.
    pub async fn open(&self, db_id: DatabaseId, writer: &WriterHandle) -> Result<bool> {
        let Some(endpoint) = writer.shard_endpoint().await? else { return Ok(false) };
        self.endpoints.lock().unwrap_or_else(|error| error.into_inner()).insert(db_id, endpoint);
        Ok(true)
    }

    /// Stops serving `db_id`'s home: the node no longer holds it.
    pub fn close(&self, db_id: DatabaseId) { self.endpoints.lock().unwrap_or_else(|error| error.into_inner()).remove(&db_id); }

    fn endpoint(&self, db_id: DatabaseId) -> Option<Arc<HomeEndpoint>> {
        self.endpoints.lock().unwrap_or_else(|error| error.into_inner()).get(&db_id).cloned()
    }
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
        (PoolRole::Member, None) => Err(forbidden("A member names the shard whose writer it runs")),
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
}

#[async_trait::async_trait]
impl ShardSession for Session {
    async fn serve(self: Box<Self>, stream: Box<dyn Transport>) {
        if let Err(error) = serve_connection(self.endpoint, self.role, stream).await {
            tracing::debug!(%error, "A shard peer connection ended");
        }
    }
}

#[async_trait::async_trait]
impl ShardPorts for ShardFront {
    async fn admit(&self, peer: &Certified, db_id: DatabaseId, shard: Option<u32>) -> Result<Box<dyn ShardSession>> {
        let endpoint = self.endpoint(db_id)
            .ok_or_else(|| Anomaly::from_code(SHARD_FRONT_NO_HOME, "This node holds no home of a database of more than one shard".to_owned()))?;
        let role = caller_role(peer, shard, &endpoint)?;
        Ok(Box::new(Session { endpoint, role }))
    }
}

/// The dial of a shard writer's node, or a follower, to the node that holds the home of `db_id`: one connection of the
/// node's peer front, opened with [`Request::ShardPort`] and the node's certificate. The home it reaches must be a member
/// of the caller's own pool.
pub struct PeerDial {
    dialer: Dialer,
    addr: String,
    db_id: DatabaseId,
    /// The shard whose writer this node runs; `None` for a follower.
    shard: Option<ShardId>,
}

impl PeerDial {
    pub fn new(dialer: Dialer, addr: String, db_id: DatabaseId, shard: Option<ShardId>) -> Self { Self { dialer, addr, db_id, shard } }
}

#[async_trait::async_trait]
impl Dial for PeerDial {
    async fn dial(&self) -> io::Result<Box<dyn Duplex>> {
        let request = Request::ShardPort { db_id: self.db_id, shard: self.shard.map(|shard| shard.0) };
        let (answer, stream, home) = self.dialer.request(&self.addr, &request).await.map_err(|error| io::Error::other(error.to_string()))?;
        if answer != Answer::ShardPortReady || home.role != PoolRole::Member || !home.scope.same_pool(&self.dialer.identity().scope()) {
            return Err(io::Error::other("The node did not admit this peer to the home of the database"));
        }
        Ok(Box::new(stream))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_fold_persisted::history::DbHead;
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_value::coord::WriterEpoch;
    use rtdb_writer::shard::{MemoryShardDatabases, ShardDatabases, in_memory_home, prepare_own};

    use super::*;

    /// Home of a database whose shard 1 owns the quarter from `0x40`, with its own database named in a `Stream`.
    async fn endpoint() -> (HomeEndpoint, uuid::Uuid) {
        let (home, _log) = in_memory_home(WriterEpoch(1), DbHead::genesis([1; 16]));
        let databases = Arc::new(MemoryShardDatabases::new());
        let database = uuid::Uuid::from_u128(7);
        home.place_seated(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1, "a".to_owned()).await.unwrap();
        prepare_own(&home, ShardId(1), &*(Arc::clone(&databases) as Arc<dyn ShardDatabases>), database).await.unwrap();
        (HomeEndpoint::new(home, databases as Arc<dyn ShardDatabases>), database)
    }

    #[tokio::test]
    async fn a_follower_is_a_follower_and_only_a_member_names_a_shard() {
        let (endpoint, _) = endpoint().await;
        assert_eq!(role_of(PoolRole::Follower, "a", None, &endpoint).unwrap(), CallerRole::Follower);
        assert!(role_of(PoolRole::Follower, "a", Some(1), &endpoint).is_err(), "a follower is never a shard's writer");
        assert!(role_of(PoolRole::Member, "a", None, &endpoint).is_err(), "a member names its shard");
        assert!(role_of(PoolRole::Member, "a", Some(0), &endpoint).is_err(), "home is not remote");
        assert!(role_of(PoolRole::Member, "a", Some(9), &endpoint).is_err(), "an unplaced shard has no writer");
    }

    #[tokio::test]
    async fn a_member_is_the_writer_of_a_shard_only_where_placement_seats_it() {
        let (endpoint, _) = endpoint().await;
        assert_eq!(role_of(PoolRole::Member, "a", Some(1), &endpoint).unwrap(), CallerRole::Shard(ShardId(1)));
        assert!(role_of(PoolRole::Member, "b", Some(1), &endpoint).is_err(), "a node placement does not seat is refused");
        assert!(role_of(PoolRole::Member, "z", Some(1), &endpoint).is_err(), "a node outside the pool is refused");
    }

    #[tokio::test]
    async fn a_failover_moves_the_seat_and_the_old_seat_is_refused() {
        let (endpoint, _) = endpoint().await;
        endpoint.home().fence(ShardId(1), Some("b".to_owned())).await.unwrap();
        assert_eq!(role_of(PoolRole::Member, "b", Some(1), &endpoint).unwrap(), CallerRole::Shard(ShardId(1)),
            "the failover's Place seats the successor's node");
        assert!(role_of(PoolRole::Member, "a", Some(1), &endpoint).is_err(), "the dead seat's node is no longer the shard's writer");
    }

    #[tokio::test]
    async fn a_shard_placed_with_no_seat_has_no_member_writer() {
        let (home, _log) = in_memory_home(WriterEpoch(1), DbHead::genesis([1; 16]));
        let databases = Arc::new(MemoryShardDatabases::new());
        home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ShardId(1), 1).await.unwrap();
        prepare_own(&home, ShardId(1), &*(Arc::clone(&databases) as Arc<dyn ShardDatabases>), uuid::Uuid::from_u128(7)).await.unwrap();
        let endpoint = HomeEndpoint::new(home, databases as Arc<dyn ShardDatabases>);
        assert!(role_of(PoolRole::Member, "a", Some(1), &endpoint).is_err(), "a shard that runs in home's process is seated on no node");
    }

    #[tokio::test]
    async fn a_node_holding_no_home_of_a_database_admits_no_shard_peer() {
        let front = ShardFront::new();
        assert!(front.endpoint(DatabaseId::from_log_number(1)).is_none(), "nothing is served until a database of shards opens");
    }
}

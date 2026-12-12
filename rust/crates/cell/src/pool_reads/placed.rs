//! Home registration and attachment for readers of physical owners.

use std::sync::Arc;

use rtdb_database::DatabaseHandle;
use rtdb_value::{coord::DatabaseId, error::Result};

/// How a read follower reaches the home of a database (SHARD-v2 ix-interface 2): the port a followed handle of a database with
/// shards seated on other nodes holds its cut by a read lease through ([`attach_home_port`]).
pub trait FollowerHome: Send + Sync {
    /// The port to the home of `database`, dialed lazily and re-resolved at each dial, since home moves.
    fn port_of(&self, database: DatabaseId) -> Arc<dyn rtdb_shard::ShardPort>;
}

/// The Home operations a placed owner feed can request after admission.
pub struct OwnerFeedHome(Arc<dyn FollowerHome>);

/// Holds Home's backstop lease for the lifetime of an owner feed.
pub struct OwnerFeedRegistration {
    _registration: rtdb_shard::HomeRegistration,
}

impl OwnerFeedHome {
    pub fn new(home: Arc<dyn FollowerHome>) -> Self { Self(home) }

    pub async fn register(&self, database: DatabaseId) -> Result<OwnerFeedRegistration> {
        let registration = rtdb_shard::HomeRegistration::open(self.0.port_of(database)).await?;
        Ok(OwnerFeedRegistration { _registration: registration })
    }

    pub async fn request_mark(&self, database: DatabaseId, through: rtdb_value::coord::Version, principal: [u8; 32]) -> Result<()> {
        self.0.port_of(database).mark(through, Some(principal)).await.map(|_| ())
    }
}

/// Gives `followed` the port to home of a read follower, when it is opened: the handle is shared by every read of the database
/// ([`crate::followers::Followers`]), so the port is one per database and dials only when a read first takes a lease. A database whose placement
/// places no shard (N = 1), and a process with no `home`, get none and read as before ([`ensure_home_port`] gives it later).
pub async fn attach_home_port(
    followed: DatabaseHandle, db_id: DatabaseId, home: Option<&Arc<dyn FollowerHome>>,
) -> Result<DatabaseHandle> {
    ensure_home_port(&followed, db_id, home);
    Ok(followed)
}

/// Level-triggered: whenever the placement `followed` has applied places a shard and it holds no port to home, it gets one, so a
/// handle opened at N = 1 gains its port after a split without being reopened. Idempotent: one port per database, and an attach
/// that races another (a concurrent read, the open) is a no-op ([`DatabaseHandle::attach_home_port`]). Whether this call attached
/// it. A replica that cannot answer its head attaches nothing; the next call asks again.
pub fn ensure_home_port(followed: &DatabaseHandle, db_id: DatabaseId, home: Option<&Arc<dyn FollowerHome>>) -> bool {
    let Some(home) = home else { return false };
    if !followed.follows() || followed.home_port().is_some() { return false; }
    let Ok(head) = followed.follower_head() else { return false };
    if !head.shard_placement().has_placed_owners() { return false; }
    followed.attach_home_port(home.port_of(db_id))
}

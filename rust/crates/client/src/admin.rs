//! The life of the databases of a cell, for the account that administers them.
//!
//! [`AdminClient`] speaks `rtdb.admin.v1`. Every order names its database by its id, and the router of the cell finds the pool.
//! An order can be sent again as it was, and then gets the same answer, so a lost answer is asked for once more here.
//! Region failover and grant root management use the operator listener.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admin_step;
mod custody;
mod messages;
pub use custody::{
    BirthReceipt, CreateOutcome, ForkOutcome, ForkReceipt, FreezeOutcome, FrozenWriter, TerminalEvidence, VerifiedLineage,
};
pub use rtdb_client_api::evidence::EvidenceSettlement;
pub use rtdb_storage_encoding::coord::WriterEpoch;
pub use messages::DatabaseStatus;

use std::{future::Future, sync::Arc, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use rtdb_client_api::schema::SchemaHost;
use rtdb_domain::names::CellName;
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Version};
use rtdb_value::{error::Anomaly, timestamp::Timestamp};
use rtdb_wire::{admin::v1 as proto, grpc::database::target_database};
use tonic::{Request, Response, Status, metadata::AsciiMetadataValue};

use crate::{TrustBundle, DatabaseSession, EvidenceVerifier, answers::{self, invalid}, connections::{AdminCalls, Connections}};

/// The account under which the orders are given.
///
/// An account that the certificate of the connection proves needs no login. A capability administers no database.
#[derive(Clone)]
pub struct Login(AsciiMetadataValue);

impl std::fmt::Debug for Login {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("Login(..)") }
}

impl Login {
    pub(crate) fn admit<M>(&self, request: &mut Request<M>) {
        request.metadata_mut().insert("authorization", self.0.clone());
    }

    pub fn password(user: &str, secret: &str) -> Result<Self, Anomaly> {
        if !admin_step::account_fits(user.is_empty(), user.contains(':')) {
            return Err(invalid("The name of an account is not empty and has no colon"));
        }
        let mut value = AsciiMetadataValue::try_from(format!("Basic {}", STANDARD.encode(format!("{user}:{secret}"))))
            .map_err(|_| invalid("The login cannot be sent"))?;
        value.set_sensitive(true);
        Ok(Self(value))
    }
}

pub struct AdminConfig {
    /// `None` for an account that the certificate of the connection proves.
    pub login: Option<Login>,
    /// How long one send may take.
    pub patience: Duration,
}

/// Names one order of one account. The same order under the same key gets the first answer, for about a day after its time.
///
/// Write it down before the order is given: whoever finds the order undecided gives it again under this key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrderKey(Vec<u8>);

impl OrderKey {
    const SHORTEST: usize = 16;
    const LONGEST: usize = 64;

    /// The key begins with its time. RTDB forgets it by that time, so a key made long before its first use may be refused.
    pub fn new(made_at: Timestamp, drawn: [u8; 16]) -> Result<Self, Anomaly> {
        let millis = admin_step::key_millis(made_at.0).ok_or_else(|| invalid("A key is made after 1970"))?;
        Ok(Self([&millis.to_be_bytes()[..], &drawn].concat()))
    }

    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self, Anomaly> {
        if !admin_step::key_fits(bytes.len(), Self::SHORTEST, Self::LONGEST) {
            return Err(invalid("A key has 16 to 64 bytes"));
        }
        if !admin_step::key_dated(bytes.first_chunk::<8>().map(|issued| i64::from_be_bytes(*issued))) {
            return Err(invalid("A key begins with a positive millisecond timestamp after 1970"));
        }
        Ok(Self(bytes))
    }

    pub fn as_bytes(&self) -> &[u8] { &self.0 }
}

/// A version of a database that the order names elsewhere.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Standing {
    pub version: Version,
    /// Absent where nothing up to the version has a time.
    pub time: Option<Timestamp>,
}

/// Keep the suspension token unchanged for ResumeDatabase.
#[derive(Clone, Eq, PartialEq)]
pub struct Suspension {
    database: DatabaseId,
    key: OrderKey,
    fence: Standing,
    token: Vec<u8>,
}

/// The lifecycle state reported by the database's administrator.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DatabaseHead {
    pub state: DatabaseStatus,
    /// Compare this revision in DeleteDatabase.
    pub head_version: u64,
}

impl Suspension {
    pub fn database(&self) -> DatabaseId { self.database }
    pub fn key(&self) -> &OrderKey { &self.key }
    pub fn fence(&self) -> Standing { self.fence }
}

impl std::fmt::Debug for Suspension {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("Suspension").field("database", &self.database).field("key", &self.key).field("fence", &self.fence).finish()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CreateDatabase {
    pub name: String,
    /// The id under which the database is born. The caller chooses it, so that a lost answer leaves no second database.
    pub database: DatabaseId,
    /// Signed into the birth of the database. RTDB gives it no meaning.
    pub statement: [u8; 32],
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForkDatabase {
    pub key: OrderKey,
    pub parent: DatabaseId,
    /// The last version of the parent that the child takes over.
    pub at: Version,
    pub name: String,
    /// The id of the child, which no database had before.
    pub child: DatabaseId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SuspendDatabase {
    pub key: OrderKey,
    pub database: DatabaseId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResumeDatabase {
    pub key: OrderKey,
    pub suspension: Suspension,
    /// The fence, or the later head that an erase left. The order is refused at another head.
    pub expected_head: Standing,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Resumed {
    pub database_id: DatabaseId,
    pub head: Standing,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RestoreDatabase {
    pub key: OrderKey,
    pub database: DatabaseId,
    pub to: Standing,
    /// The head that the caller judged. A database that committed since is left as it is. `None` undoes every later commit.
    pub expected_head: Option<Standing>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Restored {
    pub database_id: DatabaseId,
    /// `None` for a restore to the head, which undoes nothing.
    pub rewind: Option<Rewind>,
}

/// What a restore undid. Feeds that cross it are told of it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Rewind {
    /// The last version that is visible afterwards.
    pub through: Standing,
    /// The version of the record of the restore.
    pub at: Version,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeleteDatabase {
    pub database_id: DatabaseId,
    /// The head register revision to compare before sealing the database.
    pub expected_version: u64,
}

/// Opaque receipt of the terminal decision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ErasureProof(pub(crate) Vec<u8>);

impl ErasureProof {
    pub fn as_bytes(&self) -> &[u8] { &self.0 }
}

pub use crate::evidence::FailoverRegion;

/// The latest verified recovery point for the requested source database.
#[derive(Clone, Eq, PartialEq)]
pub struct RegionCut {
    source: DatabaseId,
    digest: [u8; 32],
    version: Version,
}

/// A replacement whose signed birth agrees with the observed recovery point.
#[derive(Clone, Eq, PartialEq)]
pub struct FailoverOutcome(Cut);

impl FailoverOutcome {
    pub fn inherited_cut(&self) -> Cut { self.0 }
}

/// Gives the orders of one account to one cell.
pub struct AdminClient {
    pub(crate) connections: Arc<Connections>,
    config: AdminConfig,
}

impl AdminClient {
    pub fn new(connections: Arc<Connections>, config: AdminConfig) -> Self { Self { connections, config } }

    pub async fn database_status(&self, database: DatabaseId) -> Result<DatabaseHead, Anomaly> {
        messages::status(database, self.database_status_reply(database).await?)
    }

    async fn database_status_reply(&self, database: DatabaseId) -> Result<proto::DatabaseStatus, Anomaly> {
        let session = DatabaseSession::new(database);
        self.ordered(&session, || {
            let request = addressed(&session, proto::DatabaseStatusRequest { database_id: database.0.to_vec() });
            self.send(request, |mut client, request| async move { client.database_status(request).await })
        }).await
    }

    /// Makes a database under this name and id, or finds the one that was made so before.
    pub async fn create_database(&self, order: &CreateDatabase) -> Result<DatabaseId, Anomaly> {
        messages::named(order.database, &order.name, self.create_database_reply(order).await?)
    }

    async fn create_database_reply(&self, order: &CreateDatabase) -> Result<proto::NamedDatabase, Anomaly> {
        let message = messages::create(order);
        let session = DatabaseSession::new(order.database);
        self.ordered(&session, || {
            let request = Request::new(message.clone());
            self.send(request, |mut client, request| async move { client.create_database(request).await })
        }).await
    }

    /// Branches a database at one of its versions. The parent goes on unchanged.
    pub async fn fork_database(&self, order: &ForkDatabase) -> Result<DatabaseId, Anomaly> {
        messages::named(order.child, &order.name, self.fork_database_reply(order).await?)
    }

    async fn fork_database_reply(&self, order: &ForkDatabase) -> Result<proto::NamedDatabase, Anomaly> {
        let message = messages::fork(order);
        let session = DatabaseSession::new(order.parent);
        self.ordered(&session, || {
            let request = addressed(&session, message.clone());
            self.send(request, |mut client, request| async move { client.fork_database(request).await })
        }).await
    }

    /// Stops every commit but an erase. Reads go on.
    pub async fn suspend_database(&self, order: &SuspendDatabase) -> Result<Suspension, Anomaly> {
        messages::suspended(order, self.suspend_database_reply(order, None).await?)
    }

    async fn suspend_database_reply(&self, order: &SuspendDatabase, writer_epoch: Option<u64>) -> Result<proto::Suspension, Anomaly> {
        let message = messages::suspend(order, writer_epoch);
        let session = DatabaseSession::new(order.database);
        self.ordered(&session, || {
            let request = addressed(&session, message.clone());
            self.send(request, |mut client, request| async move { client.suspend_database(request).await })
        }).await
    }

    /// Lifts exactly this suspension, and lets a new writer go on from the head.
    pub async fn resume_database(&self, order: &ResumeDatabase) -> Result<Resumed, Anomaly> {
        let message = messages::resume(order);
        let session = DatabaseSession::new(order.suspension.database);
        let told = self.ordered(&session, || {
            let request = addressed(&session, message.clone());
            self.send(request, |mut client, request| async move { client.resume_database(request).await })
        }).await?;
        messages::resumed(order.suspension.database, told)
    }

    /// Takes a database that serves back to one of its versions. It keeps its id and its name, and serves again afterwards.
    ///
    /// The order stops the writer and starts it again by itself. After an error that leaves it open the database can stand still
    /// until the same order is given again.
    pub async fn restore_database(&self, order: &RestoreDatabase) -> Result<Restored, Anomaly> {
        let message = messages::restore(order);
        let session = DatabaseSession::new(order.database);
        let told = self.ordered(&session, || {
            let request = addressed(&session, message.clone());
            self.send(request, |mut client, request| async move { client.restore_database(request).await })
        }).await?;
        messages::restored(order, told)
    }

    /// Ends exactly one database at the expected head revision.
    pub async fn delete_database(&self, order: &DeleteDatabase) -> Result<ErasureProof, Anomaly> {
        let message = messages::delete(order);
        let session = DatabaseSession::new(order.database_id);
        let told = self.ordered(&session, || {
            let request = addressed(&session, message.clone());
            self.send(request, |mut client, request| async move { client.delete_database(request).await })
        }).await?;
        messages::deleted(order, told)
    }

    /// Read the point that the surviving cell could restore, without fencing the lost cell.
    pub async fn read_region_cut(&self, order: &FailoverRegion, trust: &TrustBundle) -> Result<RegionCut, Anomaly> {
        if !trust.names_control() { return Err(invalid("The bundle cannot verify regional recovery")); }
        let session = DatabaseSession::new(order.lost);
        let challenge = self.connections.effects.draw()?;
        let read = self.region_order(&session, messages::read_cut(order, challenge)).await?;
        let cut = messages::certified_cut(order, read)?;
        let (digest, version) = EvidenceVerifier::new(trust.clone()).region_cut(order, &cut, &challenge)?;
        Ok(RegionCut { source: order.lost, digest, version: Version(version) })
    }

    /// Fences the lost cell and restores one database at the newest certified cut.
    /// Connect to the surviving Control operator listener with an operator certificate.
    /// The order can outlive a disconnected call. Repeat it with the same loss and database identities.
    pub async fn failover_region(
        &self, order: &FailoverRegion, replacement: &TrustBundle,
    ) -> Result<FailoverOutcome, Anomaly> {
        let observed = self.read_region_cut(order, replacement).await?;
        let session = DatabaseSession::new(observed.source);
        let reply = self.region_order(&session, messages::failover(order, observed.digest)).await?;
        let certificate = messages::failed_over(order, observed.digest, reply)?;
        let cut = EvidenceVerifier::new(replacement.clone()).restored_cut(order, &certificate, observed.version)?;
        Ok(FailoverOutcome(cut))
    }

    async fn region_order(
        &self, session: &DatabaseSession, message: proto::FailoverRegionRequest,
    ) -> Result<proto::FailoverRegionReply, Anomaly> {
        self.ordered(session, || {
            let mut request = Request::new(message.clone());
            rtdb_wire::grpc::set_timeout(&mut request, self.config.patience);
            let mut client = self.connections.region_admin(self.connections.turn());
            async move { self.in_time(client.failover_region(request)).await }
        }).await
    }

    async fn ordered<T, F>(&self, session: &DatabaseSession, send: impl Fn() -> F) -> Result<T, Anomaly>
    where
        F: Future<Output = Result<T, Anomaly>>,
    {
        session.repeated(&self.connections.effects, self.config.patience, send).await
    }

    async fn send<M, T, F>(&self, mut request: Request<M>, call: impl FnOnce(AdminCalls, Request<M>) -> F) -> Result<T, Anomaly>
    where
        F: Future<Output = Result<Response<T>, Status>>,
    {
        rtdb_wire::grpc::set_timeout(&mut request, self.config.patience);
        self.in_time(call(self.connections.admin(self.connections.turn()), self.signed(request))).await
    }

    fn signed<M>(&self, mut request: Request<M>) -> Request<M> {
        if let Some(login) = &self.config.login { login.admit(&mut request); }
        request
    }

    pub(crate) async fn in_time<T>(&self, call: impl Future<Output = Result<Response<T>, Status>>) -> Result<T, Anomaly> {
        tokio::select! {
            biased;
            answer = call => answer.map(Response::into_inner).map_err(answers::failed),
            () = self.connections.effects.clock.sleep(self.config.patience) => Err(answers::unanswered()),
        }
    }
}

fn addressed<M>(session: &DatabaseSession, message: M) -> Request<M> {
    let mut request = Request::new(message);
    target_database(&mut request, session.target());
    request
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn region_order_retries_a_silent_operator_with_bounded_patience() {
        use crate::{connections::{Effects, Origin}, test_clock::TestClock};
        use rtdb_net::{MemoryNetwork, Network};
        use tokio::time::{Instant, timeout};

        let effects = Effects { clock: Arc::new(TestClock), entropy: rtdb_effects::system::entropy() };
        let network = Arc::new(MemoryNetwork::new(effects.clock.clone()));
        let address: std::net::SocketAddr = "127.0.0.1:7000".parse().unwrap();
        let _silent = network.bind(address.into()).await.unwrap();
        let origin = Origin::loopback(network, address).unwrap();
        let patience = Duration::from_secs(1);
        let admin = AdminClient::new(Arc::new(Connections::new(&origin, effects).unwrap()), AdminConfig { login: None, patience });
        let session = DatabaseSession::new(DatabaseId([7; 16]));
        let start = Instant::now();
        let result = timeout(patience * 5, admin.region_order(&session, Default::default())).await.unwrap();
        let error = result.unwrap_err();
        assert_eq!(error.code, answers::unanswered().code);
        assert!(error.prior_use_unknown());
        assert!(start.elapsed() >= patience * 4);
    }

    #[test]
    fn a_login_is_sent_as_basic_and_never_printed() {
        let login = Login::password("std", "secret:with colon").unwrap();
        assert_eq!(login.0.as_bytes(), format!("Basic {}", STANDARD.encode("std:secret:with colon")).as_bytes());
        assert_eq!(format!("{login:?}"), "Login(..)");
        assert!(login.0.is_sensitive());
        for user in ["", "a:b"] { assert!(Login::password(user, "secret").is_err()); }
    }

    #[test]
    fn a_key_begins_with_its_time_in_milliseconds() {
        let key = OrderKey::new(Timestamp(1_700_000_000_123_456), [5; 16]).unwrap();
        assert_eq!(key.as_bytes()[..8], 1_700_000_000_123u64.to_be_bytes());
        assert_eq!(key.as_bytes()[8..], [5; 16]);
        assert_eq!(OrderKey::from_bytes(key.as_bytes().to_vec()).unwrap(), key);
        assert_eq!(OrderKey::new(Timestamp(1_000), [5; 16]).unwrap().as_bytes()[..8], 1u64.to_be_bytes());
        for bad in [-1_000, -1, 0, 999] {
            assert!(OrderKey::new(Timestamp(bad), [5; 16]).is_err(), "{bad}");
        }
        assert!(OrderKey::from_bytes(vec![0; 24]).is_err());
        let mut negative_time = vec![0x80; 24];
        negative_time[0] = 0xff;
        assert!(OrderKey::from_bytes(negative_time).is_err());
        for (length, fits) in [(15, false), (16, true), (64, true), (65, false)] {
            assert_eq!(OrderKey::from_bytes(vec![1; length]).is_ok(), fits);
        }
    }

    #[test]
    fn an_order_names_its_database_and_the_move_that_was_told() {
        use rtdb_wire::grpc::database::{DatabaseTarget, take_database_target};
        let database = DatabaseId([7; 16]);
        let session = DatabaseSession::new(database);
        let sent = || take_database_target(addressed(&session, ()).metadata_mut()).unwrap().unwrap();
        assert_eq!(sent(), DatabaseTarget { database, told: None });
        session.learn(&Anomaly::moved("home", 9));
        assert_eq!(sent(), DatabaseTarget { database, told: Some(9) });
    }
}

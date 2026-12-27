//! The life of the databases of a cell, for the account that administers them.
//!
//! [`AdminClient`] speaks `rtdb.admin.v1`. Every order names its database by its id, and the router of the cell finds the pool.
//! An order can be sent again as it was, and then gets the same answer, so a lost answer is asked for once more here.
//! [`AdminClient::failover_region`] is the one order that goes to the operator listener of a cell.
mod messages;

use std::{future::Future, sync::Arc, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use rtdb_crypto::PublicKey;
use rtdb_domain::names::{CellName, PoolName};
use rtdb_value::{
    coord::{DatabaseId, Version},
    error::Anomaly,
    timestamp::Timestamp,
};
use rtdb_wire::{admin::v1 as proto, grpc::pool::{target, target_database}};
use tonic::{Request, Response, Status, metadata::AsciiMetadataValue};

use crate::{DatabaseSession, EffectiveCapabilities, answers::{self, invalid}, connections::{AdminCalls, Connections}};

/// The account under which the orders are given.
///
/// An account that the certificate of the connection proves needs no login. A capability administers no database.
#[derive(Clone)]
pub struct Login(AsciiMetadataValue);

impl std::fmt::Debug for Login {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("Login(..)") }
}

impl Login {
    pub fn password(user: &str, secret: &str) -> Result<Self, Anomaly> {
        if user.is_empty() || user.contains(':') { return Err(invalid("The name of an account is not empty and has no colon")); }
        let mut value = AsciiMetadataValue::try_from(format!("Basic {}", STANDARD.encode(format!("{user}:{secret}"))))
            .map_err(|_| invalid("The login cannot be sent"))?;
        value.set_sensitive(true);
        Ok(Self(value))
    }
}

pub struct AdminConfig {
    /// `None` for an account that the certificate of the connection proves.
    pub login: Option<Login>,
    /// The pool that takes an order to create, because a database that does not exist yet has none. It need not be the pool
    /// that serves the database afterwards.
    pub entry: PoolName,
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
        let millis = u64::try_from(made_at.0 / 1_000).map_err(|_| invalid("A key is made after 1970"))?;
        Ok(Self([&millis.to_be_bytes()[..], &drawn].concat()))
    }

    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self, Anomaly> {
        if (Self::SHORTEST..=Self::LONGEST).contains(&bytes.len()) { Ok(Self(bytes)) } else { Err(invalid("A key has 16 to 64 bytes")) }
    }

    pub fn as_bytes(&self) -> &[u8] { &self.0 }
}

/// Where a database is served, and the epoch of its writer there.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Serving {
    pub database: DatabaseId,
    pub writer_epoch: u64,
    pub pool: PoolName,
    pub cell: CellName,
}

/// A version of a database that the order names elsewhere.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Standing {
    pub version: Version,
    /// Absent where nothing up to the version has a time.
    pub time: Option<Timestamp>,
}

/// One suspension for good. A resume and a delete are ordered over it, so keep it as it was answered.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Suspension {
    /// The writer that was stopped.
    pub stopped: Serving,
    pub key: OrderKey,
    /// The head that the suspension fixed. Only an erase can commit after it.
    pub fence: Standing,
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
    pub writer_epoch: u64,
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
    pub serving: Serving,
    pub head: Standing,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RestoreDatabase {
    pub key: OrderKey,
    pub database: DatabaseId,
    pub writer_epoch: u64,
    pub to: Standing,
    /// The head that the caller judged. A database that committed since is left as it is. `None` undoes every later commit.
    pub expected_head: Option<Standing>,
    /// Keeps the undone head as a fork under this name. `None` discards it.
    pub keep_undone_as: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Restored {
    pub serving: Serving,
    /// `None` for a restore to the head, which undoes nothing.
    pub rewind: Option<Rewind>,
    pub kept: Option<DatabaseId>,
}

/// What a restore undid. Feeds that cross it are told of it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Rewind {
    /// The last version that is visible afterwards.
    pub through: Standing,
    /// The version of the record of the restore.
    pub at: Version,
}

/// What the owner of one database states about its end, decided while the suspension stood. RTDB does not ask for the reason.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DropStatement {
    pub dropped: DatabaseId,
    /// The id in the owner's own records. It differs from `dropped` where that database continues a lost one.
    pub listed: DatabaseId,
    /// The restore that hides the head, where one does.
    pub hidden_restore: Option<[u8; 32]>,
    pub coverage: DropCoverage,
}

/// What the statement covers. The owner states it only if nothing obliges it to keep that data.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DropCoverage {
    /// The database, what was forked from it, and a range that nobody can certify. `statement` names the owner's statement by a
    /// digest that RTDB compares and never opens. `fence` is the version that the suspension fixed.
    Family { statement: [u8; 32], fence: Option<Version> },
    /// This database alone.
    TargetOnly,
    /// The parent of the branch recorded the end of the branch.
    EndedBranch { parent: DatabaseId },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeleteDatabase {
    pub name: String,
    pub statement: DropStatement,
    /// The epoch that the suspension stopped.
    pub writer_epoch: u64,
    /// Gives up the owner counters that the database still owes. The order is refused without it while one is owed.
    pub owed_counters_abandoned: bool,
    /// Also ends every database that was forked from this one, their forks included, under the same statement.
    /// Each fork gives up the owner counters that it owes. One write decides about the whole tree.
    pub cascade_forks: bool,
}

/// RTDB's record of the end of a database. It is not a signature.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ErasureProof {
    /// The encoded `rtdb.adapter.v1.Dropped`.
    pub record: Vec<u8>,
    /// When the data of the database is unreadable at the latest.
    pub unreadable_by: Option<Timestamp>,
}

/// A database of a lost cell, and the id under which it goes on in the cell that takes it over.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TakeOver {
    pub lost: DatabaseId,
    /// No database of the cell that takes over has this id or had it.
    pub replacement: DatabaseId,
}

/// Declares a cell lost, and brings databases of it back.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FailoverRegion {
    /// Names the loss. A cell is lost once, so every order about it carries the same one. Write it down before the first.
    pub loss: [u8; 16],
    pub lost_cell: CellName,
    /// The digest of the certified cut that the caller read. The order is refused once the cell has a newer one.
    pub cut: [u8; 32],
    /// 1 to 64, each id once.
    pub databases: Vec<TakeOver>,
}

/// What the takeover of one database came to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TakeOverEnd {
    /// The replacement serves. It has the lost database up to this version, and what came after it is lost.
    Serves { covered: Version },
    /// The id of the replacement was spent before its birth. The lost database can be taken over under another id.
    IdSpent,
}

/// Every named database has its end. The Control of the replacement cell signed it.
#[derive(Clone, Debug, PartialEq)]
pub struct FailoverCertificate {
    pub replacement_cell: CellName,
    pub partner_region: String,
    /// Until when the cell may read the images of the lost one. Each order about the loss moves it.
    pub images_readable_until: Timestamp,
    /// In the order in which they were named.
    pub databases: Vec<(TakeOver, TakeOverEnd)>,
    signed: proto::FailoverCertificate,
}

impl FailoverCertificate {
    /// Checks the signature. Take the key from the trust history of the replacement cell: a certificate proves nothing under a key
    /// that it names itself.
    pub fn verify(&self, control: &PublicKey) -> Result<(), Anomaly> {
        rtdb_adapter_api::evidence::failover::verify_failover_certificate(&self.signed, control).map(drop)
    }

    /// The signed `rtdb.admin.v1.FailoverCertificate`, to keep or to hand on.
    pub fn signed(&self) -> &proto::FailoverCertificate { &self.signed }
}

/// Gives the orders of one account to one cell.
pub struct AdminClient {
    connections: Arc<Connections>,
    config: AdminConfig,
}

impl AdminClient {
    pub fn new(connections: Arc<Connections>, config: AdminConfig) -> Self { Self { connections, config } }

    /// What the account may do on the databases of the cell, by their names. Ask before the first order, and give none if it is too
    /// little. The grant to administer databases is another one, and only an order tells whether the account has it.
    ///
    /// The entry pool is asked once. After an error ask again.
    pub async fn caller(&self) -> Result<EffectiveCapabilities, Anomaly> {
        let mut request = self.signed(Request::new(rtdb_adapter_api::data::v1::Empty {}));
        target(&mut request, &self.config.entry);
        let mut client = self.connections.call(self.connections.turn());
        let told = self.in_time(client.capabilities(request)).await?;
        EffectiveCapabilities::told(told.caller)
    }

    /// Makes a database under this name and id, or finds the one that was made so before.
    pub async fn create_database(&self, order: &CreateDatabase) -> Result<Serving, Anomaly> {
        let message = messages::create(order);
        let session = DatabaseSession::new(order.database);
        let made = self.ordered(&session, || {
            let mut request = Request::new(message.clone());
            target(&mut request, &self.config.entry);
            self.send(request, |mut client, request| async move { client.create_database(request).await })
        }).await?;
        messages::named(order.database, &order.name, made)
    }

    /// Branches a database at one of its versions. The parent goes on unchanged.
    pub async fn fork_database(&self, order: &ForkDatabase) -> Result<Serving, Anomaly> {
        let message = messages::fork(order);
        let session = DatabaseSession::new(order.parent);
        let made = self.ordered(&session, || {
            let request = addressed(&session, message.clone());
            self.send(request, |mut client, request| async move { client.fork_database(request).await })
        }).await?;
        messages::named(order.child, &order.name, made)
    }

    /// Stops every commit but an erase. Reads go on.
    pub async fn suspend_database(&self, order: &SuspendDatabase) -> Result<Suspension, Anomaly> {
        let message = messages::suspend(order);
        let session = DatabaseSession::new(order.database);
        let told = self.ordered(&session, || {
            let request = addressed(&session, message.clone());
            self.send(request, |mut client, request| async move { client.suspend_database(request).await })
        }).await?;
        messages::suspended(order, told)
    }

    /// Lifts exactly this suspension, and lets a new writer go on from the head.
    pub async fn resume_database(&self, order: &ResumeDatabase) -> Result<Resumed, Anomaly> {
        let message = messages::resume(order);
        let session = DatabaseSession::new(order.suspension.stopped.database);
        let told = self.ordered(&session, || {
            let request = addressed(&session, message.clone());
            self.send(request, |mut client, request| async move { client.resume_database(request).await })
        }).await?;
        messages::resumed(order.suspension.stopped.database, told)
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

    /// Ends a suspended database for good, and its forks where the order says so. Its name serves nothing afterwards.
    pub async fn delete_database(&self, order: &DeleteDatabase) -> Result<ErasureProof, Anomaly> {
        let message = messages::delete(order);
        let session = DatabaseSession::new(order.statement.dropped);
        let told = self.ordered(&session, || {
            let request = addressed(&session, message.clone());
            self.send(request, |mut client, request| async move { client.delete_database(request).await })
        }).await?;
        messages::deleted(order, told)
    }

    /// Fences the lost cell for good, and takes the named databases over into the cell of this client.
    ///
    /// The connections have to lead to the operator listener of that cell's Control, under the certificate of an operator. A pool
    /// refuses the order. The login, the entry and the patience of the client have no part in it: the images of the databases are
    /// read meanwhile, which can take long, and a connection that is lost ends the send.
    ///
    /// After an error give the same order again. The lost cell can be fenced by then, and some of the databases taken over.
    pub async fn failover_region(&self, order: &FailoverRegion) -> Result<FailoverCertificate, Anomaly> {
        let message = messages::failover(order);
        let first = order.databases.first().ok_or_else(|| invalid("A failover names at least one database"))?;
        let session = DatabaseSession::new(first.lost);
        let told = self.ordered(&session, || {
            let request = Request::new(message.clone());
            let mut client = self.connections.region_admin(self.connections.turn());
            async move { client.failover_region(request).await.map(Response::into_inner).map_err(answers::failed) }
        }).await?;
        messages::failed_over(order, told)
    }

    async fn ordered<T, F>(&self, session: &DatabaseSession, send: impl Fn() -> F) -> Result<T, Anomaly>
    where
        F: Future<Output = Result<T, Anomaly>>,
    {
        session.repeated(&self.connections.effects, send).await
    }

    async fn send<M, T, F>(&self, request: Request<M>, call: impl FnOnce(AdminCalls, Request<M>) -> F) -> Result<T, Anomaly>
    where
        F: Future<Output = Result<Response<T>, Status>>,
    {
        self.in_time(call(self.connections.admin(self.connections.turn()), self.signed(request))).await
    }

    fn signed<M>(&self, mut request: Request<M>) -> Request<M> {
        if let Some(Login(value)) = &self.config.login { request.metadata_mut().insert("authorization", value.clone()); }
        request
    }

    async fn in_time<T>(&self, call: impl Future<Output = Result<Response<T>, Status>>) -> Result<T, Anomaly> {
        tokio::select! {
            biased;
            answer = call => answer.map(Response::into_inner).map_err(answers::failed),
            () = self.connections.effects.clock.sleep(self.config.patience) => Err(answers::unanswered()),
        }
    }
}

fn addressed<M>(session: &DatabaseSession, message: M) -> Request<M> {
    let mut request = Request::new(message);
    target_database(&mut request, session.target(), None);
    request
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!(OrderKey::new(Timestamp(-1_000), [5; 16]).is_err());
        for (length, fits) in [(15, false), (16, true), (64, true), (65, false)] {
            assert_eq!(OrderKey::from_bytes(vec![1; length]).is_ok(), fits);
        }
    }

    #[test]
    fn an_order_names_its_database_and_the_move_that_was_told() {
        use rtdb_wire::grpc::pool::DATABASE_TARGET_HEADER;
        let session = DatabaseSession::new(DatabaseId([7; 16]));
        let sent = |session: &DatabaseSession| {
            addressed(session, ()).metadata().get_bin(DATABASE_TARGET_HEADER).unwrap().to_bytes().unwrap().to_vec()
        };
        let first = sent(&session);
        assert_eq!(first[..16], [7; 16]);
        session.learn(&Anomaly::moved("home", 9));
        let second = sent(&session);
        assert_ne!(first, second);
        assert_eq!(second[second.len() - 8..], 9u64.to_be_bytes());
    }
}

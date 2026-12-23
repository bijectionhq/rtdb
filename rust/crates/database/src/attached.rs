//! The node-local attached database set and its placement identities.

mod driver;
pub use driver::{LocalCatalogDriver, AttachmentPort, AttachmentOpenPermit};

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use imbl::OrdMap;
use parking_lot::RwLock;
use {rtdb_value::error::{Anomaly, Result}, rtdb_budget::memory::MemoryBudget};
use tokio::sync::Notify;
use serde::{Deserialize, Serialize};

use crate::DatabaseHandle;

/// The open databases of a set, by name.
pub type OpenDatabases<A> = OrdMap<String, Arc<A>>;

/// A database's placement on this node: the tenure its writer holds, named by the database and its writer epoch.
/// The epoch is the version of the seal that began the tenure, so every other head CAS places afresh: a wake, a
/// failover, a handoff, a move, a restore, an End or a declared loss, and equally this node winning back a database it
/// released. Only the same writer's roll keeps the epoch, so an attachment reopened over a roll keeps its placement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AttachmentGeneration {
    pub database: uuid::Uuid,
    pub writer_epoch: u64,
}

impl AttachmentGeneration {
    /// Whether `self`, a current attachment's placement, continues `earlier`: both lie in one tenure of one database.
    /// A session or a delivery under a placement the current one does not continue refuses.
    pub fn continues(&self, earlier: &AttachmentGeneration) -> bool { self == earlier }
}

/// A named local database with its placement identity and cancellation lifetime.
pub trait LocalAttachment: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn attachment_generation(&self) -> &Arc<AttachmentGeneration>;
    fn cancel(&self);
}

/// The databases a placement authority outside this node attached here, by name.
pub struct LocalCatalog<A: LocalAttachment> {
    value: RwLock<Arc<OpenDatabases<A>>>,
    /// The names a reopen is replacing the attachment of, with the placement of the one it replaces.
    reopening: parking_lot::Mutex<BTreeMap<String, Arc<Reopening>>>,
    /// Woken when a reopen changes or ends.
    reopened: Notify,
}

struct Reopening {
    placement: Arc<AttachmentGeneration>,
}

/// Holds a placed database's reopen until the replacement finishes. The claim only tells sessions of that placement to
/// wait: whether the replacement continues it is the replacement's own epoch to say.
pub struct Reopen<A: LocalAttachment> {
    catalog: Arc<LocalCatalog<A>>,
    claim: Option<(String, Arc<Reopening>)>,
}

impl<A: LocalAttachment> Drop for Reopen<A> {
    fn drop(&mut self) {
        if let Some((name, reopening)) = &self.claim { self.catalog.end_reopen(name, reopening); }
    }
}

impl<A: LocalAttachment> Default for LocalCatalog<A> {
    fn default() -> Self { Self::new() }
}

impl<A: LocalAttachment> LocalCatalog<A> {
    pub fn new() -> Self {
        Self { value: RwLock::default(), reopening: parking_lot::Mutex::default(), reopened: Notify::new() }
    }
    pub fn database_names(&self) -> BTreeSet<String> { self.open_database_map().keys().cloned().collect() }
    pub fn database(&self, name: &str) -> Result<Arc<A>> {
        match self.value.read().get(name) {
            Some(database) => Ok(Arc::clone(database)),
            None => Err(Anomaly::from_code(crate::errors::UNKNOWN_DB, format!("Unknown database: {name}")).with_context("db-name", name.into())),
        }
    }
    pub fn open_databases(&self) -> OpenDatabases<A> { self.open_database_map().as_ref().clone() }
    /// The open databases of the current catalog version, shared with every other reader of that version.
    pub fn open_database_map(&self) -> Arc<OpenDatabases<A>> { Arc::clone(&self.value.read()) }
    /// Captures open database owners under one catalog read and reserves the result container before allocation.
    /// Returned database owners and the reservation remain live through every clone of the snapshot.
    pub fn open_database_snapshot(&self, memory: &Arc<MemoryBudget>) -> Result<rtdb_observe::CatalogRows<Arc<A>>> {
        let value = self.value.read();
        let bound = value.len().checked_mul(std::mem::size_of::<Arc<A>>() * 2).and_then(|bytes| bytes.checked_add(256)).ok_or_else(|| Anomaly::from_code(crate::errors::CATALOG_ALLOCATION, "Database snapshot exceeds addressable memory"))?;
        let reservation = memory.reserve(bound)?;
        Ok(rtdb_observe::CatalogRows::new(value.values().cloned().collect(), reservation))
    }
    /// Starts a reopen of an attached name, which sessions of its current placement wait for.
    pub fn reopen(self: &Arc<Self>, name: &str) -> Reopen<A> {
        let value = self.value.read();
        let claim = value.get(name).map(|database| {
            let reopening = Arc::new(Reopening { placement: Arc::clone(database.attachment_generation()) });
            self.reopening.lock().insert(name.to_owned(), Arc::clone(&reopening));
            self.reopened.notify_waiters();
            (name.to_owned(), reopening)
        });
        Reopen { catalog: Arc::clone(self), claim }
    }

    fn end_reopen(&self, name: &str, reopening: &Arc<Reopening>) {
        let mut current = self.reopening.lock();
        if current.get(name).is_some_and(|active| Arc::ptr_eq(active, reopening)) {
            current.remove(name);
            self.reopened.notify_waiters();
        }
    }
    /// Whether a reopen of `name` is under way of an attachment that continues `token`'s placement.
    pub fn reopens(&self, name: &str, token: &AttachmentGeneration) -> bool {
        self.reopening.lock().get(name).is_some_and(|reopening| reopening.placement.continues(token))
    }
    /// Waits, until `deadline`, for a reopen of an attachment that continues `placement` to end.
    /// Answers whether such a reopen was under way and ended in time.
    pub async fn reopen_settled(&self, name: &str, placement: &AttachmentGeneration, deadline: tokio::time::Instant) -> bool {
        let mut waited = false;
        loop {
            let notified = self.reopened.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.reopens(name, placement) { return waited; }
            waited = true;
            if tokio::time::timeout_at(deadline, notified).await.is_err() { return false; }
        }
    }
    pub fn with_current_attachment<T>(&self, attachment: &Arc<impl LocalAttachment + ?Sized>, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        let current = self.value.read();
        if !current.get(attachment.name()).is_some_and(|database| std::ptr::addr_eq(Arc::as_ptr(database), Arc::as_ptr(attachment))) {
            return Err(not_held(attachment.name()));
        }
        operation()
    }
    pub fn insert_open(&self, database: Arc<A>) -> Result<()> {
        let mut value = self.value.write();
        if value.contains_key(database.name()) {
            return Err(Anomaly::from_code(crate::errors::DB_EXISTS, "Database already exists").with_context("db-name", database.name().into()));
        }
        let name = database.name().to_owned();
        let placement = Arc::clone(database.attachment_generation());
        Arc::make_mut(&mut value).insert(name.clone(), database);
        // Any reopen claim for an earlier tenure or another database is superseded the moment a non-continuing
        // attachment opens at `name`: wake waiting stale sessions so they reject immediately instead of waiting.
        let superseded = {
            let mut reopening = self.reopening.lock();
            if reopening.get(&name).is_some_and(|active| !placement.continues(&active.placement)) {
                reopening.remove(&name);
                true
            } else {
                false
            }
        };
        drop(value);
        if superseded {
            self.reopened.notify_waiters();
        }
        Ok(())
    }
    /// Removes `name`'s attachment and cancels it.
    pub fn detach(&self, name: &str) -> Result<()> {
        let mut value = self.value.write();
        if !value.contains_key(name) { return Err(no_database(name)); }
        let database = Arc::make_mut(&mut value).remove(name).ok_or_else(|| no_database(name))?;
        drop(value);
        database.cancel();
        Ok(())
    }
    pub fn cancel_all(&self) {
        for database in self.value.read().values() { database.cancel(); }
    }
    pub fn clear(&self) {
        *self.value.write() = Arc::default();
    }
}

/// The attachment left this node, as at a planned move. The database itself may be served elsewhere.
pub fn not_held(name: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::DATABASE_NOT_HELD, format!("This node no longer holds {name}")).with_context("db-name", name.into())
}

fn no_database(name: &str) -> Anomaly { Anomaly::from_code(crate::errors::NO_SUCH_DB, "Database does not exist").with_context("db-name", name.into()) }

#[cfg(test)]
mod placement_tests {
    use super::{Arc, AttachmentGeneration, LocalAttachment, LocalCatalog};

    struct Attachment(Arc<AttachmentGeneration>);

    impl LocalAttachment for Attachment {
        fn name(&self) -> &str { "orders" }
        fn attachment_generation(&self) -> &Arc<AttachmentGeneration> { &self.0 }
        fn cancel(&self) {}
    }

    #[tokio::test]
    async fn a_reopen_waits_only_for_the_sessions_exact_placement() {
        use std::{future::poll_fn, task::Poll, time::Duration};
        use tokio::time::Instant;

        let catalog = Arc::new(LocalCatalog::new());
        let placed = AttachmentGeneration { database: uuid::Uuid::from_u128(1), writer_epoch: 1 };
        let original = Arc::new(placed);
        let replacement = Arc::new(AttachmentGeneration { writer_epoch: 2, ..placed });
        let deadline = Instant::now() + Duration::from_secs(10);
        assert!(!catalog.reopen_settled("orders", &original, deadline).await);

        catalog.insert_open(Arc::new(Attachment(Arc::clone(&replacement)))).unwrap();
        let reopening = catalog.reopen("orders");
        catalog.detach("orders").unwrap();
        let mut stale = std::pin::pin!(catalog.reopen_settled("orders", &original, deadline));
        assert_eq!(poll_fn(|cx| Poll::Ready(stale.as_mut().poll(cx))).await, Poll::Ready(false));

        let mut current = std::pin::pin!(catalog.reopen_settled("orders", &replacement, deadline));
        assert_eq!(poll_fn(|cx| Poll::Ready(current.as_mut().poll(cx))).await, Poll::Pending);
        drop(reopening);
        assert!(current.await);
    }

    #[tokio::test]
    async fn a_departed_reopen_cannot_end_the_replacements_wait() {
        use std::{future::poll_fn, task::Poll, time::Duration};
        use tokio::time::Instant;

        let catalog = Arc::new(LocalCatalog::new());
        let placed = AttachmentGeneration { database: uuid::Uuid::from_u128(1), writer_epoch: 1 };
        let original = Arc::new(placed);
        let replacement = Arc::new(AttachmentGeneration { database: uuid::Uuid::from_u128(2), ..placed });
        catalog.insert_open(Arc::new(Attachment(Arc::clone(&original)))).unwrap();
        let departed = catalog.reopen("orders");
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut old_wait = std::pin::pin!(catalog.reopen_settled("orders", &original, deadline));
        assert_eq!(poll_fn(|cx| Poll::Ready(old_wait.as_mut().poll(cx))).await, Poll::Pending);

        catalog.detach("orders").unwrap();
        catalog.insert_open(Arc::new(Attachment(Arc::clone(&replacement)))).unwrap();
        let current = catalog.reopen("orders");
        assert_eq!(poll_fn(|cx| Poll::Ready(old_wait.as_mut().poll(cx))).await, Poll::Ready(true));
        drop(departed);
        assert!(catalog.reopens("orders", &replacement));
        drop(current);
        assert!(!catalog.reopens("orders", &replacement));
    }

    /// A claim held while the database changed tenure neither joins the tenures nor keeps stale sessions waiting:
    /// attaching the replacement tenure supersedes the claim at once and the replacement answers with its own epoch.
    #[tokio::test]
    async fn a_claim_held_across_a_takeover_does_not_join_the_tenures() {
        use std::{future::poll_fn, task::Poll, time::Duration};
        use tokio::time::Instant;

        let catalog = Arc::new(LocalCatalog::new());
        let before = AttachmentGeneration { database: uuid::Uuid::from_u128(1), writer_epoch: 3 };
        catalog.insert_open(Arc::new(Attachment(Arc::new(before)))).unwrap();
        let claim = catalog.reopen("orders");
        catalog.detach("orders").unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut stale_wait = std::pin::pin!(catalog.reopen_settled("orders", &before, deadline));
        assert_eq!(poll_fn(|cx| Poll::Ready(stale_wait.as_mut().poll(cx))).await, Poll::Pending);

        catalog.insert_open(Arc::new(Attachment(Arc::new(AttachmentGeneration { writer_epoch: 8, ..before })))).unwrap();
        assert!(!catalog.reopens("orders", &before), "a non-continuing tenure ends the stale reopen claim at once");
        assert_eq!(poll_fn(|cx| Poll::Ready(stale_wait.as_mut().poll(cx))).await, Poll::Ready(true));
        drop(claim);
        assert!(!catalog.database("orders").unwrap().attachment_generation().continues(&before));
    }

    #[test]
    fn a_placement_is_continued_exactly_within_its_own_tenure() {
        let placements = [1, 2].map(uuid::Uuid::from_u128).into_iter()
            .flat_map(|database| (1..=3).map(move |writer_epoch| AttachmentGeneration { database, writer_epoch }))
            .collect::<Vec<_>>();
        for session in &placements {
            for current in &placements {
                let one_tenure = (current.database, current.writer_epoch) == (session.database, session.writer_epoch);
                assert_eq!(current.continues(session), one_tenure, "{current:?} over {session:?}");
            }
        }
    }
}

/// Conservative memory allowance for an open database's retained metadata and live state.
/// A read-only attachment allocates its queue and writer task only on its first ordered write.
pub const AWAKE_IDLE_FOOTPRINT: u64 = 8 << 20;

// Replay also needs space for decoding and applying a log record.
const PLACED_OPEN_FOOTPRINT: u64 = 8 * AWAKE_IDLE_FOOTPRINT;

pub fn placed_opens_for(memory_bytes: u64) -> usize {
    usize::try_from(memory_bytes / PLACED_OPEN_FOOTPRINT).unwrap_or(usize::MAX).max(1)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum TenantAccess {
    Hidden,
    Open,
    Restricted {
        identities: rtdb_domain::tenant::TenantSelectors,
        /// The birth's explicit Erase and Export extensions for stable assigned keys of `identities`.
        #[serde(default, skip_serializing_if = "rtdb_domain::tenant::ExplicitCeilings::is_empty")]
        ceilings: rtdb_domain::tenant::ExplicitCeilings,
    },
}

impl TenantAccess {
    /// The audience a birth with this access signs.
    pub fn audience(&self) -> rtdb_history::lineage::Audience<'_> {
        use rtdb_history::lineage::Audience;
        match self {
            Self::Hidden => Audience::Closed,
            Self::Open => Audience::Open,
            Self::Restricted { identities, ceilings } => Audience::Restricted { identities, ceilings },
        }
    }

    /// The audience of a birth record, which stores no access when no tenant is served.
    pub fn stored(access: Option<&Self>) -> rtdb_history::lineage::Audience<'_> {
        access.map_or(rtdb_history::lineage::Audience::Closed, Self::audience)
    }

    pub fn restricted(identities: rtdb_domain::tenant::TenantSelectors, ceilings: rtdb_domain::tenant::ExplicitCeilings) -> Self {
        Self::Restricted { identities, ceilings }
    }

    pub fn for_local(
        realm: rtdb_domain::names::CellName, subject: &str, incarnation: rtdb_domain::tenant::AccountIncarnation,
    ) -> Result<Self> {
        rtdb_domain::tenant::TenantSelectors::for_local(realm, subject, incarnation, None)
            .map(|identities| Self::restricted(identities, rtdb_domain::tenant::ExplicitCeilings::NONE))
    }
}

/// Publishes writer attachments in the local serving catalog and owns its open reservations.
#[async_trait::async_trait]
pub trait LocalAttachments: Send + Sync {
    fn memory(&self) -> &rtdb_budget::memory::MemoryBudget;
    fn open_utilization(&self) -> f64;
    fn reserve_open(&self) -> Result<Option<AttachmentOpenPermit>>;
    fn reopen(&self, name: &str) -> Box<dyn Send>;
    fn attached(&self, name: &str) -> bool;

    async fn attach(
        &self, name: String, handle: Arc<DatabaseHandle>, placement: AttachmentGeneration, permit: AttachmentOpenPermit,
        access: crate::serving::AttachmentAccess, pool: String, feed_key: Vec<u8>,
    ) -> Result<()>;

    async fn detach(&self, name: String) -> Result<()>;
}

#[cfg(test)]
mod capacity_tests {
    use super::placed_opens_for;

    #[test]
    fn placed_open_limit_scales_with_execution_memory() {
        let memory = 512 << 20;
        assert_eq!(placed_opens_for(4 * memory), 4 * placed_opens_for(memory));
        assert_eq!(placed_opens_for(1), 1);
    }
}

#![cfg_attr(not(feature = "multi"), allow(dead_code))]

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, PoisonError, Weak},
    time::Duration,
};

use async_trait::async_trait;
use rtdb_storage::reclaim::key_ledger::{LeasedRoot, SessionLease};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp, kernel::KeyName};
use tokio::{sync::OnceCell, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::Clock;

/// How long a node's lease on a root lasts unless renewed.
pub const DEFAULT_ROOT_LEASE: Duration = Duration::from_secs(120);

/// Passive port: records a reading session's claim on the roots and keys it holds, so that collection and key
/// destruction leave them in place until the claim ends or expires.
#[async_trait]
pub trait RootLeases: Send + Sync {
    async fn lease(&self, session: [u8; 16], lease: SessionLease) -> Result<()>;
    async fn end(&self, session: [u8; 16]) -> Result<()>;
    /// Whether collection still walks from `root`; checked after leasing it, so that a root collected before the
    /// lease landed is refused rather than read.
    async fn registered(&self, root: &LeasedRoot) -> Result<bool>;
    /// How long collection leaves an unreachable object in place; a read uses a root current at `s` unleased until
    /// `s` plus half of this.
    fn collection_grace(&self) -> Duration;
    /// The clock drift bound collection widens its wall-clock bounds by; a read's monotonic deadline gives it up.
    fn drift(&self) -> Duration { Duration::ZERO }
}

pub(crate) fn root_collected() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/root-collected", "The root this read was built on has been collected; retry at a newer head")
}

/// What a read holds: the root its files hang from and the key generation it reads with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Claim {
    pub(crate) root: Option<LeasedRoot>,
    pub(crate) key: KeyName,
}

/// Passive: this node's ledger sessions on one incarnation, one per claim, shared by every read still holding it past
/// its unleased window. The map indexes live sessions for sharing; each session's state is its own.
pub(crate) struct NodeRootLeases {
    port: Arc<dyn RootLeases>,
    length: Duration,
    sessions: Mutex<BTreeMap<Claim, Weak<Session>>>,
    confirmed: Mutex<Option<(LeasedRoot, Instant)>>,
}

impl NodeRootLeases {
    pub(crate) fn new(port: Arc<dyn RootLeases>, length: Duration) -> Self {
        Self { port, length, sessions: Mutex::default(), confirmed: Mutex::default() }
    }

    pub(crate) fn port(&self) -> &Arc<dyn RootLeases> {
        &self.port
    }

    /// A guard over `claim` for a read whose root was known current at `current`.
    pub(crate) fn guard(self: &Arc<Self>, claim: Claim, current: Instant) -> RootLease {
        let deadline = current.checked_add((self.port.collection_grace() / 2).saturating_sub(self.port.drift())).unwrap_or(current);
        RootLease(Arc::new(Guard { leases: Arc::clone(self), claim, deadline, session: OnceCell::new() }))
    }

    /// When `root` was last seen registered, reading the registry again once that is a quarter of the grace old.
    /// A follower's head can lag the holder past the roots it retains, so reading its root is no evidence it is current.
    pub(crate) async fn confirmed(&self, root: &LeasedRoot) -> Result<Instant> {
        let cached = *lock(&self.confirmed);
        if let Some((confirmed, at)) = cached
            && confirmed == *root
            && at.elapsed() < self.port.collection_grace() / 4
        {
            return Ok(at);
        }
        let at = Instant::now();
        if !self.port.registered(root).await? {
            return Err(root_collected());
        }
        let mut confirmed = lock(&self.confirmed);
        if !matches!(*confirmed, Some((_, previous)) if previous >= at) {
            *confirmed = Some((*root, at));
        }
        Ok(at)
    }

    async fn session(&self, claim: Claim) -> Result<Arc<Session>> {
        let session = {
            let mut sessions = lock(&self.sessions);
            sessions.retain(|_, session| session.strong_count() > 0);
            match sessions.get(&claim).and_then(Weak::upgrade) {
                Some(session) => session,
                None => {
                    // A claim whose last session is dropping gets a new id, so that session's end cannot end this one.
                    let session = Arc::new(Session {
                        id: *uuid::Uuid::new_v4().as_bytes(), claim, port: Arc::clone(&self.port), length: self.length,
                        landed: OnceCell::new(), closed: CancellationToken::new(),
                    });
                    sessions.insert(claim, Arc::downgrade(&session));
                    session
                }
            }
        };
        session.land().await?;
        Ok(session)
    }
}

/// Passive: one ledger session, renewed at half its length once it lands and ended when its last holder drops.
struct Session {
    id: [u8; 16],
    claim: Claim,
    port: Arc<dyn RootLeases>,
    length: Duration,
    landed: OnceCell<()>,
    closed: CancellationToken,
}

impl Session {
    async fn land(&self) -> Result<()> {
        self.landed.get_or_try_init(|| async {
            self.port.lease(self.id, lease(self.claim, self.length)).await?;
            if let Some(root) = &self.claim.root
                && !self.port.registered(root).await?
            {
                end(self.port.as_ref(), self.id).await;
                return Err(root_collected());
            }
            tokio::spawn(renew(Arc::clone(&self.port), self.id, self.claim, self.length, self.closed.clone()));
            Ok(())
        }).await.map(drop)
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.closed.cancel();
    }
}

/// Renewal and end run on one task, so an in-flight renewal cannot land after the end.
async fn renew(port: Arc<dyn RootLeases>, id: [u8; 16], claim: Claim, length: Duration, closed: CancellationToken) {
    loop {
        tokio::select! {
            () = closed.cancelled() => break,
            () = tokio::time::sleep(length / 2) => {
                if let Err(error) = port.lease(id, lease(claim, length)).await {
                    tracing::warn!(code = %error.code, "A root lease could not be renewed");
                }
            }
        }
    }
    end(port.as_ref(), id).await;
}

async fn end(port: &dyn RootLeases, id: [u8; 16]) {
    if let Err(error) = port.end(id).await {
        tracing::warn!(code = %error.code, "A root lease could not be ended; it lapses at its expiry");
    }
}

fn lease(claim: Claim, length: Duration) -> SessionLease {
    SessionLease { expires: expiry(length), roots: claim.root.into_iter().collect(), keys: BTreeSet::from([claim.key]) }
}

/// Passive guard over one read's claim; clones share it. Until its deadline the read relies on collection's grace
/// alone, and a holder still reading past it joins its node's session on the claim through `check`.
#[derive(Clone)]
pub struct RootLease(Arc<Guard>);

struct Guard {
    leases: Arc<NodeRootLeases>,
    claim: Claim,
    deadline: Instant,
    session: OnceCell<Arc<Session>>,
}

impl RootLease {
    /// Called before each read of the guard's files, and at least once every half grace while the read lives.
    /// Past the deadline it leases, refusing `rtdb/root-collected` when the root was collected first.
    pub async fn check(&self) -> Result<()> {
        let guard = &*self.0;
        if guard.session.initialized() || Instant::now() < guard.deadline {
            return Ok(());
        }
        guard.session.get_or_try_init(|| guard.leases.session(guard.claim)).await.map(drop)
    }

    /// The ledger session this guard holds, once `check` has leased.
    pub fn session(&self) -> Option<[u8; 16]> {
        self.0.session.get().map(|session| session.id)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn expiry(length: Duration) -> Timestamp {
    let now = crate::SystemClock.now();
    Timestamp(now.0.saturating_add(i64::try_from(length.as_micros()).unwrap_or(i64::MAX)))
}

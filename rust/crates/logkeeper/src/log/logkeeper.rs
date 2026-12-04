//! RTDB's [`Log`] over Logkeeper's §0 log, through the `LogApi` of `next::log`.
//!
//! The adapter passes every call straight through.
//! It adds only what RTDB's addressing leaves out: the `DbRef` around a [`DbId`], from the `{cell, pool}` the handle
//! is bound to.
//! Segment geneses, ids, members, checkpoints and root bases are Logkeeper's own types (see [`super`]), so nothing is
//! re-encoded.
//!
//! Logkeeper's log client keeps the writer state of every segment its own seal installed, so a process holds one handle
//! per pool for its life: [`LogTier::log`] hands out that one handle.

use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use logkeeper_contract::next::log as contract;
use signed_logkeeper::stream::{log as lk, transport};

pub use lk::{
    KeeperSet, LogConfig,
    hints::{HintState, KeeperHint, hint_prefix, keeper_set},
    net::TransportPort,
    port::KeeperPort,
    register::{Condition, RegisterError, RegisterStore, Tag},
};
pub use signed_logkeeper::stream::kwire::Transport;
#[cfg(feature = "testing")]
pub use lk::memory::MemoryKeepers;

use super::{
    Appended, BoxFuture, CellId, Checkpoint, DbId, DbRef, Digest32, FenceCertificate, Fresh, Head, HeadVersion,
    LogApi, IdentityVerifier, Log, LogError, LogLimits, LogResult, Lsn, Member, Next, Page, PoolId,
    Query, Record, RootBasis, RootFetch, SegmentId, SegmentKeys, SegmentRef, Versioned, Witnessed, WriterKey,
};

/// Where the node's keeper transport finds each keeper: the address its self-advertised hint names
/// (`keeper/<cell>/<zone>/`), replaced whole at each refresh ([`HintDiscovery::adopt`]). There is no keeper roster.
#[derive(Default)]
pub struct HintDiscovery {
    addresses: std::sync::RwLock<HashMap<u128, String>>,
}

impl HintDiscovery {
    /// Takes every hint's address, eligible or not: a draining keeper still serves the segments it holds.
    pub fn adopt(&self, hints: &[KeeperHint]) {
        let addresses = hints.iter().map(|hint| (hint.keeper.0, hint.address.clone())).collect();
        *self.addresses.write().unwrap_or_else(|poisoned| poisoned.into_inner()) = addresses;
    }
}

impl transport::Discovery for HintDiscovery {
    fn locate(&self, keeper: logkeeper_history::KeeperId) -> logkeeper_contract::BoxFuture<'_, io::Result<String>> {
        let found = self.addresses.read().unwrap_or_else(|poisoned| poisoned.into_inner()).get(&keeper.0).cloned();
        Box::pin(async move {
            found.ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("keeper {:032x} advertises no hint", keeper.0)))
        })
    }
}

/// The verifier of keepers' fence replies over the cell's trust anchors: the `--trust` anchors the node's own identity
/// and its peer TLS chain to. A reply verifies only under a certificate those anchors issued in the `keepers` pool,
/// naming the replying keeper, valid when the keeper signed it.
pub fn ca_verifier(trust: &rtdb_identity::Trust) -> Arc<dyn IdentityVerifier> {
    Arc::new(transport::CaIdentityVerifier::new(trust.root_store()))
}

/// The node's mTLS transport to the keepers `discovery` locates, presenting `identity`'s certificate. The keepers derive
/// the caller's key and `{cell, pool}` from it; [`renew`] swaps the chain in place.
pub fn connect(identity: &rtdb_identity::NodeIdentity, discovery: Arc<HintDiscovery>) -> io::Result<Arc<dyn Transport>> {
    Ok(transport::connect(crate::transport_identity(identity)?, discovery))
}

/// SPEC P6: installs a renewed certificate over the same key into the keepers' transport. Calls in flight finish on
/// their connections; new connections present the renewed chain. Writer state is untouched, because the key digest,
/// node and scope keepers derive are unchanged.
pub fn renew(transport: &dyn Transport, identity: &rtdb_identity::NodeIdentity) -> io::Result<()> {
    transport.renew(crate::transport_identity(identity)?)
}

/// One node's handles on the log tier of its cell, one per pool.
pub struct LogTier {
    port: Arc<dyn KeeperPort>,
    registers: Arc<dyn RegisterStore>,
    /// The keepers new segments are placed on, from the latest hints ([`LogTier::set_keepers`]).
    keepers: Mutex<KeeperSet>,
    cell: CellId,
    limits: LogLimits,
    config: LogConfig,
    verifier: Arc<dyn IdentityVerifier>,
    /// Where every pool's log client keeps each segment's data key `K_S`, wrapped under the pool's KEK (IDEAL §0.1).
    segment_keys: Arc<dyn SegmentKeys>,
    pools: Mutex<HashMap<PoolId, Arc<LogkeeperLog>>>,
}

impl LogTier {
    /// Segments through `port` on `keepers`, heads in `registers`, written under `limits`, fence certificates checked
    /// under `verifier` ([`ca_verifier`] in production), segment keys in `segment_keys`. `config.quiet` is
    /// `limits.quiet_ms`, the keepers' own `q`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        port: Arc<dyn KeeperPort>,
        registers: Arc<dyn RegisterStore>,
        keepers: Vec<Member>,
        cell: CellId,
        limits: LogLimits,
        config: LogConfig,
        verifier: Arc<dyn IdentityVerifier>,
        segment_keys: Arc<dyn SegmentKeys>,
    ) -> io::Result<Self> {
        let invalid = |message: String| io::Error::new(io::ErrorKind::InvalidInput, message);
        if config.quiet.as_millis() != u128::from(limits.quiet_ms) || limits.quiet_ms == 0 {
            return Err(invalid(format!("the writer silence {:?} is not the cell's q of {} ms", config.quiet, limits.quiet_ms)));
        }
        config.validate().map_err(invalid)?;
        Ok(Self { port, registers, keepers: Mutex::new(KeeperSet::new(keepers)), cell, limits, config, verifier, segment_keys, pools: Mutex::default() })
    }

    /// Places every pool's new segments on `keepers`, for the handles opened from now on. Segments already placed keep
    /// their members.
    pub fn set_keepers(&self, keepers: KeeperSet) {
        *self.keepers.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = keepers;
    }

    /// This process's handle on `pool`'s heads and segments: the same handle for the process's life, over Logkeeper's
    /// log client on this tier's keepers, registers and segment keys.
    pub fn log(&self, pool: &PoolId) -> io::Result<Arc<LogkeeperLog>> {
        if let Some(log) = self.pools.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).get(pool) {
            return Ok(Arc::clone(log));
        }
        let keepers = self.keepers.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
        let client = lk::Log::new(
            Arc::clone(&self.port), Arc::clone(&self.registers), Arc::clone(&self.segment_keys), keepers, self.cell.clone(),
            pool.clone(), self.config.clone(), Arc::clone(&self.verifier),
        ).map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
        Ok(self.install(pool, Arc::new(client)))
    }

    /// Installs `api` as this process's handle on `pool`, unless one is installed: [`LogTier::log`]'s, or a test's.
    pub fn install(&self, pool: &PoolId, api: Arc<dyn LogApi>) -> Arc<LogkeeperLog> {
        let mut pools = self.pools.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        Arc::clone(pools.entry(pool.clone()).or_insert_with(|| Arc::new(LogkeeperLog::new(
            api, Arc::clone(&self.verifier), self.cell.clone(), pool.clone(), self.limits,
        ).rolling_within(self.config.segment_lifetime))))
    }
}

/// RTDB's [`Log`] for one `{cell, pool}`, over Logkeeper's `LogApi`.
pub struct LogkeeperLog {
    log: Arc<dyn LogApi>,
    verifier: Arc<dyn IdentityVerifier>,
    cell: CellId,
    pool: PoolId,
    limits: LogLimits,
    /// The client's segment lifetime, past which it refuses appends `Expired`.
    lifetime: Duration,
    /// When this handle's own seals installed the segment each database writes. Logkeeper keeps the age it expires a
    /// segment by to itself; this one trails it by the seal's latency, well inside [`super::roll_lead`].
    installed: Mutex<Installed>,
    /// Woken by an append refused `Expired` ([`Log::roll_wanted`]).
    expired: tokio::sync::Notify,
}

#[derive(Default)]
struct Installed {
    segments: HashMap<DbId, SegmentId>,
    at: HashMap<SegmentId, tokio::time::Instant>,
}

impl Installed {
    fn record(&mut self, db: DbId, head: &Head) {
        if let Some(previous) = self.segments.remove(&db) {
            self.at.remove(&previous);
        }
        if let Head::Hot { segment, .. } = head {
            self.segments.insert(db, *segment);
            self.at.insert(*segment, tokio::time::Instant::now());
        }
    }
}

impl LogkeeperLog {
    pub fn new(log: Arc<dyn LogApi>, verifier: Arc<dyn IdentityVerifier>, cell: CellId, pool: PoolId, limits: LogLimits) -> Self {
        Self { log, verifier, cell, pool, limits, lifetime: logkeeper_contract::next::log::D_SEG, installed: Mutex::default(), expired: tokio::sync::Notify::new() }
    }

    /// A handle over a client whose segments live `lifetime` rather than `D_SEG`.
    pub fn rolling_within(self, lifetime: Duration) -> Self { Self { lifetime, ..self } }

    fn installed(&self, db: DbId, head: &Head) {
        self.installed.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).record(db, head);
    }

    fn db(&self, db: DbId) -> contract::DbRef {
        contract::DbRef { cell: self.cell.clone(), pool: self.pool.clone(), db: contract::DbId(db.0.as_u128()) }
    }
}

fn db_id(db: contract::DbId) -> DbId {
    DbId(uuid::Uuid::from_u128(db.0))
}

fn head(head: contract::Head) -> Head {
    match head {
        contract::Head::Hot { segment, writer, genesis } => Head::Hot { segment, writer: WriterKey(writer), genesis },
        contract::Head::Cold { root, through, chain, basis, last_masking } => Head::Cold { root, through, chain, basis, last_masking },
        contract::Head::End { end, root, chain, basis, successor, lost, last_masking } => Head::End {
            end, root, chain, basis, successor: successor.map(|(pool, db)| (pool, db_id(db))), lost, last_masking,
        },
    }
}

fn versioned(value: contract::Versioned<contract::Head>) -> Versioned {
    Versioned { version: HeadVersion(value.version.0), head: head(value.value) }
}

fn next(next: Next) -> contract::Next {
    match next {
        Next::Hot { writer, checkpoint } => contract::Next::Hot { writer: writer.0, checkpoint },
        Next::Cold { root, through, chain, leaves, last_masking } => contract::Next::Cold { root, through, chain, leaves, last_masking },
        Next::End { root, successor, lost, evidence, durable } => contract::Next::End {
            root,
            successor: successor.map(|(pool, db)| (pool, contract::DbId(db.0.as_u128()))),
            lost,
            evidence,
            durable,
        },
    }
}

fn query(query: contract::Query) -> Query {
    let contract::Query { fenced, target, commit, last_masking } = query;
    Query { fenced, target, commit, last_masking }
}

fn page(page: contract::Page) -> Page {
    let contract::Page { records, committed, sealed, chain } = page;
    Page { records, committed, sealed, chain }
}

fn fresh(fresh: contract::Fresh) -> Fresh {
    match fresh {
        contract::Fresh::Hot { head, segment, query: answered } => Fresh::Hot { head: Box::new(versioned(head)), segment, query: query(answered) },
        contract::Fresh::Settled(head) => Fresh::Settled(versioned(head)),
    }
}

/// Logkeeper's refusal as RTDB's. A `Moved` carries the head the CAS lost to, as it stands.
pub(crate) fn error(error: contract::LogError) -> LogError {
    use contract::LogError as E;
    match error {
        E::Fenced => LogError::Fenced,
        E::NotWriter => LogError::NotWriter,
        E::NotSilent { remaining_ms } => LogError::NotSilent { remaining_ms },
        E::NotInScope => LogError::NotInScope,
        E::Gap { accepted } => LogError::Gap { accepted },
        E::Full => LogError::Full,
        E::NotFound => LogError::NotFound,
        E::Exists => LogError::Exists,
        E::FormatUnsupported => LogError::FormatUnsupported,
        E::Moved { current } => LogError::Moved { current: Box::new(versioned(*current)) },
        E::Ended => LogError::Ended,
        E::TailBeyondRoot { end } => LogError::TailBeyondRoot { end },
        E::RootBeyondTail { end } => LogError::RootBeyondTail { end },
        E::UnprovenLoss => LogError::UnprovenLoss,
        E::NotLost => LogError::NotLost,
        E::StaleRoot { through } => LogError::StaleRoot { through },
        E::Trimmed { base } => LogError::Trimmed { base },
        E::Punctured => LogError::Punctured,
        E::NotFenced => LogError::NotFenced,
        E::Needed { through } => LogError::Needed { through },
        E::Expired => LogError::Expired,
        E::TooLarge { max } => LogError::TooLarge { max },
        E::ChainMismatch { chain } => LogError::ChainMismatch { chain },
        E::InvalidFence => LogError::InvalidFence,
        E::InvalidBasis => LogError::InvalidBasis,
        E::ForkParent => LogError::ForkParent,
        E::RootUnavailable => LogError::RootUnavailable,
        E::Busy => LogError::Busy,
        E::Unavailable => LogError::Unavailable,
        E::Corrupted => LogError::Corrupted,
    }
}

impl Log for LogkeeperLog {
    fn limits(&self) -> Option<LogLimits> {
        Some(self.limits)
    }

    fn db_ref(&self, db: DbId) -> DbRef {
        self.db(db)
    }

    fn head(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> {
        Box::pin(async move {
            match self.log.head(&self.db(db)).await.map_err(error)? {
                Some(value) => Ok(versioned(value)),
                None => Err(LogError::NotFound),
            }
        })
    }

    fn create(&self, db: DbId, root: Bytes) -> BoxFuture<'_, LogResult<Versioned>> {
        Box::pin(async move { self.log.create(&self.db(db), root).await.map(versioned).map_err(error) })
    }

    fn adopt(&self, db: DbId, root: Bytes, through: Lsn, chain: Digest32, basis: RootBasis, last_masking: Lsn, after: HeadVersion)
        -> BoxFuture<'_, LogResult<Versioned>>
    {
        Box::pin(async move {
            self.log
                .adopt(&self.db(db), root, through, chain, basis, last_masking, contract::HeadVersion(after.0))
                .await
                .map(versioned)
                .map_err(error)
        })
    }

    fn verifier(&self) -> &dyn IdentityVerifier {
        self.verifier.as_ref()
    }

    fn set_root_fetch(&self, roots: Arc<dyn RootFetch>) {
        self.log.set_root_fetch(roots);
    }

    fn seal(&self, db: DbId, expected: HeadVersion, sealed: Next) -> BoxFuture<'_, LogResult<Versioned>> {
        Box::pin(async move {
            match self.log.seal(&self.db(db), contract::HeadVersion(expected.0), next(sealed)).await {
                Ok(value) => {
                    let value = versioned(value);
                    self.installed(db, &value.head);
                    Ok(value)
                }
                Err(refusal) => Err(error(refusal)),
            }
        })
    }

    fn reseal(&self, db: DbId, checkpoint: Option<Checkpoint>) -> BoxFuture<'_, LogResult<Versioned>> {
        Box::pin(async move {
            match self.log.reseal(&self.db(db), checkpoint).await {
                Ok(value) => {
                    let value = versioned(value);
                    self.installed(db, &value.head);
                    Ok(value)
                }
                Err(refusal) => Err(error(refusal)),
            }
        })
    }

    fn needs_reseal(&self, segment: SegmentId) -> bool {
        let installed = self.installed.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).at.get(&segment).copied();
        self.log.needs_reseal(segment)
            || installed.is_some_and(|at| at.elapsed() + super::roll_lead(self.lifetime) >= self.lifetime)
    }

    fn append<'a>(&'a self, segment: &'a SegmentRef, at: Lsn, records: Vec<Record>) -> BoxFuture<'a, LogResult<Appended>> {
        Box::pin(async move {
            let appended = self.log.append(segment, at, records).await.map_err(error);
            if matches!(appended, Err(LogError::Expired)) {
                self.expired.notify_one();
            }
            appended
        })
    }

    fn roll_wanted(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.expired.notified())
    }

    fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Query>> {
        Box::pin(async move { self.log.query(segment).await.map(query).map_err(error) })
    }

    fn fresh(&self, db: DbId) -> BoxFuture<'_, LogResult<Fresh>> {
        Box::pin(async move { self.log.fresh(&self.db(db)).await.map(fresh).map_err(error) })
    }

    fn genesis<'a>(&'a self, segment: SegmentId, members: &'a [Member]) -> BoxFuture<'a, LogResult<SegmentRef>> {
        Box::pin(async move { self.log.genesis(segment, members).await.map_err(error) })
    }

    fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Option<SegmentRef>>> {
        Box::pin(async move { self.log.predecessor(segment).await.map_err(error) })
    }

    fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, LogResult<Page>> {
        Box::pin(async move { self.log.read(segment, from, max).await.map(page).map_err(error) })
    }

    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<FenceCertificate>> {
        Box::pin(async move { self.log.fence(segment).await.map_err(error) })
    }

    fn checkpoint(&self, segment: &SegmentRef, through: Lsn, root: Digest32, last_masking: Lsn) -> LogResult<Checkpoint> {
        self.log.checkpoint(segment, through, root, last_masking).map_err(error)
    }

    fn committed_seal(&self, segment: &SegmentRef, through: Lsn) -> LogResult<super::BatchSeal> {
        self.log.committed_seal(segment, through).map_err(error)
    }

    fn drop_segment<'a>(&'a self, segment: &'a SegmentRef, coverage: &'a Checkpoint) -> BoxFuture<'a, LogResult<()>> {
        Box::pin(async move { self.log.drop_segment(segment, coverage).await.map_err(error) })
    }

    fn witness(&self, nonce: [u8; 32]) -> BoxFuture<'_, LogResult<Witnessed>> {
        Box::pin(async move {
            let scope = contract::Scope { cell: self.cell.clone(), pool: self.pool.clone() };
            self.log.witness(&scope, nonce).await.map_err(error)
        })
    }
}

#[cfg(test)]
mod tests;

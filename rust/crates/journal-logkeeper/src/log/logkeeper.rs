//! RTDB's [`Log`] over Logkeeper's r4 log, through the `LogApi` of `next::log` that `signed_logkeeper::stream::log::Log`
//! implements.
//!
//! The adapter passes every call straight through.
//! It adds only what RTDB's addressing leaves out: the `DbRef` around a [`DbId`], from the `{cell, pool}` the handle
//! is bound to.
//! Segment geneses, ids, members and loss evidence are Logkeeper's own types (see [`super`]), so nothing is re-encoded.
//!
//! Logkeeper's `Log` keeps the writer state of every segment its own seal installed, so a process holds one handle per
//! pool for its life: [`LogTier::log`] hands out that one handle.

use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use journal_contract::next::log::{self as contract, LogApi};
use signed_logkeeper::stream::{log as lk, transport};

pub use lk::{
    KeeperSet, LogConfig,
    net::TransportPort,
    port::KeeperPort,
    register::{Condition, RegisterError, RegisterStore, Tag},
};
pub use signed_logkeeper::stream::kwire::Transport;
#[cfg(feature = "testing")]
pub use lk::memory::MemoryKeepers;

use super::{
    Appended, BoxFuture, CellId, DbId, Digest32, FenceCertificate, Fresh, Head, HeadVersion, Log, LogError, LogLimits,
    LogResult, Lsn, Member, Next, Page, PoolId, Query, Record, SealedEnd, SegmentId, SegmentRef, Versioned, WriterKey,
};

/// One keeper the node may place segments on: its id and zone, and where it listens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeeperEndpoint {
    pub member: Member,
    pub address: String,
}

/// Parses `<uuid>/<zone>/<fence-key>@<host:port>,...`, the node's `--keepers` list. `fence-key` is the keeper's Ed25519
/// fence key in 64 hex digits: the key its signed fence replies verify under, which every genesis names.
pub fn parse_keepers(list: &str) -> io::Result<Vec<KeeperEndpoint>> {
    let invalid = |message: String| io::Error::new(io::ErrorKind::InvalidInput, message);
    let endpoints = list
        .split(',')
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            let (named, address) = entry
                .split_once('@')
                .ok_or_else(|| invalid(format!("{entry}: a keeper is <uuid>/<zone>/<fence-key>@<host:port>")))?;
            let mut parts = named.splitn(3, '/');
            let (Some(id), Some(zone), Some(key)) = (parts.next(), parts.next(), parts.next()) else {
                return Err(invalid(format!("{entry}: a keeper names its zone and fence key, <uuid>/<zone>/<fence-key>")));
            };
            let keeper = uuid::Uuid::try_parse(id).map_err(|_| invalid(format!("{entry}: {id} is not a keeper UUID")))?;
            if zone.is_empty() || address.is_empty() {
                return Err(invalid(format!("{entry}: an empty zone or address")));
            }
            let key = parse_fence_key(key).ok_or_else(|| invalid(format!("{entry}: the fence key is not 64 hex digits")))?;
            Ok(KeeperEndpoint {
                member: Member { keeper: contract::KeeperId(keeper.as_u128()), zone: zone.to_owned(), key },
                address: address.to_owned(),
            })
        })
        .collect::<io::Result<Vec<_>>>()?;
    let mut keepers: Vec<_> = endpoints.iter().map(|endpoint| endpoint.member.keeper).collect();
    keepers.sort();
    keepers.dedup();
    if keepers.len() != endpoints.len() {
        return Err(invalid("a keeper is listed twice".to_owned()));
    }
    Ok(endpoints)
}

/// A keeper's fence key in 64 hex digits, as `--keepers` and a segment timer's subject name it.
pub fn parse_fence_key(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 || !hex.is_ascii() {
        return None;
    }
    let mut key = [0; 32];
    for (byte, pair) in key.iter_mut().zip(hex.as_bytes().chunks(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(key)
}

/// The node's mTLS transport to `keepers`, presenting `identity`'s certificate. The keepers derive the caller's key,
/// `{cell, pool}` and role from it; [`renew`] swaps the chain in place.
pub fn connect(identity: &rtdb_identity::NodeIdentity, keepers: &[KeeperEndpoint]) -> io::Result<Arc<dyn Transport>> {
    let discovery = transport::StaticDiscovery::new(
        keepers.iter().map(|endpoint| (journal_history::KeeperId(endpoint.member.keeper.0), endpoint.address.clone())),
    );
    Ok(transport::connect(crate::transport_identity(identity)?, Arc::new(discovery)))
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
    keepers: KeeperSet,
    cell: CellId,
    limits: LogLimits,
    config: LogConfig,
    pools: Mutex<HashMap<PoolId, Arc<LogkeeperLog>>>,
}

impl LogTier {
    /// Segments through `port` on `keepers`, heads in `registers`, written under `limits`. `config.quiet` is
    /// `limits.quiet_ms`, the keepers' own `q`.
    pub fn new(
        port: Arc<dyn KeeperPort>,
        registers: Arc<dyn RegisterStore>,
        keepers: Vec<Member>,
        cell: CellId,
        limits: LogLimits,
        config: LogConfig,
    ) -> io::Result<Self> {
        let invalid = |message: String| io::Error::new(io::ErrorKind::InvalidInput, message);
        if config.quiet.as_millis() != u128::from(limits.quiet_ms) || limits.quiet_ms == 0 {
            return Err(invalid(format!("the writer silence {:?} is not the cell's q of {} ms", config.quiet, limits.quiet_ms)));
        }
        config.validate().map_err(invalid)?;
        Ok(Self { port, registers, keepers: KeeperSet::new(keepers), cell, limits, config, pools: Mutex::default() })
    }

    /// This process's handle on `pool`'s heads and segments: the same handle for the process's life.
    pub fn log(&self, pool: &PoolId) -> io::Result<Arc<LogkeeperLog>> {
        let mut pools = self.pools.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(log) = pools.get(pool) {
            return Ok(Arc::clone(log));
        }
        let writer = Arc::new(lk::Log::new(
            Arc::clone(&self.port),
            Arc::clone(&self.registers),
            self.keepers.clone(),
            self.cell.clone(),
            pool.clone(),
            self.config.clone(),
        )
        .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?);
        let log = Arc::new(LogkeeperLog {
            log: Arc::clone(&writer) as Arc<dyn LogApi>, writer, cell: self.cell.clone(), pool: pool.clone(), limits: self.limits,
        });
        pools.insert(pool.clone(), Arc::clone(&log));
        Ok(log)
    }
}

/// RTDB's [`Log`] for one `{cell, pool}`, over Logkeeper's.
pub struct LogkeeperLog {
    log: Arc<dyn LogApi>,
    /// The same handle as `log`, for what Logkeeper's `Log` answers beyond its `LogApi`: the writer's oldest epoch.
    writer: Arc<lk::Log>,
    cell: CellId,
    pool: PoolId,
    limits: LogLimits,
}

impl LogkeeperLog {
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
        contract::Head::Cold { root, through, chain, sealed, last_masking } => {
            Head::Cold { root, through, chain, sealed, last_masking }
        }
        contract::Head::End { end, root, chain, sealed, successor, lost, last_masking } => Head::End {
            end, root, chain, sealed, successor: successor.map(|(pool, db)| (pool, db_id(db))), lost, last_masking,
        },
    }
}

fn versioned(value: contract::Versioned<contract::Head>) -> Versioned {
    Versioned { version: HeadVersion(value.version.0), head: head(value.value) }
}

fn next(next: Next) -> contract::Next {
    match next {
        Next::Hot { writer } => contract::Next::Hot { writer: writer.0 },
        Next::Cold { root, through, chain, last_masking } => contract::Next::Cold { root, through, chain, last_masking },
        Next::End { root, successor, lost, evidence } => contract::Next::End {
            root,
            successor: successor.map(|(pool, db)| (pool, contract::DbId(db.0.as_u128()))),
            lost,
            evidence,
        },
    }
}

fn query(query: contract::Query) -> Query {
    let contract::Query { fenced, target, commit, last_masking } = query;
    Query { fenced, target, commit, last_masking }
}

fn page(page: contract::Page) -> Page {
    let contract::Page { records, committed, sealed } = page;
    Page { records, committed, sealed }
}

fn fresh(fresh: contract::Fresh) -> Fresh {
    match fresh {
        contract::Fresh::Hot { head, segment, query: answered } => {
            Fresh::Hot { head: versioned(head), segment, query: query(answered) }
        }
        contract::Fresh::Settled(head) => Fresh::Settled(versioned(head)),
    }
}

fn error(error: contract::LogError) -> LogError {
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
        E::StaleRoot { through } => LogError::StaleRoot { through },
        E::Trimmed { floor } => LogError::Trimmed { floor: Lsn(floor.0.saturating_add(1)) },
        E::NotFenced => LogError::NotFenced,
        E::Needed { through } => LogError::Needed { through },
        E::Expired => LogError::Expired,
        E::TooLarge { max } => LogError::TooLarge { max },
        E::ChainMismatch { chain } => LogError::ChainMismatch { chain },
        E::InvalidFence => LogError::InvalidFence,
        E::Punctured => LogError::Punctured,
        E::Busy => LogError::Busy,
        E::Unavailable => LogError::Unavailable,
        E::Corrupted => LogError::Corrupted,
    }
}

impl Log for LogkeeperLog {
    fn limits(&self) -> Option<LogLimits> {
        Some(self.limits)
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

    fn adopt(&self, db: DbId, root: Bytes, through: Lsn, chain: Digest32, sealed: Option<SealedEnd>, last_masking: Lsn)
        -> BoxFuture<'_, LogResult<Versioned>>
    {
        Box::pin(async move {
            self.log.adopt(&self.db(db), root, through, chain, sealed, last_masking).await.map(versioned).map_err(error)
        })
    }

    fn seal(&self, db: DbId, expected: HeadVersion, sealed: Next) -> BoxFuture<'_, LogResult<Versioned>> {
        Box::pin(async move {
            self.log
                .seal(&self.db(db), contract::HeadVersion(expected.0), next(sealed))
                .await
                .map(versioned)
                .map_err(error)
        })
    }

    fn reseal(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> {
        Box::pin(async move { self.log.reseal(&self.db(db)).await.map(versioned).map_err(error) })
    }

    fn needs_reseal(&self, segment: SegmentId) -> bool {
        self.log.needs_reseal(segment)
    }

    fn oldest_epoch_held(&self, segment: SegmentId) -> Option<u32> {
        self.writer.oldest_epoch_held(segment)
    }

    fn append<'a>(&'a self, segment: &'a SegmentRef, at: Lsn, records: Vec<Record>) -> BoxFuture<'a, LogResult<Appended>> {
        Box::pin(async move { self.log.append(segment, at, records).await.map_err(error) })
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

    fn trim<'a>(&'a self, segment: &'a SegmentRef, through: Lsn) -> BoxFuture<'a, LogResult<()>> {
        Box::pin(async move { self.log.trim(segment, through).await.map_err(error) })
    }

    fn drop_segment<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<()>> {
        Box::pin(async move { self.log.drop_segment(segment).await.map_err(error) })
    }
}

#[cfg(test)]
mod tests;

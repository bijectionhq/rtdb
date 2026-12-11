//! One node's Logkeeper client, bound to its authenticated pool and storage domain.
//!
//! Logkeeper's log client keeps, per segment its own seal installed, the state a held writer and a seal over it share,
//! so a process holds one client for its life: [`LogTier::log`] hands out that one client.

use std::{
    io,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};

use logkeeper::{
    KeeperDirectory, KeeperPort, KeeperSet, Log, LogConfig, NODE_BUCKETS, Objects,
};
use logkeeper_contract::{CellId, DomainId, IdentityVerifier, MAX_ADVANCE_HOLD_MS, Member, PoolId, RootFetch, Scope, SegmentKeys, WITNESS_REUSE, Zone};

use crate::scoped_head::{RootTime, ScopedHeadRegisters};

/// How much of the cell's keeper hints a node reads (Logkeeper SCALE-v1.1 S6), how long a bound on now reuses
/// witnessed time (SCALE-v1 S3), and how many appends each of the node's writers keeps in flight (API-v1 §5.4). A
/// zone's hint buckets split as it grows, so no bucket count is configured.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scale {
    /// `b`: the hash points of each zone a node reads, one leaf each.
    pub node_buckets: NonZeroUsize,
    /// How long `Clock::bounded_time` reuses a witnessed interval.
    pub witness_reuse: Duration,
    /// `LogConfig::pipeline_depth`: the most appends one writer keeps claimed and undelivered (EG5.1); Logkeeper's
    /// default (16) when `None`. Logkeeper bounds it at 1024, and [`LogTier::new`] refuses a deeper one.
    pub pipeline_depth: Option<NonZeroUsize>,
    /// Writes a single-owner writer may hold in one burst across its pending batches.
    pub burst_capacity: NonZeroUsize,
}

impl Default for Scale {
    fn default() -> Self {
        Self {
            node_buckets: NonZeroUsize::new(NODE_BUCKETS).expect("positive default bucket count"),
            witness_reuse: WITNESS_REUSE,
            pipeline_depth: None,
            burst_capacity: crate::append_capacity::DEFAULT_BURST_CAPACITY,
        }
    }
}

impl Scale {
    /// Clock and append-pipeline policy for the clients that share this directory.
    pub fn log_config(&self, mut config: LogConfig) -> LogConfig {
        config.witness_reuse = self.witness_reuse;
        if let Some(depth) = self.pipeline_depth {
            config.pipeline_depth = depth.get();
        }
        config
    }
}

/// The keeper transport's own deadline on one call (`logkeeper_net`'s `CALL_TIMEOUT`, which it does not export).
const KEEPER_TRANSPORT_CALL: Duration = Duration::from_secs(30);

/// The longest [`LogConfig::call_timeout`] a tier accepts: 10 s. Logkeeper's client gives a held advance read up to
/// [`MAX_ADVANCE_HOLD_MS`] of hold and then `call_timeout` (`KeeperIo::call_within`), and the keeper transport ends any
/// call after [`KEEPER_TRANSPORT_CALL`]; past this bound a held read the keeper answers late would end as a transport
/// timeout rather than as the keeper's answer.
pub const MAX_CALL_TIMEOUT: Duration =
    KEEPER_TRANSPORT_CALL.saturating_sub(Duration::from_millis(MAX_ADVANCE_HOLD_MS as u64));

/// Why [`LogTier::new`] refuses its configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TierRefusal {
    /// `config.quiet` is not the cell's `q` of `quiet_ms`, or `q` is zero.
    Quiet { quiet: Duration, quiet_ms: u64 },
    /// `config.call_timeout` is over [`MAX_CALL_TIMEOUT`].
    CallTimeout { call_timeout: Duration },
    /// Logkeeper's own [`LogConfig::validate`] refused the configuration.
    Config(String),
}

impl std::fmt::Display for TierRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Quiet { quiet, quiet_ms } => write!(f, "the writer silence {quiet:?} is not the cell's q of {quiet_ms} ms"),
            Self::CallTimeout { call_timeout } => write!(
                f, "the keeper call timeout {call_timeout:?} is over {MAX_CALL_TIMEOUT:?}: a held read and its call would outlast the keeper transport's {KEEPER_TRANSPORT_CALL:?}",
            ),
            Self::Config(reason) => f.write_str(reason),
        }
    }
}

impl std::error::Error for TierRefusal {}

/// The cell's zones, where a node reads keeper hints: nothing lists them (SCALE-v1.1 S8), so a node is told them.
/// At least one, each named, sorted and without duplicates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Zones(Vec<Zone>);

impl Zones {
    /// `None` for no zone or an unnamed one.
    pub fn new(zones: impl IntoIterator<Item = String>) -> Option<Self> {
        let mut zones: Vec<Zone> = zones.into_iter().map(Zone::new).collect::<Option<_>>()?;
        if zones.is_empty() {
            return None;
        }
        zones.sort();
        zones.dedup();
        Some(Self(zones))
    }

    pub fn names(&self) -> &[Zone] {
        &self.0
    }
}

/// How the tier places new segments across its pool clients.
pub enum Placement {
    Static(Vec<Member>),
    Hints(Arc<KeeperDirectory>),
}

/// Process-level keeper boundary carried in `rtdb-host::Providers`: the process's [`KeeperPort`]
/// and its [`Placement`] source; `rtdb-host::assemble` builds [`LogTier`] from it (Pass O §2, N28(b)).
pub struct KeeperBoundary {
    pub port: Arc<dyn KeeperPort>,
    pub placement: Placement,
}

impl KeeperBoundary {
    pub fn new(port: Arc<dyn KeeperPort>, placement: Placement) -> Self {
        Self { port, placement }
    }
}

/// Passive: one authenticated client and its scoped head-register adapter.
pub struct LogTier {
    port: Arc<dyn KeeperPort>,
    registers: Arc<ScopedHeadRegisters>,
    root_time: Option<RootTime>,
    placement: Placement,
    cell: CellId,
    domain: DomainId,
    pool: PoolId,
    config: LogConfig,
    verifier: Arc<dyn IdentityVerifier>,
    /// Where every pool's log client keeps each segment's data key `K_S`, wrapped under the pool's KEK (IDEAL §0.1).
    segment_keys: Arc<dyn SegmentKeys>,
    /// What every client fetches a checkpoint's root through when it verifies one.
    roots: Arc<dyn RootFetch>,
    client: Mutex<Option<Arc<Log>>>,
}

impl LogTier {
    /// Segments through `port` under `placement`, heads in `registers`, written under `config`, fence certificates checked
    /// under `verifier` ([`ca_verifier`] in production), segment keys in `segment_keys`, and checkpoint roots fetched
    /// through `roots`. `config.quiet` must be the cell's `q` of `quiet_ms`, the keepers' own, and more than zero, and
    /// `config.call_timeout` at most [`MAX_CALL_TIMEOUT`]; otherwise the tier is refused with its [`TierRefusal`].
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        port: Arc<dyn KeeperPort>,
        registers: Arc<dyn Objects>,
        placement: Placement,
        cell: CellId,
        domain: DomainId,
        pool: PoolId,
        quiet_ms: u64,
        config: LogConfig,
        verifier: Arc<dyn IdentityVerifier>,
        segment_keys: Arc<dyn SegmentKeys>,
        roots: Arc<dyn RootFetch>,
    ) -> Result<Self, TierRefusal> {
        if config.quiet.as_millis() != u128::from(quiet_ms) || quiet_ms == 0 {
            return Err(TierRefusal::Quiet { quiet: config.quiet, quiet_ms });
        }
        if config.call_timeout > MAX_CALL_TIMEOUT {
            return Err(TierRefusal::CallTimeout { call_timeout: config.call_timeout });
        }
        config.validate().map_err(TierRefusal::Config)?;
        Ok(Self {
            port, registers: Arc::new(ScopedHeadRegisters::new(registers)), placement, cell, domain, pool, config, verifier, segment_keys, roots,
            root_time: None, client: Mutex::default(),
        })
    }

    /// Refreshes the client's keeper placement and the shared discovery from its zone hints.
    pub async fn refresh_keepers(&self) -> io::Result<usize> {
        let Placement::Hints(directory) = &self.placement else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "keeper refresh requires hint placement"));
        };
        let log = self.log()?;
        directory.refresh(&log).await
    }

    /// The segment lifetime every client of this tier rolls segments within.
    pub fn segment_lifetime(&self) -> std::time::Duration {
        self.config.segment_lifetime
    }

    pub fn with_root_time(mut self, root_time: RootTime) -> Self {
        self.root_time = Some(root_time);
        self
    }

    pub fn with_feed_key_lookup(mut self, lookup: Arc<dyn crate::scoped_head::FeedKeyLookup>) -> Self {
        Arc::get_mut(&mut self.registers).expect("the tier has not opened a log").feed_keys = Some(lookup);
        self
    }

    pub fn scoped_heads(&self) -> Arc<ScopedHeadRegisters> { Arc::clone(&self.registers) }

    /// Returns the same client for every database address this node serves.
    /// The client uses its own pool to authorize writes and its domain to authorize segment reads.
    pub fn log(&self) -> io::Result<Arc<Log>> {
        let mut stored = self.client.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(log) = stored.as_ref() {
            return Ok(Arc::clone(log));
        }
        let keepers = KeeperSet::new(match &self.placement {
            Placement::Static(members) => members.clone(),
            Placement::Hints(_) => Vec::new(),
        });
        let client = Log::new(
            Arc::clone(&self.port), self.registers.clone(), Arc::clone(&self.segment_keys), keepers, self.cell.clone(),
            self.domain.clone(), self.pool.clone(), self.config.clone(), Arc::clone(&self.verifier), Arc::clone(&self.roots),
        ).map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
        let client = Arc::new(client);
        self.registers.bind_log(&client, Scope { cell: self.cell.clone(), pool: self.pool.clone() }, self.root_time);
        *stored = Some(Arc::clone(&client));
        Ok(client)
    }
}

#[cfg(test)]
mod tests;

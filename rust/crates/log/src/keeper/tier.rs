//! One node's Logkeeper client, bound to its authenticated pool and storage domain.
//!
//! Logkeeper's log client keeps, per segment its own seal installed, the state a held writer and a seal over it share,
//! so a process holds one client for its life: [`LogTier::log`] hands out that one client.

#[path = "tier_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tier_step;
#[path = "tier_w33_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tier_w33_step;

use std::{
    io,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};

use logkeeper::{
    KeeperDirectory, KeeperPort, KeeperSet, Log, LogConfig, NODE_BUCKETS, NodePorts, Objects,
};
use logkeeper_contract::{CellId, EvidenceVerifier, KeyDigest, LocalSingleKeeperVerifier, MAX_ADVANCE_HOLD_MS, Member, PoolId, Refusal, Replication, RootFetch, Scope, SegmentKeys, Zone};

use crate::scoped_head::{RootTime, ScopedHeadRegisters, read_error};

/// How much of the cell's keeper hints a node reads and how many appends its writers keep in flight. A
/// zone's hint buckets split as it grows, so no bucket count is configured.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scale {
    /// `b`: the hash points of each zone a node reads, one leaf each.
    pub node_buckets: NonZeroUsize,
    /// `LogConfig::pipeline_depth`: the most appends one writer keeps claimed and undelivered (EG5.1); Logkeeper's
    /// default (16) when `None`. Logkeeper bounds it at 1024, and [`LogTier::new`] refuses a deeper one.
    pub pipeline_depth: Option<NonZeroUsize>,
    /// Writes a single-owner writer may hold in one burst across its pending batches.
    pub burst_capacity: NonZeroUsize,
}

impl Default for Scale {
    fn default() -> Self {
        Self {
            node_buckets: const { NonZeroUsize::new(NODE_BUCKETS).unwrap() },
            pipeline_depth: None,
            burst_capacity: crate::append_capacity::DEFAULT_BURST_CAPACITY,
        }
    }
}

/// `LogConfig::store_timeout`: the longest one head read or one read of a writer's key takes. The key home asks its
/// second bucket after 5 s without an answer of the first, so this leaves the second 10 s.
pub const STORE_TIMEOUT: Duration = Duration::from_secs(tier_step::store_seconds(5, 10));

/// `LogConfig::lane_bytes`: how far one keeper may be behind a writer's appends before the writer waits for it, and then
/// goes on without it.
pub const LANE_BYTES: u64 = tier_step::mebibytes(64);

/// `LogConfig::append_memory`: the appends that all writers of a process hold. A node, a worker and a follower each open
/// one [`LogTier`] and so one client. The real memory is at most four times this with three keepers, thus 1 GiB. That is
/// the quarter of a node's 4 GiB task that its `memoryLimitBytes` leaves free (`aws/terraform/rtdb-pool/main.tf`).
pub const APPEND_MEMORY: u64 = tier_step::append_budget(4096);

impl Scale {
    /// Append-pipeline policy for the clients that share this directory.
    pub fn log_config(&self, mut config: LogConfig) -> LogConfig {
        config.store_timeout = STORE_TIMEOUT;
        config.lane_bytes = LANE_BYTES;
        config.append_memory = APPEND_MEMORY;
        config.pipeline_depth = tier_step::pipeline_depth(self.pipeline_depth.map(NonZeroUsize::get), config.pipeline_depth);
        config
    }
}

/// The keeper transport's own deadline on one call (`logkeeper_net`'s `CALL_TIMEOUT`, which it does not export).
const KEEPER_TRANSPORT_CALL: Duration = Duration::from_secs(30);

/// The longest [`LogConfig::call_timeout`] a tier accepts: 5 s, Logkeeper's own bound, because an operator who changes
/// the keeper admission waits that long for a call in flight. It also keeps a held read inside the transport's deadline:
/// Logkeeper's client gives a held advance read up to
/// [`MAX_ADVANCE_HOLD_MS`] of hold and then `call_timeout` (`KeeperIo::call_within`), and the keeper transport ends any
/// call after [`KEEPER_TRANSPORT_CALL`]; past this bound a held read the keeper answers late would end as a transport
/// timeout rather than as the keeper's answer.
pub const MAX_CALL_TIMEOUT: Duration = Duration::from_secs(logkeeper_law::LONGEST_CALL_SECS as u64);

const _: () = assert!(
    tier_step::transport_covers(MAX_CALL_TIMEOUT.as_millis(), MAX_ADVANCE_HOLD_MS as u128, KEEPER_TRANSPORT_CALL.as_millis()),
    "a held read and its call end before the keeper transport ends them",
);

/// Why [`LogTier::new`] refuses its configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TierRefusal {
    /// `config.quiet` is not the cell's `q` of `quiet_ms`, or `q` is zero.
    Quiet { quiet: Duration, quiet_ms: u64 },
    /// `config.call_timeout` is over [`MAX_CALL_TIMEOUT`].
    CallTimeout { call_timeout: Duration },
    /// Logkeeper's own [`LogConfig::validate`] refused the configuration.
    Config(String),
    /// The local client's certificate is outside the tier's data pool.
    LocalScope,
}

impl std::fmt::Display for TierRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Quiet { quiet, quiet_ms } => write!(f, "the writer silence {quiet:?} is not the cell's q of {quiet_ms} ms"),
            Self::CallTimeout { call_timeout } => write!(
                f, "the keeper call timeout {call_timeout:?} is over {MAX_CALL_TIMEOUT:?}, the longest that a change of the keeper admission waits for",
            ),
            Self::Config(reason) => f.write_str(reason),
            Self::LocalScope => f.write_str("the local keeper identity must certify the log tier's cell and data pool"),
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
        if !tier_step::has_zones(zones.len()) {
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

/// Process-level keeper boundary carried in `rtdb-host::Providers`; the host builds [`LogTier`] from it.
pub enum KeeperBoundary {
    Reader(super::read_only::Reader),
    Standard { port: Arc<dyn KeeperPort>, placement: Placement },
    LocalSingleKeeper { identity: logkeeper_net::NodeIdentity, directory: Arc<KeeperDirectory> },
}

impl KeeperBoundary {
    pub fn standard(port: Arc<dyn KeeperPort>, placement: Placement) -> Self {
        Self::Standard { port, placement }
    }

    /// The authenticated client of this boundary, for the requests that Logkeeper's log does not send itself.
    pub(crate) fn port(&self) -> Arc<dyn KeeperPort> {
        match self {
            Self::Reader(reader) => Arc::clone(&reader.port),
            Self::Standard { port, .. } => Arc::clone(port),
            Self::LocalSingleKeeper { identity, directory } => Arc::new(logkeeper::TransportPort::new(
                logkeeper_net::connect_loopback(identity.clone(), directory.discovery().clone()),
            )),
        }
    }

    pub fn key(&self) -> KeyDigest {
        match self {
            Self::Reader(reader) => reader.port.key(),
            Self::Standard { port, .. } => port.key(),
            Self::LocalSingleKeeper { identity, .. } => identity.caller().key,
        }
    }

    /// How the keepers of this boundary replicate. A local identity is refused unless it certifies exactly this scope.
    fn replication_in(&self, cell: &CellId, pool: &PoolId) -> Result<Replication, TierRefusal> {
        let (local_cell, local_pool) = match self {
            Self::Standard { .. } => return Ok(Replication::Standard),
            Self::Reader(reader) => {
                let Some(local) = &reader.local else { return Ok(Replication::Standard) };
                (&local.cell, local.pool.as_ref())
            }
            Self::LocalSingleKeeper { identity, .. } => {
                let caller = identity.caller();
                (&caller.cell, caller.pool())
            }
        };
        if !tier_w33_step::is_own_scope(local_cell == cell, local_pool == Some(pool)) {
            return Err(TierRefusal::LocalScope);
        }
        Ok(Replication::LocalSingleKeeper)
    }

    /// The verifier for RTDB's checks over this boundary's client evidence.
    pub fn verifier(&self, standard: Arc<dyn EvidenceVerifier>) -> Arc<dyn EvidenceVerifier> {
        match self {
            Self::Reader(reader) => reader.local.as_ref().map_or(standard, |local| Arc::clone(&local.verifier)),
            Self::Standard { .. } => standard,
            Self::LocalSingleKeeper { identity, .. } => {
                Arc::new(LocalSingleKeeperVerifier::new(Arc::new(identity.identity_verifier())))
            }
        }
    }
}

/// Passive: one authenticated client and its scoped head-register adapter.
pub struct LogTier {
    keepers: KeeperBoundary,
    inspection: Option<logkeeper::KeeperInspection>,
    registers: Arc<ScopedHeadRegisters>,
    root_time: Option<RootTime>,
    cell: CellId,
    pool: PoolId,
    config: LogConfig,
    verifier: Arc<dyn EvidenceVerifier>,
    /// Where every pool's log client keeps each segment's data key `K_S`, wrapped under the pool's KEK (IDEAL §0.1).
    segment_keys: Arc<dyn SegmentKeys>,
    /// What every client fetches a checkpoint's root through when it verifies one.
    roots: Arc<dyn RootFetch>,
    /// The effects every client of this tier is constructed with.
    ports: NodePorts,
    client: Mutex<Option<Arc<Log>>>,
    pub(crate) clocks: Arc<crate::database_scope::PoolClocks>,
}

/// The Logkeeper client's effects drawn from a node's `effects`: its entropy and its wall clock.
pub fn node_ports(effects: &rtdb_effects::Effects) -> NodePorts {
    NodePorts {
        monotonic: Arc::clone(effects.monotonic()),
        entropy: Arc::clone(effects.entropy()),
        wall: Arc::clone(effects.wall()),
    }
}

impl LogTier {
    /// Segments through `keepers`, heads in `registers`, written under `config`, fence certificates checked
    /// under `verifier`, which in production holds the CAs of the cell's trust bundle, segment keys in `segment_keys`, and checkpoint roots fetched
    /// through `roots`, every client constructed with `ports` ([`node_ports`]). `config.quiet` must be the cell's `q` of `quiet_ms`, the keepers' own, and more than zero, and
    /// `config.call_timeout` at most [`MAX_CALL_TIMEOUT`]; otherwise the tier is refused with its [`TierRefusal`].
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        keepers: KeeperBoundary,
        registers: Arc<dyn Objects>,
        cell: CellId,
        pool: PoolId,
        quiet_ms: u64,
        config: LogConfig,
        verifier: Arc<dyn EvidenceVerifier>,
        segment_keys: Arc<dyn SegmentKeys>,
        roots: Arc<dyn RootFetch>,
        ports: NodePorts,
    ) -> Result<Self, TierRefusal> {
        if config.quiet != Duration::from_millis(quiet_ms) || quiet_ms == 0 {
            return Err(TierRefusal::Quiet { quiet: config.quiet, quiet_ms });
        }
        if !tier_w33_step::call_ends_in_time(config.call_timeout.as_nanos(), MAX_CALL_TIMEOUT.as_nanos()) {
            return Err(TierRefusal::CallTimeout { call_timeout: config.call_timeout });
        }
        config.validate().map_err(TierRefusal::Config)?;
        let replication = keepers.replication_in(&cell, &pool)?;
        let (inspection, registers, segment_keys) = match &keepers {
            KeeperBoundary::Reader(_) =>
                (None, super::read_only::for_reader(registers), super::read_keys::for_reader(segment_keys)),
            KeeperBoundary::Standard { .. } | KeeperBoundary::LocalSingleKeeper { .. } =>
                (Some(logkeeper::KeeperInspection::new(keepers.port())), registers, segment_keys),
        };
        let mut registers = ScopedHeadRegisters::new(registers);
        registers.replication = replication;
        Ok(Self {
            inspection,
            keepers, registers: Arc::new(registers), cell, pool, config, verifier, segment_keys, roots,
            root_time: None, ports, client: Mutex::default(), clocks: Arc::default(),
        })
    }

    /// Refreshes the client's keeper placement and the shared discovery from its zone hints.
    pub async fn refresh_keepers(&self) -> Result<usize, Refusal> {
        let directory = tier_step::refresh_source(match &self.keepers {
            KeeperBoundary::Reader(reader) => match &reader.placement {
                Placement::Hints(directory) => Some(directory),
                Placement::Static(_) => None,
            },
            KeeperBoundary::Standard { placement: Placement::Hints(directory), .. }
            | KeeperBoundary::LocalSingleKeeper { directory, .. } => Some(directory),
            KeeperBoundary::Standard { placement: Placement::Static(_), .. } => None,
        }).map_err(|()| Refusal::InvalidBasis)?;
        let log = self.log().map_err(|_| Refusal::Corrupted)?;
        directory.refresh(&log).await.map_err(read_error)
    }

    pub fn with_root_time(mut self, root_time: RootTime) -> Self {
        self.root_time = Some(root_time);
        self
    }

    #[allow(clippy::expect_used, reason = "It runs while the node is built, before a log or a head read shares the registers.")]
    pub fn with_frame_facts(mut self, facts: &'static dyn rtdb_history::frame_facts::FrameFacts) -> Self {
        Arc::get_mut(&mut self.registers).expect("the tier has not opened a log").facts = facts;
        self
    }

    #[allow(clippy::expect_used, reason = "It runs while the node is built, before a log or a head read shares the registers.")]
    pub fn with_feed_key_lookup(mut self, lookup: Arc<dyn crate::scoped_head::FeedKeyLookup>) -> Self {
        Arc::get_mut(&mut self.registers).expect("the tier has not opened a log").feed_keys = Some(lookup);
        self
    }

    pub(crate) fn keeper_inspection(&self, scope: &Scope) -> Option<logkeeper::KeeperInspection> {
        let inspection = self.inspection.as_ref()?;
        tier_w33_step::is_own_scope(self.cell == scope.cell, self.pool == scope.pool).then(|| inspection.clone())
    }

    /// Host jobs over this tier use the same timeline as its client.
    pub fn monotonic(&self) -> &dyn bijection_effects::Monotonic { self.ports.monotonic.as_ref() }

    pub(crate) fn quiet(&self) -> Duration { self.config.quiet }

    pub fn scoped_heads(&self) -> Arc<ScopedHeadRegisters> { Arc::clone(&self.registers) }

    /// Returns the same client for every database address this node serves.
    /// The client uses its own pool to authorize writes and its domain to authorize segment reads.
    pub fn log(&self) -> io::Result<Arc<Log>> {
        let mut stored = self.client.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(log) = stored.as_ref() {
            return Ok(Arc::clone(log));
        }
        let standard = |port: &Arc<dyn KeeperPort>, placement: &Placement| {
            let keepers = KeeperSet::new(tier_step::initial_members(match placement {
                Placement::Static(members) => Some(members.clone()),
                Placement::Hints(_) => None,
            }));
            Log::new(
                Arc::clone(port), self.registers.clone(), Arc::clone(&self.segment_keys), keepers, self.cell.clone(),
                self.pool.clone(), self.config.clone(), Arc::clone(&self.verifier), Arc::clone(&self.roots),
                self.ports.clone(),
            )
        };
        let client = match &self.keepers {
            KeeperBoundary::Reader(reader) => match &reader.local {
                None => standard(&reader.port, &reader.placement),
                Some(local) => Log::new_in_process(
                    Arc::clone(&reader.port), self.registers.clone(), Arc::clone(&self.segment_keys),
                    KeeperSet::new(Vec::new()), self.cell.clone(), self.pool.clone(), self.config.clone(),
                    Arc::clone(&local.verifier), Arc::clone(&self.roots), self.ports.clone(),
                ),
            }.map(Log::without_maintenance),
            KeeperBoundary::Standard { port, placement } => standard(port, placement),
            KeeperBoundary::LocalSingleKeeper { identity, directory } => Log::new_local_single_keeper(
                identity.clone(), directory.discovery().clone(), self.registers.clone(), Arc::clone(&self.segment_keys),
                KeeperSet::new(Vec::new()), self.config.clone(), Arc::clone(&self.roots), self.ports.clone(),
            ),
        }.map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
        let client = Arc::new(client);
        self.registers.bind_log(&client, Scope { cell: self.cell.clone(), pool: self.pool.clone() }, self.root_time)
            .map_err(|_| io::Error::other("the head register is already bound"))?;
        *stored = Some(Arc::clone(&client));
        Ok(client)
    }
}

#[cfg(test)]
mod tests;

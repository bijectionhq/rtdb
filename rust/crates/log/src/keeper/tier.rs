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

use {bijection_effects::Monotonic, bijection_object_store::Objects, logkeeper::{KeeperPort, KeeperSet, Log, LogConfig, NODE_BUCKETS, NodePorts}};
use {logkeeper_contract::{EvidenceVerifier, KeyDigest, Member, Replication, Zone}, logkeeper_proto::{Cause, SegmentKeys}};
use rtdb_domain::{names::CellName, placement::{PoolId, Scope}};

#[cfg(any(test, feature = "stream"))]
use {logkeeper::KeeperDirectory, logkeeper_proto::LocalSingleKeeperVerifier, crate::scoped_head::read_error};

use crate::log_address;
use crate::scoped_head::{LogRecords, ScopedHeadRegisters};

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

/// `LogConfig::memory`: all bytes that one Logkeeper client holds, the encoded copy for each keeper included. A node, a
/// worker and a follower each open one [`LogTier`] and so one client. This is the quarter of a node's 4 GiB task that its
/// `memoryLimitBytes` leaves free (`aws/terraform/rtdb-pool/main.tf`).
pub const LOG_MEMORY: u64 = 1 << 30;

impl Scale {
    /// Append-pipeline policy for the clients that share this directory.
    pub fn log_config(&self, mut config: LogConfig) -> LogConfig {
        config.memory = LOG_MEMORY;
        config.pipeline_depth = tier_step::pipeline_depth(self.pipeline_depth.map(NonZeroUsize::get), config.pipeline_depth);
        config
    }
}

/// The longest [`LogConfig::call_timeout`] a tier accepts: 5 s, Logkeeper's own bound, because an operator who changes
/// the keeper admission waits that long for a call in flight.
pub const MAX_CALL_TIMEOUT: Duration = Duration::from_secs(logkeeper_law::LONGEST_CALL_SECS as u64);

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
    #[cfg(any(test, feature = "stream"))]
    Hints(Arc<KeeperDirectory>),
}

/// Process-level keeper boundary carried in `rtdb-host::Providers`; the host builds [`LogTier`] from it.
pub enum KeeperBoundary {
    Reader(super::read_only::Reader),
    Standard { port: Arc<dyn KeeperPort>, placement: Placement },
    #[cfg(any(test, feature = "stream"))]
    LocalSingleKeeper { identity: logkeeper_net::NodeIdentity, directory: Arc<KeeperDirectory>, runtime: Arc<dyn Monotonic>, wall: Arc<dyn bijection_effects::WallClock> },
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
            #[cfg(any(test, feature = "stream"))]
            Self::LocalSingleKeeper { identity, directory, runtime, wall } => Arc::new(logkeeper::TransportPort::new(
                logkeeper_net::connect_loopback(identity.clone(), directory.discovery().clone(), Arc::clone(runtime), Arc::clone(wall)),
                Arc::new(identity.clone()),
            )),
        }
    }

    pub fn key(&self) -> KeyDigest {
        match self {
            Self::Reader(reader) => reader.port.key(),
            Self::Standard { port, .. } => port.key(),
            #[cfg(any(test, feature = "stream"))]
            Self::LocalSingleKeeper { identity, .. } => identity.caller().key,
        }
    }

    /// How the keepers of this boundary replicate. A local identity is refused unless it certifies exactly this scope.
    fn replication_in(&self, cell: &CellName, pool: &PoolId) -> Result<Replication, TierRefusal> {
        let (cluster, group) = match self {
            Self::Standard { .. } => return Ok(Replication::Standard),
            Self::Reader(reader) => {
                let Some(local) = &reader.local else { return Ok(Replication::Standard) };
                (&local.cluster, local.group.as_ref())
            }
            #[cfg(any(test, feature = "stream"))]
            Self::LocalSingleKeeper { identity, .. } => {
                let caller = identity.caller();
                (&caller.cluster, caller.group())
            }
        };
        if !tier_w33_step::is_own_scope(*cluster == log_address::cluster(cell), group == Some(&log_address::group_id(pool))) {
            return Err(TierRefusal::LocalScope);
        }
        Ok(Replication::LocalSingleKeeper)
    }

    /// The verifier for RTDB's checks over this boundary's client evidence.
    pub fn verifier(&self, standard: Arc<dyn EvidenceVerifier>) -> Arc<dyn EvidenceVerifier> {
        match self {
            Self::Reader(reader) => reader.local.as_ref().map_or(standard, |local| Arc::clone(&local.verifier)),
            Self::Standard { .. } => standard,
            #[cfg(any(test, feature = "stream"))]
            Self::LocalSingleKeeper { identity, .. } => {
                Arc::new(LocalSingleKeeperVerifier::new(Arc::new(identity.identity_verifier())))
            }
        }
    }
}

/// What makes a Logkeeper client of this node over a head register: the keepers, the keys and the settings, which every client
/// of the node shares.
#[derive(Clone)]
struct ClientParts {
    keepers: Arc<KeeperBoundary>,
    /// Where every pool's log client keeps each segment's data key `K_S`, wrapped under the pool's KEK (IDEAL §0.1).
    segment_keys: Arc<dyn SegmentKeys>,
    cell: CellName,
    pool: PoolId,
    config: LogConfig,
    verifier: Arc<dyn EvidenceVerifier>,
    /// The effects every client of this tier is constructed with.
    ports: NodePorts,
}

impl ClientParts {
    /// A client over `register`. With keepers from hints it can place no segment until the host has refreshed them.
    fn client(&self, register: Arc<dyn Objects>) -> Result<Log, String> {
        let (cluster, group) = (log_address::cluster(&self.cell), log_address::group_id(&self.pool));
        let standard = |port: &Arc<dyn KeeperPort>, placement: &Placement| {
            let keepers = KeeperSet::new(tier_step::initial_members(match placement {
                Placement::Static(members) => Some(members.clone()),
                #[cfg(any(test, feature = "stream"))]
                Placement::Hints(_) => None,
            }));
            Log::new(
                Arc::clone(port), Arc::clone(&register), Arc::clone(&self.segment_keys), keepers, cluster.clone(), group.clone(),
                self.config.clone(), Arc::clone(&self.verifier), self.ports.clone(),
            )
        };
        match self.keepers.as_ref() {
            KeeperBoundary::Reader(reader) => match &reader.local {
                None => standard(&reader.port, &reader.placement),
                Some(local) => Log::new_in_process(
                    Arc::clone(&reader.port), Arc::clone(&register), Arc::clone(&self.segment_keys), KeeperSet::new(Vec::new()),
                    cluster.clone(), group.clone(), self.config.clone(), Arc::clone(&local.verifier), self.ports.clone(),
                ),
            }.map(Log::without_maintenance),
            KeeperBoundary::Standard { port, placement } => standard(port, placement),
            #[cfg(any(test, feature = "stream"))]
            KeeperBoundary::LocalSingleKeeper { identity, directory, .. } => Log::new_local_single_keeper(
                identity.clone(), directory.discovery().clone(), Arc::clone(&register), Arc::clone(&self.segment_keys),
                KeeperSet::new(Vec::new()), self.config.clone(), self.ports.clone(),
            ),
        }
    }

    /// The hints that name the keepers of these clients, or none for a configured set.
    #[cfg(any(test, feature = "stream"))]
    fn directory(&self) -> Option<&Arc<KeeperDirectory>> {
        match self.keepers.as_ref() {
            KeeperBoundary::Reader(super::read_only::Reader { placement: Placement::Hints(directory), .. })
            | KeeperBoundary::Standard { placement: Placement::Hints(directory), .. }
            | KeeperBoundary::LocalSingleKeeper { directory, .. } => Some(directory),
            KeeperBoundary::Reader(super::read_only::Reader { placement: Placement::Static(_), .. })
            | KeeperBoundary::Standard { placement: Placement::Static(_), .. } => None,
        }
    }

    /// The client of one restore over its staged head. It asks the hints for its keepers first, because it is new, and it
    /// retires nothing: the live log does that.
    async fn staged(self, register: Arc<dyn Objects>) -> Result<Arc<Log>, Cause> {
        let log = self.client(register).map_err(|_| Cause::InvalidBasis)?.without_maintenance();
        #[cfg(any(test, feature = "stream"))]
        if let Some(directory) = self.directory() {
            directory.refresh(&log).await.map_err(read_error)?;
        }
        Ok(Arc::new(log))
    }
}

/// Passive: one authenticated client and its scoped head-register adapter.
pub struct LogTier {
    parts: ClientParts,
    inspection: Option<logkeeper::KeeperInspection>,
    registers: Arc<ScopedHeadRegisters>,
    records: LogRecords,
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
    /// under `verifier`, which in production holds the CAs of the cell's trust bundle, and segment keys in `segment_keys`, every client constructed with `ports` ([`node_ports`]). `config.quiet` must be the cell's `q` of `quiet_ms`, the keepers' own, and more than zero, and
    /// `config.call_timeout` at most [`MAX_CALL_TIMEOUT`]; otherwise the tier is refused with its [`TierRefusal`].
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        keepers: KeeperBoundary,
        registers: Arc<dyn Objects>,
        cell: CellName,
        pool: PoolId,
        quiet_ms: u64,
        config: LogConfig,
        verifier: Arc<dyn EvidenceVerifier>,
        segment_keys: Arc<dyn SegmentKeys>,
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
            KeeperBoundary::Standard { .. } =>
                (Some(logkeeper::KeeperInspection::new(keepers.port())), registers, segment_keys),
            #[cfg(any(test, feature = "stream"))]
            KeeperBoundary::LocalSingleKeeper { .. } =>
                (Some(logkeeper::KeeperInspection::new(keepers.port())), registers, segment_keys),
        };
        let mut registers = ScopedHeadRegisters::new(registers);
        registers.replication = replication;
        Ok(Self {
            inspection,
            parts: ClientParts { keepers: Arc::new(keepers), segment_keys, cell, pool, config, verifier, ports },
            registers: Arc::new(registers), records: LogRecords::Untracked, client: Mutex::default(), clocks: Arc::default(),
        })
    }

    /// Refreshes the client's keeper placement and the shared discovery from its zone hints.
    #[cfg(any(test, feature = "stream"))]
    pub async fn refresh_keepers(&self) -> Result<usize, Cause> {
        let directory = tier_step::refresh_source(self.parts.directory()).map_err(|()| Cause::InvalidBasis)?;
        let log = self.log().map_err(|_| Cause::Corrupted)?;
        directory.refresh(&log).await.map_err(read_error)
    }

    /// The records of the pool's logs are RTDB's frames, so its heads record their cuts.
    pub fn with_framed_records(mut self) -> Self {
        self.records = LogRecords::Frames;
        self
    }

    #[allow(clippy::expect_used, reason = "It runs while the node is built, before a log or a head read shares the registers.")]
    pub fn with_frame_facts(mut self, facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts) -> Self {
        Arc::get_mut(&mut self.registers).expect("the tier has not opened a log").facts = facts;
        self
    }

    pub(crate) fn keeper_inspection(&self, scope: &Scope) -> Option<logkeeper::KeeperInspection> {
        let inspection = self.inspection.as_ref()?;
        tier_w33_step::is_own_scope(self.parts.cell == scope.cell, self.parts.pool == scope.pool).then(|| inspection.clone())
    }

    pub fn shared_monotonic(&self) -> Arc<dyn bijection_effects::Monotonic> { Arc::clone(&self.parts.ports.monotonic) }

    /// Host jobs over this tier use the same timeline as its client.

    pub fn monotonic(&self) -> &dyn bijection_effects::Monotonic { self.parts.ports.monotonic.as_ref() }

    pub(crate) fn quiet(&self) -> Duration { self.parts.config.quiet }

    pub fn scoped_heads(&self) -> Arc<ScopedHeadRegisters> { Arc::clone(&self.registers) }

    /// Returns the same client for every database address this node serves.
    /// The client uses its own pool to authorize writes and its domain to authorize segment reads.
    pub fn log(&self) -> io::Result<Arc<Log>> {
        let mut stored = self.client.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(log) = stored.as_ref() {
            return Ok(Arc::clone(log));
        }
        let client = self.parts.client(self.registers.clone())
            .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
        let client = Arc::new(client);
        self.registers.bind_log(&client, Scope { cell: self.parts.cell.clone(), pool: self.parts.pool.clone() }, self.records)
            .map_err(|_| io::Error::other("the head register is already bound"))?;
        if !matches!(self.parts.keepers.as_ref(), KeeperBoundary::Reader(_)) {
            let parts = self.parts.clone();
            self.registers.bind_staging(Box::new(move |register| Box::pin(parts.clone().staged(register))))
                .map_err(|_| io::Error::other("the staging of restores is already bound"))?;
        }
        *stored = Some(Arc::clone(&client));
        Ok(client)
    }
}

#[cfg(test)]
mod tests;

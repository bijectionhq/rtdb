//! One node's Logkeeper log clients, one per pool of its cell.
//!
//! Logkeeper's log client keeps, per segment its own seal installed, the state a held writer and a seal over it share,
//! so a process holds one client per pool for its life: [`LogTier::log`] hands out that one client.

use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use logkeeper::{
    BucketDepths, HintStore, KeeperPort, KeeperSet, Log, LogConfig, MemberLookup, NODE_BUCKETS, RankedHint,
    RegisterError, RegisterStore, keeper_set_ranked, node_hints,
};
use logkeeper_contract::{BoxFuture, CellId, IdentityVerifier, KeeperId, Member, NodeId, PoolId, RootFetch, SegmentKeys, WITNESS_REUSE};
use logkeeper_net::{CaIdentityVerifier, Discovery, Transport};

/// How much of the cell's keeper hints a node reads (Logkeeper SCALE-v1.1 S6) and how long a bound on now reuses
/// witnessed time (SCALE-v1 S3). A zone's hint buckets split as it grows, so no bucket count is configured.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scale {
    /// `b`: the hash points of each zone a node reads, one leaf each.
    pub node_buckets: usize,
    /// How long `Clock::bounded_time` reuses a witnessed interval.
    pub witness_reuse: Duration,
}

impl Default for Scale {
    fn default() -> Self {
        Self { node_buckets: NODE_BUCKETS, witness_reuse: WITNESS_REUSE }
    }
}

impl Scale {
    /// `config` reading `self.node_buckets` leaves per zone and reusing witnessed time for `self.witness_reuse`.
    pub fn log_config(&self, mut config: LogConfig) -> LogConfig {
        config.node_buckets = self.node_buckets;
        config.witness_reuse = self.witness_reuse;
        config
    }
}

/// The cell's zones, where a node reads keeper hints: nothing lists them (SCALE-v1.1 S8), so a node is told them.
/// At least one, each named, sorted and without duplicates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Zones(Vec<String>);

impl Zones {
    /// `None` for no zone or an unnamed one.
    pub fn new(zones: impl IntoIterator<Item = String>) -> Option<Self> {
        let mut zones: Vec<String> = zones.into_iter().collect();
        if zones.is_empty() || zones.iter().any(String::is_empty) {
            return None;
        }
        zones.sort();
        zones.dedup();
        Some(Self(zones))
    }

    pub fn names(&self) -> &[String] {
        &self.0
    }
}

/// Where the node's keeper transport finds each keeper: the address its self-advertised hint names, at
/// `hint/<cell>/<zone>/b<prefix>/<keeper>`. There is no keeper roster, and no node reads the whole cell or lists it: a
/// refresh reads the leaves of the node's own hash points ([`LogTier::refresh_keepers`]), and a keeper outside them,
/// such as a member of a segment another node placed, is resolved by Logkeeper's [`MemberLookup`].
pub struct HintDiscovery {
    hints: Arc<dyn HintStore>,
    cell: String,
    zones: Zones,
    lookup: MemberLookup,
    /// The node's wall clock, ms since the Unix epoch: whether a resolved hint still lives, never a safety judgement.
    now_ms: fn() -> u64,
    read: Mutex<Read>,
}

/// What the node's refreshes learned: the addresses of the keepers they read, and the depth each hash point last found
/// its leaf at.
#[derive(Default)]
struct Read {
    addresses: HashMap<KeeperId, String>,
    depths: BucketDepths,
}

impl HintDiscovery {
    /// The hints of `cell`'s `zones` in `hints`, a resolved one kept while it lives by `now_ms`.
    pub fn new(hints: Arc<dyn HintStore>, cell: impl Into<String>, zones: Zones, now_ms: fn() -> u64) -> Self {
        let cell = cell.into();
        let lookup = MemberLookup::new(Arc::clone(&hints), cell.clone());
        lookup.set_zones(zones.names().to_vec());
        Self { hints, cell, zones, lookup, now_ms, read: Mutex::default() }
    }

    /// The live hints of the leaves of `node`'s `node_buckets` hash points in each zone at `now_ms` ([`node_hints`]:
    /// GETs only, `node_buckets × zones` once the depths are cached), whose addresses it keeps. A keeper read before
    /// keeps its address while it drains or is outside them: it still serves the segments it holds.
    pub async fn read(&self, node: NodeId, node_buckets: usize, now_ms: u64) -> Result<Vec<RankedHint>, RegisterError> {
        let mut depths = self.lock().depths.clone();
        let read = node_hints(self.hints.as_ref(), &self.cell, self.zones.names(), node, node_buckets, &mut depths, now_ms).await?;
        let mut learned = self.lock();
        learned.depths = depths;
        for ranked in &read {
            learned.addresses.insert(ranked.hint.keeper, ranked.hint.address.clone());
        }
        Ok(read)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Read> {
        self.read.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Discovery for HintDiscovery {
    fn locate(&self, keeper: KeeperId) -> BoxFuture<'_, io::Result<String>> {
        let known = self.lock().addresses.get(&keeper).cloned();
        Box::pin(async move {
            if let Some(address) = known {
                return Ok(address);
            }
            match self.lookup.hint(keeper, (self.now_ms)()).await {
                Ok(Some(hint)) => Ok(hint.address),
                Ok(None) => Err(io::Error::new(io::ErrorKind::NotFound, format!("keeper {:032x} advertises no live hint", keeper.0))),
                Err(error) => Err(io::Error::other(format!("keeper {:032x}'s hint: {error:?}", keeper.0))),
            }
        })
    }
}

/// The verifier of keepers' fence replies over the cell's trust anchors: the `--trust` anchors the node's own identity
/// and its peer TLS chain to. A reply verifies only under a certificate those anchors issued in the `keepers` pool,
/// naming the replying keeper, valid when the keeper signed it.
pub fn ca_verifier(trust: &rtdb_identity::Trust) -> Arc<dyn IdentityVerifier> {
    Arc::new(CaIdentityVerifier::new(trust.root_store()))
}

/// The node's mTLS transport to the keepers `discovery` locates, presenting `identity`'s certificate. The keepers derive
/// the caller's key and `{cell, pool}` from it; [`renew`] swaps the chain in place.
pub fn connect(identity: &rtdb_identity::NodeIdentity, discovery: Arc<HintDiscovery>) -> io::Result<Arc<dyn Transport>> {
    Ok(logkeeper_net::connect(crate::transport_identity(identity)?, discovery))
}

/// SPEC P6: installs a renewed certificate over the same key into the keepers' transport. Calls in flight finish on
/// their connections; new connections present the renewed chain. Writer state is untouched, because the key digest,
/// node and scope keepers derive are unchanged.
pub fn renew(transport: &dyn Transport, identity: &rtdb_identity::NodeIdentity) -> io::Result<()> {
    transport.renew(crate::transport_identity(identity)?)
}

/// One node's Logkeeper clients on the log tier of its cell, one per pool.
pub struct LogTier {
    port: Arc<dyn KeeperPort>,
    registers: Arc<dyn RegisterStore>,
    /// The keepers new segments are placed on, from the latest hints ([`LogTier::set_keepers`]).
    keepers: Mutex<KeeperSet>,
    cell: CellId,
    config: LogConfig,
    verifier: Arc<dyn IdentityVerifier>,
    /// Where every pool's log client keeps each segment's data key `K_S`, wrapped under the pool's KEK (IDEAL §0.1).
    segment_keys: Arc<dyn SegmentKeys>,
    /// What every client fetches a checkpoint's root through when it verifies one.
    roots: Arc<dyn RootFetch>,
    pools: Mutex<HashMap<PoolId, Arc<Log>>>,
}

impl LogTier {
    /// Segments through `port` on `keepers`, heads in `registers`, written under `config`, fence certificates checked
    /// under `verifier` ([`ca_verifier`] in production), segment keys in `segment_keys`, and checkpoint roots fetched
    /// through `roots`. `config.quiet` must be the cell's `q` of `quiet_ms`, the keepers' own, and more than zero.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        port: Arc<dyn KeeperPort>,
        registers: Arc<dyn RegisterStore>,
        keepers: Vec<Member>,
        cell: CellId,
        quiet_ms: u64,
        config: LogConfig,
        verifier: Arc<dyn IdentityVerifier>,
        segment_keys: Arc<dyn SegmentKeys>,
        roots: Arc<dyn RootFetch>,
    ) -> io::Result<Self> {
        let invalid = |message: String| io::Error::new(io::ErrorKind::InvalidInput, message);
        if config.quiet.as_millis() != u128::from(quiet_ms) || quiet_ms == 0 {
            return Err(invalid(format!("the writer silence {:?} is not the cell's q of {quiet_ms} ms", config.quiet)));
        }
        config.validate().map_err(invalid)?;
        Ok(Self {
            port, registers, keepers: Mutex::new(KeeperSet::new(keepers)), cell, config, verifier, segment_keys, roots,
            pools: Mutex::default(),
        })
    }

    /// Places every pool's new segments on `keepers`, in the clients already open and those opened from now on.
    /// Segments already placed keep their members.
    pub fn set_keepers(&self, keepers: KeeperSet) {
        let pools = self.pools.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        for log in pools.values() {
            log.set_keepers(keepers.clone());
        }
        *self.keepers.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = keepers;
    }

    /// Reads the leaves of this node's hash points through `discovery` at `now` (GETs only, `node_buckets × zones` in
    /// steady state, whatever the size of the cell) and places new segments on their eligible keepers, which a
    /// draining keeper is not. Returns how many are eligible.
    pub async fn refresh_keepers(&self, discovery: &HintDiscovery, now: u64) -> Result<usize, RegisterError> {
        let read = discovery.read(self.port.node(), self.config.node_buckets, now).await?;
        let eligible = read.iter().filter(|ranked| ranked.hint.eligible(now)).count();
        self.set_keepers(keeper_set_ranked(&read, now));
        Ok(eligible)
    }

    /// The segment lifetime every client of this tier rolls segments within.
    pub fn segment_lifetime(&self) -> std::time::Duration {
        self.config.segment_lifetime
    }

    /// This process's client on `pool`'s heads and segments: the same client for the process's life.
    pub fn log(&self, pool: &PoolId) -> io::Result<Arc<Log>> {
        let mut pools = self.pools.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(log) = pools.get(pool) {
            return Ok(Arc::clone(log));
        }
        let keepers = self.keepers.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
        let client = Log::new(
            Arc::clone(&self.port), Arc::clone(&self.registers), Arc::clone(&self.segment_keys), keepers, self.cell.clone(),
            pool.clone(), self.config.clone(), Arc::clone(&self.verifier), Arc::clone(&self.roots),
        ).map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
        let client = Arc::new(client);
        pools.insert(pool.clone(), Arc::clone(&client));
        Ok(client)
    }
}

#[cfg(test)]
mod tests;

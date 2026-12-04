//! One node's Logkeeper log clients, one per pool of its cell.
//!
//! Logkeeper's log client keeps, per segment its own seal installed, the state a held writer and a seal over it share,
//! so a process holds one client per pool for its life: [`LogTier::log`] hands out that one client.

use std::{
    collections::{BTreeSet, HashMap},
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use logkeeper::{
    HintStore, KeeperPort, KeeperSet, Log, LogConfig, NODE_BUCKETS, RankedHint, RegisterError, RegisterStore,
    keeper_set_ranked, node_hints,
};
use logkeeper_contract::{BoxFuture, CellId, IdentityVerifier, KeeperId, Member, NodeId, PoolId, RootFetch, SegmentKeys, WITNESS_REUSE};
use logkeeper_net::{CaIdentityVerifier, Discovery, Transport};
use logkeeper_proto::{HINT_BUCKETS, KeeperHint, hint_bucket, hint_bucket_prefix};

/// How a cell shards its keeper hints and how much of them a node reads (Logkeeper SCALE-v1 S1, S3). `hint_buckets` is
/// a cell constant: every keeper's `hints.buckets` and every node of the cell name the same one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scale {
    /// `B`: the hint buckets of each zone.
    pub hint_buckets: u32,
    /// `b`: the buckets of each zone a node reads at a refresh.
    pub node_buckets: usize,
    /// How long `Clock::bounded_time` reuses a witnessed interval.
    pub witness_reuse: Duration,
}

impl Default for Scale {
    fn default() -> Self {
        Self { hint_buckets: HINT_BUCKETS, node_buckets: NODE_BUCKETS, witness_reuse: WITNESS_REUSE }
    }
}

impl Scale {
    /// `config` reading `self.node_buckets` buckets per zone and reusing witnessed time for `self.witness_reuse`.
    pub fn log_config(&self, mut config: LogConfig) -> LogConfig {
        config.node_buckets = self.node_buckets;
        config.witness_reuse = self.witness_reuse;
        config
    }
}

/// Where the node's keeper transport finds each keeper: the address its self-advertised hint names, at
/// `hint/<cell>/<zone>/<bucket>/<keeper>`. There is no keeper roster, and no node reads the whole cell: a refresh reads
/// the node's own buckets ([`LogTier::refresh_keepers`]), and a keeper outside them, such as a member of a segment
/// another node placed, is found by reading its own hint in each zone the node has seen, one read per zone.
pub struct HintDiscovery {
    hints: Arc<dyn HintStore>,
    cell: String,
    buckets: u32,
    located: std::sync::RwLock<Located>,
}

/// The keepers' addresses the node has read, and the zones it has seen them in.
#[derive(Default)]
struct Located {
    addresses: HashMap<u128, String>,
    zones: BTreeSet<String>,
}

impl HintDiscovery {
    /// The hints of `cell` in `hints`, `buckets` to a zone.
    pub fn new(hints: Arc<dyn HintStore>, cell: impl Into<String>, buckets: u32) -> Self {
        Self { hints, cell: cell.into(), buckets, located: std::sync::RwLock::default() }
    }

    /// The live hints of `node`'s `node_buckets` buckets in each zone at `now_ms` ([`node_hints`]), whose addresses
    /// it keeps. A keeper read before keeps its address while it drains or is outside them: it still serves the
    /// segments it holds.
    pub async fn read(&self, node: NodeId, node_buckets: usize, now_ms: u64) -> Result<Vec<RankedHint>, RegisterError> {
        let read = node_hints(self.hints.as_ref(), &self.cell, node, node_buckets, self.buckets, now_ms).await?;
        let mut located = self.located.write().unwrap_or_else(|poisoned| poisoned.into_inner());
        for ranked in &read {
            located.addresses.insert(ranked.hint.keeper.0, ranked.hint.address.clone());
            located.zones.insert(ranked.hint.zone.clone());
        }
        Ok(read)
    }

    /// `keeper`'s own hint in `zone`, live or not: an expired hint's address costs a failed call, never safety.
    async fn hint_in(&self, zone: &str, keeper: KeeperId) -> io::Result<Option<KeeperHint>> {
        let key = format!("{}{:032x}", hint_bucket_prefix(&self.cell, zone, hint_bucket(keeper, self.buckets)), keeper.0);
        let bytes = self.hints.get(key).await
            .map_err(|error| io::Error::other(format!("keeper {:032x}'s hint: {error:?}", keeper.0)))?;
        Ok(bytes.and_then(|bytes| KeeperHint::decode(&bytes)).filter(|hint| hint.keeper == keeper))
    }
}

impl Discovery for HintDiscovery {
    fn locate(&self, keeper: KeeperId) -> BoxFuture<'_, io::Result<String>> {
        let (found, zones) = {
            let located = self.located.read().unwrap_or_else(|poisoned| poisoned.into_inner());
            (located.addresses.get(&keeper.0).cloned(), located.zones.clone())
        };
        Box::pin(async move {
            if let Some(address) = found {
                return Ok(address);
            }
            for zone in &zones {
                if let Some(hint) = self.hint_in(zone, keeper).await? {
                    let mut located = self.located.write().unwrap_or_else(|poisoned| poisoned.into_inner());
                    located.addresses.insert(keeper.0, hint.address.clone());
                    return Ok(hint.address);
                }
            }
            Err(io::Error::new(io::ErrorKind::NotFound, format!("keeper {:032x} advertises no hint", keeper.0)))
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

    /// Reads this node's hint buckets through `discovery` at `now` (at most `(node_buckets + 2) × zones` bucket
    /// reads and one zone listing, whatever the size of the cell) and places new segments on their eligible keepers.
    /// Returns how many are eligible.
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

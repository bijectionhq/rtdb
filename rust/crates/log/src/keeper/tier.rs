//! One node's Logkeeper log clients, one per pool of its cell.
//!
//! Logkeeper's log client keeps, per segment its own seal installed, the state a held writer and a seal over it share,
//! so a process holds one client per pool for its life: [`LogTier::log`] hands out that one client.

use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use logkeeper::{
    HintDiscovery, HintStore, KeeperDirectory, KeeperPort, KeeperSet, Log, LogConfig, MemberLookup, NODE_BUCKETS, RegisterStore,
};
use logkeeper_contract::{CellId, IdentityVerifier, KeeperId, Member, PoolId, RootFetch, SegmentKeys, WITNESS_REUSE};
use logkeeper_net::{CaIdentityVerifier, Transport};

use crate::scoped_head::{CutCodec, ScopedHeadRegisters};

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

/// The cell's keeper discovery, which every pool log's transport locates keepers through (Logkeeper's
/// [`HintDiscovery`]): the addresses its [`KeeperDirectory`]'s refreshes learn, each until its hint expires, and else
/// a [`MemberLookup`] over the same hints, which resolves a keeper outside the node's leaves, such as a member of a
/// segment another node placed. No keeper is configured, so nothing is seeded.
pub fn keeper_discovery(hints: Arc<dyn HintStore>, cell: &str, zones: &Zones) -> Arc<HintDiscovery> {
    let discovery = HintDiscovery::new(std::iter::empty::<(KeeperId, String)>())
        .with_lookup(Arc::new(MemberLookup::new(hints, cell.to_owned())));
    discovery.set_zones(zones.names().to_vec());
    Arc::new(discovery)
}

/// The cell's one keeper directory, shared by its pool logs: it reads `hints` of `cell`'s `zones` at
/// `hint/<cell>/<zone>/b<prefix>/<keeper>` (no keeper roster, and nothing listed: a refresh reads the leaves of the
/// node's own hash points) and teaches `discovery`, the one the transport locates through, what each refresh reads.
pub fn keeper_directory(hints: Arc<dyn HintStore>, cell: &str, zones: &Zones, discovery: Arc<HintDiscovery>) -> Arc<KeeperDirectory> {
    Arc::new(KeeperDirectory::new(hints, cell.to_owned(), zones.names().to_vec(), discovery))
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
    Ok(logkeeper_net::connect(super::transport_identity(identity)?, discovery))
}

/// SPEC P6: installs a renewed certificate over the same key into the keepers' transport. Calls in flight finish on
/// their connections; new connections present the renewed chain. Writer state is untouched, because the key digest,
/// node and scope keepers derive are unchanged.
pub fn renew(transport: &dyn Transport, identity: &rtdb_identity::NodeIdentity) -> io::Result<()> {
    transport.renew(super::transport_identity(identity)?)
}

/// One node's Logkeeper clients on the log tier of its cell, one per pool.
pub struct LogTier {
    port: Arc<dyn KeeperPort>,
    registers: Arc<ScopedHeadRegisters>,
    cut_codec: Option<CutCodec>,
    /// The keepers a pool's client places on until its first refresh ([`LogTier::refresh_keepers`]).
    keepers: KeeperSet,
    cell: CellId,
    config: LogConfig,
    verifier: Arc<dyn IdentityVerifier>,
    /// Where every pool's log client keeps each segment's data key `K_S`, wrapped under the pool's KEK (IDEAL §0.1).
    segment_keys: Arc<dyn SegmentKeys>,
    /// What every client fetches a checkpoint's root through when it verifies one.
    roots: Arc<dyn RootFetch>,
    pools: Mutex<HashMap<PoolId, Arc<Log>>>,
    /// The cell's keeper directory, from the first [`LogTier::refresh_keepers`]: a pool client opened after it is
    /// refreshed through it at once.
    directory: OnceLock<Arc<KeeperDirectory>>,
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
            port, registers: Arc::new(ScopedHeadRegisters::new(registers)), keepers: KeeperSet::new(keepers), cell, config, verifier, segment_keys, roots,
            cut_codec: None, pools: Mutex::default(), directory: OnceLock::new(),
        })
    }

    /// Refreshes every open pool client through the cell's `directory`, `own` (the pool the node writes) first, opening
    /// it if need be: each reads the leaves of this node's hash points (GETs only, `node_buckets × zones` in steady state,
    /// whatever the size of the cell), teaches the shared discovery their live addresses, and places new segments on
    /// their eligible keepers, which a draining keeper is not. Returns how many are eligible. From the first, a pool
    /// client opened between refreshes is refreshed through `directory` as it opens ([`LogTier::log`]).
    pub async fn refresh_keepers(&self, directory: &Arc<KeeperDirectory>, own: &PoolId) -> io::Result<usize> {
        let own = self.log(own)?;
        let eligible = directory.refresh(&own).await?;
        let others: Vec<Arc<Log>> = self.pools.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).values()
            .filter(|log| !Arc::ptr_eq(log, &own))
            .cloned()
            .collect();
        for log in others {
            directory.refresh(&log).await?;
        }
        let _ = self.directory.set(Arc::clone(directory));
        Ok(eligible)
    }

    /// The segment lifetime every client of this tier rolls segments within.
    pub fn segment_lifetime(&self) -> std::time::Duration {
        self.config.segment_lifetime
    }

    pub fn with_cut_codec(mut self, codec: CutCodec) -> Self {
        self.cut_codec = Some(codec);
        self
    }

    pub fn with_head_feed(mut self, feed: Arc<crate::head_feed::HeadFeed>) -> Self {
        Arc::get_mut(&mut self.registers).expect("the tier has not opened a log").feed = Some(feed);
        self
    }

    pub fn head_feed(&self) -> Option<Arc<crate::head_feed::HeadFeed>> { self.registers.feed.clone() }

    pub fn scoped_heads(&self) -> Arc<ScopedHeadRegisters> { Arc::clone(&self.registers) }

    /// This process's client on `pool`'s heads and segments: the same client for the process's life. A client opened
    /// once the tier has a directory is refreshed through it at once, on the caller's runtime, so it never places on
    /// the members the tier was built with; until that refresh lands it places nowhere.
    pub fn log(&self, pool: &PoolId) -> io::Result<Arc<Log>> {
        let mut pools = self.pools.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(log) = pools.get(pool) {
            return Ok(Arc::clone(log));
        }
        let directory = self.directory.get().cloned();
        let keepers = match directory {
            Some(_) => KeeperSet::new(Vec::new()),
            None => self.keepers.clone(),
        };
        let registers = Arc::new(self.registers.for_pool());
        let client = Log::new(
            Arc::clone(&self.port), registers.clone(), Arc::clone(&self.segment_keys), keepers, self.cell.clone(),
            pool.clone(), self.config.clone(), Arc::clone(&self.verifier), Arc::clone(&self.roots),
        ).map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
        let client = Arc::new(client);
        if let Some(codec) = self.cut_codec { registers.bind_log(&client, codec); }
        pools.insert(pool.clone(), Arc::clone(&client));
        if let (Some(directory), Ok(runtime)) = (directory, tokio::runtime::Handle::try_current()) {
            let opened = Arc::clone(&client);
            // A failed read leaves it to the next timed refresh.
            runtime.spawn(async move { let _ = directory.refresh(&opened).await; });
        }
        Ok(client)
    }
}

#[cfg(test)]
mod tests;

//! One node's Logkeeper log clients, one per pool of its cell.
//!
//! Logkeeper's log client keeps, per segment its own seal installed, the state a held writer and a seal over it share,
//! so a process holds one client per pool for its life: [`LogTier::log`] hands out that one client.

use std::{
    collections::HashMap,
    io,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};

use logkeeper::{
    KeeperDirectory, KeeperPort, KeeperSet, Log, LogConfig, NODE_BUCKETS, RegisterStore,
};
use logkeeper_contract::{CellId, IdentityVerifier, Member, PoolId, RootFetch, SegmentKeys, WITNESS_REUSE, Zone};
use logkeeper_net::{CaIdentityVerifier, Discovery, Transport};

use crate::scoped_head::{CutCodec, ScopedHeadRegisters};

/// How much of the cell's keeper hints a node reads (Logkeeper SCALE-v1.1 S6) and how long a bound on now reuses
/// witnessed time (SCALE-v1 S3). A zone's hint buckets split as it grows, so no bucket count is configured.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scale {
    /// `b`: the hash points of each zone a node reads, one leaf each.
    pub node_buckets: NonZeroUsize,
    /// How long `Clock::bounded_time` reuses a witnessed interval.
    pub witness_reuse: Duration,
}

impl Default for Scale {
    fn default() -> Self {
        Self { node_buckets: NonZeroUsize::new(NODE_BUCKETS).expect("positive default bucket count"), witness_reuse: WITNESS_REUSE }
    }
}

impl Scale {
    /// Clock policy for the clients that share this directory.
    pub fn log_config(&self, mut config: LogConfig) -> LogConfig {
        config.witness_reuse = self.witness_reuse;
        config
    }
}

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

/// The verifier of keepers' fence replies over the cell's trust anchors: the `--trust` anchors the node's own identity
/// and its peer TLS chain to. A reply verifies only under a certificate those anchors issued in the `keepers` pool,
/// naming the replying keeper, valid when the keeper signed it.
pub fn ca_verifier(trust: &rtdb_identity::Trust) -> Arc<dyn IdentityVerifier> {
    Arc::new(CaIdentityVerifier::new(trust.root_store()))
}

/// The node's mTLS transport to the keepers `discovery` locates, presenting `identity`'s certificate. The keepers derive
/// the caller's key and `{cell, pool}` from it; [`renew`] swaps the chain in place.
pub fn connect(identity: &rtdb_identity::NodeIdentity, discovery: Arc<dyn Discovery>) -> io::Result<Arc<dyn Transport>> {
    Ok(logkeeper_net::connect(super::transport_identity(identity)?, discovery))
}

/// SPEC P6: installs a renewed certificate over the same key into the keepers' transport. Calls in flight finish on
/// their connections; new connections present the renewed chain. Writer state is untouched, because the key digest,
/// node and scope keepers derive are unchanged.
pub fn renew(transport: &dyn Transport, identity: &rtdb_identity::NodeIdentity) -> io::Result<()> {
    transport.renew(super::transport_identity(identity)?)
}

/// How the tier places new segments across its pool clients.
pub enum Placement {
    Static(Vec<Member>),
    Hints(Arc<KeeperDirectory>),
}

/// One node's Logkeeper clients on the log tier of its cell, one per pool.
pub struct LogTier {
    port: Arc<dyn KeeperPort>,
    registers: Arc<ScopedHeadRegisters>,
    cut_codec: Option<CutCodec>,
    placement: Placement,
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
    /// Segments through `port` under `placement`, heads in `registers`, written under `config`, fence certificates checked
    /// under `verifier` ([`ca_verifier`] in production), segment keys in `segment_keys`, and checkpoint roots fetched
    /// through `roots`. `config.quiet` must be the cell's `q` of `quiet_ms`, the keepers' own, and more than zero.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        port: Arc<dyn KeeperPort>,
        registers: Arc<dyn RegisterStore>,
        placement: Placement,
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
            port, registers: Arc::new(ScopedHeadRegisters::new(registers)), placement, cell, config, verifier, segment_keys, roots,
            cut_codec: None, pools: Mutex::default(),
        })
    }

    /// Refreshes every open pool client through the cell's directory, `own` (the pool the node writes) first, opening
    /// it if need be: each reads the leaves of this node's hash points (GETs only, `node_buckets × zones` in steady state,
    /// whatever the size of the cell), teaches the shared discovery their live addresses, and places new segments on
    /// their eligible keepers. Returns how many are eligible. A pool client opened between refreshes starts a refresh
    /// when it opens ([`LogTier::log`]).
    pub async fn refresh_keepers(&self, own: &PoolId) -> io::Result<usize> {
        let Placement::Hints(directory) = &self.placement else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "keeper refresh requires hint placement"));
        };
        let (own, _) = self.open_pool(own)?;
        let eligible = directory.refresh(&own).await?;
        let others: Vec<Arc<Log>> = self.pools.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).values()
            .filter(|log| !Arc::ptr_eq(log, &own))
            .cloned()
            .collect();
        for log in others {
            directory.refresh(&log).await?;
        }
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
    /// with hint placement starts a refresh on the caller's runtime. Its placement set starts empty.
    pub fn log(&self, pool: &PoolId) -> io::Result<Arc<Log>> {
        let (client, opened) = self.open_pool(pool)?;
        if opened && let Placement::Hints(directory) = &self.placement
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let client = Arc::clone(&client);
            let directory = Arc::clone(directory);
            // A failed read leaves it to the next timed refresh.
            runtime.spawn(async move { let _ = directory.refresh(&client).await; });
        }
        Ok(client)
    }

    fn open_pool(&self, pool: &PoolId) -> io::Result<(Arc<Log>, bool)> {
        let mut pools = self.pools.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(log) = pools.get(pool) {
            return Ok((Arc::clone(log), false));
        }
        let keepers = KeeperSet::new(match &self.placement {
            Placement::Static(members) => members.clone(),
            Placement::Hints(_) => Vec::new(),
        });
        let registers = Arc::new(self.registers.for_pool());
        let client = Log::new(
            Arc::clone(&self.port), registers.clone(), Arc::clone(&self.segment_keys), keepers, self.cell.clone(),
            pool.clone(), self.config.clone(), Arc::clone(&self.verifier), Arc::clone(&self.roots),
        ).map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
        let client = Arc::new(client);
        if let Some(codec) = self.cut_codec { registers.bind_log(&client, codec); }
        pools.insert(pool.clone(), Arc::clone(&client));
        Ok((client, true))
    }
}

#[cfg(test)]
mod tests;

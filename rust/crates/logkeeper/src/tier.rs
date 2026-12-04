//! One node's Logkeeper log clients, one per pool of its cell.
//!
//! Logkeeper's log client keeps, per segment its own seal installed, the state a held writer and a seal over it share,
//! so a process holds one client per pool for its life: [`LogTier::log`] hands out that one client.

use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
};

use logkeeper::{KeeperPort, KeeperSet, Log, LogConfig, RegisterStore};
use logkeeper_contract::{BoxFuture, CellId, IdentityVerifier, KeeperId, Member, PoolId, RootFetch, SegmentKeys};
use logkeeper_net::{CaIdentityVerifier, Discovery, Transport};
use logkeeper_proto::KeeperHint;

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

impl Discovery for HintDiscovery {
    fn locate(&self, keeper: KeeperId) -> BoxFuture<'_, io::Result<String>> {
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

    /// Places every pool's new segments on `keepers`, for the clients opened from now on. Segments already placed keep
    /// their members.
    pub fn set_keepers(&self, keepers: KeeperSet) {
        *self.keepers.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = keepers;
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

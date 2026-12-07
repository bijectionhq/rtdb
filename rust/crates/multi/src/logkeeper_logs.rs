use std::{
    io,
    sync::{Arc, OnceLock, Weak},
    time::Duration,
};

use rtdb_cell::{PoolLogs, lifecycle::LifecycleLogs, pool_watch, registers::log::LogRegisters};
use rtdb_fold_persisted::placed_roots::ColdRoot;
use rtdb_writer::parent_roots::ParentRoots;
use logkeeper::{HintStore, KeeperDirectory, KeeperPort, LogConfig, TransportPort};
use logkeeper_contract::{AdvanceReplayPage, AdvanceReplayPoint, AdvanceVector, AdvanceRouting, AdvanceStream, CellId, FeedKeyRange, HeadReads, IdentityVerifier, OwnerCursor, OwnerRoute, PoolFeed, PoolId, ReadResult, Refusal, RootFetch, Scope, SegmentKeys};
use logkeeper_net::{CaIdentityVerifier, Discovery, Transport};
use rtdb_store::directory::{Pool, RegisterObjects};
use rtdb_store::ObjectStore;
use rtdb_identity::{Clock as _, NodeIdentity};
use rtdb_budget::runtime::HostClock;
use rtdb_log::{LogLimits, PoolLog};
use rtdb_log::keeper::{LogTier, Placement, Scale, Zones};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};

#[cfg(test)]
mod tests;

/// The node's keeper transport and its certificate name different keys (`LogkeeperLogs::connect`).
const WRITER_KEY_MISMATCH: &str = "rtdb.multi/writer-key-mismatch";

/// A node on keeper hints was told no zone, or an unnamed one, to read them in.
pub(crate) const NO_KEEPER_ZONES: &str = "rtdb.multi/no-keeper-zones";

/// The cell's zones a node reads keeper hints in: at least one, each named.
pub(crate) fn keeper_zones(zones: impl IntoIterator<Item = String>) -> Result<Zones> {
    Zones::new(zones).ok_or_else(|| Anomaly::incorrect(NO_KEEPER_ZONES, "A node on keeper hints needs the cell's zones, each a valid Logkeeper zone"))
}

/// The production log tier, through Logkeeper: heads in the node's registers store, segments on the cell's keepers over
/// mTLS with the node's certificate, written under the cell's limits.
///
/// Keepers are chosen from the hints they advertise themselves at `hint/<cell>/<zone>/b<prefix>/` in the registers
/// store ([`LogkeeperLogs::refresh_keepers`]), never from a configured list: a node reads the leaves of its own few hash
/// points in each of the cell's zones, a segment's members are the better loaded of two rendezvous candidates per zone
/// among their eligible hints, and the transport dials the address each hint names, learned by the cell's one
/// [`KeeperDirectory`] until its hint expires, or else looked up. A stale hint costs a failed genesis, never safety.
pub(crate) struct LogkeeperLogs {
    tier: Arc<LogTier>,
    cell_id: CellId,
    limits: LogLimits,
    verifier: Arc<dyn IdentityVerifier>,
    /// Every pool log's `RootFetch`: the domain's root objects once its opened databases give it their store
    /// (`DomainStorage::with_parent_roots`), and a database's current head for a root not yet written as an object.
    parent_roots: Arc<ParentRoots>,
    transport: Arc<dyn Transport>,
    #[cfg(test)]
    hint_registers: RegisterObjects,
    /// The pool this node writes, whose log places segments.
    own: PoolId,
}

/// How often a node re-reads the keeper hints.
const KEEPER_HINTS_EVERY: Duration = Duration::from_secs(10);

/// How long a root fetch waits on a read of a database's current head.
const ROOT_HEAD_BOUND: Duration = Duration::from_secs(5);

impl LogkeeperLogs {
    /// The node's log tier, placing segments on the keepers its cell's hints in `zones` advertise. `limits.quiet_ms`
    /// must be the keepers' own `q`.
    /// This attempts one hint refresh before returning the logs.
    /// `segment_keys` is where the log client keeps each segment's data key (IDEAL §0.1).
    pub(crate) async fn connect(
        identity: &NodeIdentity, store: Arc<dyn ObjectStore>, limits: LogLimits, scale: Scale, zones: Zones,
        segment_keys: Arc<dyn SegmentKeys>, clock: &'static dyn HostClock,
    ) -> Result<Arc<Self>> {
        let hints: Arc<dyn HintStore> = Arc::new(LogRegisters::new(RegisterObjects::new(Arc::clone(&store)), clock));
        let cell = CellId::new(identity.scope().cell)
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/cell", "The node certificate names no valid cell"))?;
        let directory = Arc::new(KeeperDirectory::new(hints, cell, zones.names().to_vec(), scale.node_buckets, []).map_err(tier_error)?);
        let transport = connect(identity, directory.discovery().clone()).map_err(tier_error)?;
        let port = Arc::new(TransportPort::new(Arc::clone(&transport)));
        // Fence certificates verify under the cell CA of `--trust`, the anchors peer TLS and this node's own identity
        // chain to.
        let logs = Self::over(identity, transport, directory, port, store, limits, scale, ca_verifier(identity.trust()), segment_keys,
            clock)?;
        if let Err(error) = logs.refresh_keepers().await {
            tracing::warn!(code = %error.code, "The keeper hints could not be read at startup; the node retries before placing a segment");
        }
        Ok(logs)
    }

    /// Re-reads the leaves of this node's hash points in the cell's keeper hints for each pool log, its own pool's
    /// first: the transport dials what they name until their hints expire, and new segments go on the eligible ones.
    /// Returns how many are eligible.
    async fn refresh_keepers(&self) -> Result<usize> {
        self.tier.refresh_keepers(&self.own).await.map_err(|error| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/keeper-hints", format!("The keeper hints could not be read: {error:?}"))
        })
    }

    /// Refreshes keeper hints until cancelled.
    /// A failed read keeps the last hints.
    pub(crate) async fn run_keepers(&self, cancellation: tokio_util::sync::CancellationToken) {
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = tokio::time::sleep(KEEPER_HINTS_EVERY) => {}
            }
            if let Err(error) = self.refresh_keepers().await {
                tracing::warn!(code = %error.code, "The keeper hints could not be read; segments go on the last ones read");
            }
        }
    }

    /// The agent seals heads as `identity.key().digest()` and Logkeeper writes geneses as `port.key()`; a node whose
    /// two disagree would lose every head it won, so it refuses to start.
    #[allow(clippy::too_many_arguments)]
    fn over(
        identity: &NodeIdentity,
        transport: Arc<dyn Transport>,
        directory: Arc<KeeperDirectory>,
        port: Arc<dyn KeeperPort>,
        store: Arc<dyn ObjectStore>,
        limits: LogLimits,
        scale: Scale,
        verifier: Arc<dyn IdentityVerifier>,
        segment_keys: Arc<dyn SegmentKeys>,
        clock: &'static dyn HostClock,
    ) -> Result<Arc<Self>> {
        if port.key() != identity.key().digest() {
            return Err(Anomaly::fault(
                WRITER_KEY_MISMATCH,
                "The keepers' transport presents a key digest other than the node certificate's",
            ));
        }
        let cell = CellId::new(identity.scope().cell)
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/cell", "The node certificate names no valid cell"))?;
        let own = PoolId::new(identity.scope().pool)
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/pool", "The node certificate names no valid pool"))?;
        // The tier takes its root fetch at construction (API-v1), and the root fetch reads a parent's head through the
        // tier: it reaches the tier through a cell set once the tier is built.
        let built: Arc<OnceLock<Weak<LogTier>>> = Arc::new(OnceLock::new());
        let parent_roots = Arc::new(match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let heads = Arc::clone(&built);
                let logs: rtdb_writer::parent_roots::ParentLogs = Arc::new(move |db| {
                    let log = heads.get()?.upgrade()?.log(&db.pool).ok()?;
                    Some(log as Arc<dyn HeadReads>)
                });
                ParentRoots::reading(runtime, logs, Arc::clone(&verifier), ROOT_HEAD_BOUND)
            }
            Err(_) => ParentRoots::cached(),
        });
        let hint_registers = RegisterObjects::new(store);
        let heads = Arc::new(LogRegisters::new(hint_registers.clone(), clock));
        let tier = LogTier::new(
            port,
            heads.clone(),
            Placement::Hints(Arc::clone(&directory)),
            cell.clone(),
            limits.quiet_ms,
            scale.log_config(LogConfig::new(Duration::from_millis(limits.quiet_ms))),
            Arc::clone(&verifier),
            segment_keys,
            Arc::clone(&parent_roots) as Arc<dyn RootFetch>,
        )
        .map_err(tier_error)?
        .with_head_feed(Arc::new(rtdb_log::head_feed::HeadFeed::new(heads)),
            move || u64::try_from(clock.unix_millis() / 1000).unwrap_or_default())
        .with_cut_codec(rtdb_log::scoped_head::CutCodec {
            frame: rtdb_tx::log_entry::frame_evidence,
            root_time: cold_root_time,
        });
        let tier = Arc::new(tier);
        let _ = built.set(Arc::downgrade(&tier));
        Ok(Arc::new(Self {
            tier,
            cell_id: cell,
            limits,
            verifier,
            parent_roots,
            transport,
            #[cfg(test)]
            hint_registers,
            own,
        }))
    }

    /// SPEC P6: installs a renewed certificate into the keepers' transport, for `Renewal::on_renew`.
    pub(crate) fn renew(&self, identity: &NodeIdentity) -> Result<()> {
        renew(self.transport.as_ref(), identity).map_err(tier_error)?;
        Ok(())
    }
}

impl PoolLogs for LogkeeperLogs {
    /// The handle on `pool`'s heads and segments, under the node certificate's `{cell, pool}` scope. Only the node's own
    /// pool is written through it (`CellLifecycle`'s `own`); another pool's handle is for reading its heads, as a pool
    /// move's successor reads the old pool's `End`: the keepers refuse its segment calls (`NotInScope`) and IAM its head
    /// writes.
    fn of(&self, pool: &Pool) -> Result<PoolLog> {
        let pool = PoolId::new(pool.as_str()).ok_or_else(||
            Anomaly::incorrect("rtdb.multi/pool", format!("{pool} is not a pool name")))?;
        let log = self.tier.log(&pool).map_err(tier_error)?;
        Ok(PoolLog::new(log, Arc::clone(&self.verifier), Some(self.limits), Scope { cell: self.cell_id.clone(), pool })
            .with_scoped_heads(self.tier.scoped_heads()))
    }
}

impl LogkeeperLogs {
    pub(crate) fn head_feed(&self) -> Option<Arc<rtdb_log::head_feed::HeadFeed>> {
        self.tier.head_feed()
    }

    pub(crate) fn lifecycle_logs(self: &Arc<Self>) -> LifecycleLogs {
        LifecycleLogs {
            pools: self.clone(),
            head_feed: self.head_feed(),
            parent_roots: Some(Arc::clone(&self.parent_roots)),
        }
    }
}

#[async_trait::async_trait]
impl pool_watch::KeeperWatch for LogkeeperLogs {
    async fn watch_routes(&self, scope: &Scope, interval: &FeedKeyRange, held: &[AdvanceStream])
        -> ReadResult<AdvanceRouting>
    {
        if scope.cell != self.cell_id || scope.pool != self.own { return Err(Refusal::NotInScope); }
        let log = self.tier.log(&scope.pool).map_err(|_| Refusal::Unreachable)?;
        log.advance_routes(interval, held).await
    }

    async fn watch_owner_tail(&self, route: &OwnerRoute, view: u64) -> ReadResult<OwnerCursor> {
        let log = self.tier.log(&route.stream.scope.pool).map_err(|_| Refusal::Unreachable)?;
        log.advance_position(&route.stream, view, &route.owners).await
    }

    async fn watch_advances(
        &self, route: &OwnerRoute, cursor: Option<&OwnerCursor>, delivered: Option<&AdvanceVector>,
        interval: &FeedKeyRange, limit: usize, view: u64,
    ) -> ReadResult<pool_watch::KeeperWatchPage> {
        let log = self.tier.log(&route.stream.scope.pool).map_err(|_| Refusal::Unreachable)?;
        let page = log.advances_from(&route.stream, view, &route.owners, cursor, delivered, interval, limit).await?;
        Ok(pool_watch::KeeperWatchPage {
            entries: page.entries.into_iter().map(|entry| {
                let evidence = entry.advance.evidence;
                pool_watch::KeeperWatchEntry {
                    encoded_bytes: evidence.genesis.bytes().len() + evidence.feed_key.as_bytes().len()
                        + logkeeper_contract::BATCH_SEAL_BYTES,
                    sequence: entry.seq, feed_key: evidence.feed_key.into(), genesis: evidence.genesis, seal: evidence.seal,
                }
            }).collect(),
            next: page.next,
            successors: page.successors,
        })
    }

    async fn watch_replay_vector(&self, cursor: &OwnerCursor) -> ReadResult<AdvanceVector> {
        let log = self.tier.log(&cursor.stream.scope.pool).map_err(|_| Refusal::Unreachable)?;
        log.advance_replay_vector(cursor).await
    }

    async fn watch_replay(
        &self, route: &OwnerRoute, view: u64, interval: &FeedKeyRange,
        after: &AdvanceVector, through: &AdvanceVector, point: Option<AdvanceReplayPoint>, limit: usize,
    ) -> ReadResult<AdvanceReplayPage> {
        let log = self.tier.log(&route.stream.scope.pool).map_err(|_| Refusal::Unreachable)?;
        log.replay_advances(&route.stream, view, &route.owners, interval, after, through, point, limit).await
    }
}

fn tier_error(error: std::io::Error) -> Anomaly {
    let category = match error.kind() {
        std::io::ErrorKind::InvalidInput => AnomalyCategory::Incorrect,
        _ => AnomalyCategory::Unavailable,
    };
    Anomaly::new(category, "rtdb.multi/log-tier", error.to_string())
}

fn cold_root_time(bytes: &[u8]) -> Option<i64> {
    let time = match ColdRoot::decode(bytes).ok()? {
        ColdRoot::Root(root) => Some(root.root_publish.t_through),
        ColdRoot::Fork(root) => root.as_of(),
        ColdRoot::Empty { .. } => None,
    };
    time.filter(|time| *time != Timestamp::MIN).map(|time| time.0)
}

/// The verifier of keepers' fence replies over the cell's trust anchors: the `--trust` anchors the node's own identity
/// and its peer TLS chain to. A reply verifies only under a certificate those anchors issued in the `keepers` pool,
/// naming the replying keeper, valid when the keeper signed it.
fn ca_verifier(trust: &rtdb_identity::Trust) -> Arc<dyn IdentityVerifier> {
    Arc::new(CaIdentityVerifier::new(trust.root_store()))
}

/// The node's mTLS transport to the keepers `discovery` locates, presenting `identity`'s certificate. The keepers derive
/// the caller's key and `{cell, pool}` from it; [`renew`] swaps the chain in place.
fn connect(identity: &rtdb_identity::NodeIdentity, discovery: Arc<dyn Discovery>) -> io::Result<Arc<dyn Transport>> {
    Ok(logkeeper_net::connect(transport_identity(identity)?, discovery))
}

/// SPEC P6: installs a renewed certificate over the same key into the keepers' transport. Calls in flight finish on
/// their connections; new connections present the renewed chain. Writer state is untouched, because the key digest,
/// node and scope keepers derive are unchanged.
fn renew(transport: &dyn Transport, identity: &rtdb_identity::NodeIdentity) -> io::Result<()> {
    transport.renew(transport_identity(identity)?)
}

/// The keepers' transport identity for an identity-lane node identity: its
/// chain and key as they stand now, and the cell's trust anchors.
fn transport_identity(identity: &rtdb_identity::NodeIdentity) -> io::Result<logkeeper_net::NodeIdentity> {
    logkeeper_net::NodeIdentity::new(
        identity.chain(),
        identity.private_key(),
        identity.trust().root_store(),
    )
}

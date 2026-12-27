//! The logs of a pool over its keepers, as a process of the cell reads and writes them ([`LogkeeperLogs`]).

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use crate::PoolLogs;
use crate::lifecycle::LifecycleLogs;
use rtdb_cell_records::feed_keys::BirthFeedKeys;
use crate::pool_feed::{AdvanceWait, FeedStanding, KeeperAdvance, KeeperAdvanceSource, RangeCursor, RangeId, RangePage, RangePageEnd,
    RangeRef, ReadRangeError, ReplayGap, ReplayOutcome, ReplaySpan};
use rtdb_domain::{names::{CellName, DomainName, PoolName}, placement::{PoolId, Scope}};
use rtdb_fold_persisted::durable_roots::ParentRoots;
use logkeeper::LogConfig;
use logkeeper_contract::{
    Cause, CommitPage, CommittedSeal, EvidenceVerifier, KeeperCommits, KeeperId, SegmentKeys, SegmentReads, StoreIncarnation,
};
use rtdb_store::register::Pool;
use rtdb_identity::{MemberCertificate, NodeIdentity};
use rtdb_effects::Effects;
use rtdb_effects::actor::{Desk, Sources, drive_exclusive};
use rtdb_log::{CellLimits, PoolLog, head_annex::{ControlKind, HeadAnnex}, log_address};
use rtdb_log::append_capacity::AppendCapacity;
use rtdb_log::database_scope::{CellWriteFence, retirement_error};
use rtdb_log::keeper::{KeeperBoundary, LogTier, Scale};
use rtdb_log::probe::{NodeProbe, ProbeLog};
use rtdb_log::recovery_history::{RecoveryHistory, SegmentShipper};
use rtdb_log::node_heads::NodeHeads;
use rtdb_log::served::{ClaimKeeper, PoolClaims, Revocations};
use rtdb_value::error::{Anomaly, Result};
use futures::{FutureExt, future::BoxFuture};

use logkeeper_logs_step::{self as step, ClaimPlan, RecoveryPlan};
use settling::{Settling, SettlingAct, SettlingNews, SettlingSource};

mod ended_nodes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod give_up;
mod leaving;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod logkeeper_logs_step;
#[path = "logkeeper_logs_w42_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod logkeeper_logs_w42_step;
mod served_watch;
mod writer_key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settle_node;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settling;

pub use ended_nodes::EndedNodes;
pub use leaving::Leaving;
pub use served_watch::ServedLogWatch;
pub use writer_key::register_writer_key;

#[cfg(test)]
mod tests;

/// What the process's certificate lets it write through its log tier (premise X-23).
enum KeeperWrites {
    /// Every database of its pool.
    Pool(MemberCertificate),
    /// Nothing: a read follower, or a stateless analytical reader.
    Nothing,
}

impl KeeperWrites {
    /// One certificate decision binds the keeper transport, head store, key operations and maintenance.
    fn bound(identity: &NodeIdentity, keepers: KeeperBoundary) -> (Self, KeeperBoundary) {
        match identity.member() {
            Some(member) => (Self::Pool(member), keepers),
            None => (Self::Nothing, rtdb_log::keeper::read_only(keepers)),
        }
    }

    fn member(&self) -> Result<&MemberCertificate> {
        match self {
            Self::Pool(member) => Ok(member),
            Self::Nothing => Err(Anomaly::from_code(
                crate::errors::CERTIFICATE_ROLE, "Only a pool member's certificate writes the pool's databases",
            )),
        }
    }
}

/// The production log tier, through Logkeeper: heads in the node's registers store, segments on the cell's keepers over
/// mTLS with the node's certificate, written under the cell's limits.
///
/// Keepers are chosen from the hints they advertise themselves at `hint/<cluster>/<zone>/b<prefix>/` in the registers
/// store ([`LogkeeperLogs::refresh_keepers`]), never from a configured list: a node reads the leaves of its own few hash
/// points in each of the cell's zones, a segment's members are the better loaded of two rendezvous candidates per zone
/// among their eligible hints, and the transport dials the address each hint names, learned by the cell's one
/// [`logkeeper::KeeperDirectory`] until its hint expires, or else looked up. A stale hint costs a failed genesis, never safety.
pub struct LogkeeperLogs {
    tier: Arc<LogTier>,
    writes: KeeperWrites,
    cell_id: CellName,
    limits: CellLimits,
    /// The reader of the domain's root objects, once its opened databases give it their store
    /// (`rtdb_writer::OpenerParts::parent_roots`). A head names only the digest of a root.
    parent_roots: Arc<ParentRoots>,
    #[cfg(test)]
    head_objects: Arc<dyn logkeeper::Objects>,
    /// The pool this node writes, whose log places segments.
    own: PoolId,
    records: rtdb_cell_records::records::ControlRecords,
    append_capacity: Arc<AppendCapacity>,
    recovery: Option<SegmentShipper>,
    /// This host's wall clock against the keepers of every pool it addresses.
    wall_gap: Arc<rtdb_log::wall_gap::WallGap>,
    cell_write_fence: Option<Arc<dyn CellWriteFence>>,
    /// The held tail reads and head reads every pool-feed subscriber on this node shares.
    /// Who keeps what this process serves from unended tails, shared by every pool log it addresses, so the claims a seat
    /// of one pool log kept are settled by a head another reads ([`rtdb_log::served`]).
    claims: ClaimKeeper,
    /// Tells of a break of this node's own served log. `None` in a process that keeps none.
    served_watch: Option<Arc<ServedLogWatch>>,
    /// Shows other nodes of the pool that its keepers take a new segment. `None` in a process that keeps no log.
    keeper_probe: Option<Arc<NodeProbe>>,
}

/// How often a node re-reads the keeper hints.
const KEEPER_HINTS_EVERY: Duration = Duration::from_secs(10);

pub fn register_append_metrics(
    metrics: &rtdb_telemetry::metrics::Registry, cell: &rtdb_store::register::Cell, pool: &Pool, capacity: Arc<AppendCapacity>,
) -> Result<rtdb_telemetry::metrics::MetricRegistration> {
    let tags = std::collections::BTreeMap::from([
        ("cell".to_owned(), cell.as_str().to_owned()), ("pool".to_owned(), pool.as_str().to_owned()),
    ]);
    let series = [
        "rtdb.keeper.client.ack_groups",
        "rtdb.keeper.client.overlapping_ack_groups",
        "rtdb.keeper.client.submit_ack_groups",
        "rtdb.keeper.client.acked_submits",
        "rtdb.keeper.client.ack_elapsed_ns",
    ].map(|name| rtdb_telemetry::metrics::ObservedSeries { name, tags: tags.clone() });
    // The registry serializes observations. Retain the previous coherent sample during a busy scrape.
    let previous = parking_lot::Mutex::new(rtdb_log::append_capacity::AppendTotals::default());
    metrics.register_observed_counters(series.into(), Arc::new(move || {
        let mut sample = previous.lock();
        if let Some(totals) = capacity.try_totals() {
            *sample = totals;
        }
        vec![sample.groups, sample.overlapping_groups, sample.submit_groups, sample.submits,
            u64::try_from(sample.elapsed.as_nanos()).unwrap_or(u64::MAX)]
    }), rtdb_telemetry::metrics::MetricScope::Process)
}

/// How long the served-log settler waits between passes when nothing is owed, and after a failed one.
const SERVED_SETTLER_IDLE_SECS: u64 = 60;
const SERVED_SETTLER_RETRY_SECS: u64 = 5;

/// What the served-log settler works on.
struct SettlingDesk<'a> {
    logs: &'a LogkeeperLogs,
    revocations: &'a Revocations,
    segments: Arc<dyn logkeeper_contract::SegmentReads>,
}

impl Sources<Settling, SettlingNews> for SettlingDesk<'_> {
    fn sources(&mut self, core: &Settling) -> Vec<(SettlingSource, BoxFuture<'_, SettlingNews>)> {
        let clock = self.logs.tier.monotonic();
        let failed = matches!(core, Settling::Waiting { retry: true });
        let wait = Duration::from_secs(step::settling_pause(failed, SERVED_SETTLER_IDLE_SECS, SERVED_SETTLER_RETRY_SECS));
        vec![
            (SettlingSource::Owed, self.revocations.owed().map(|()| SettlingNews::Owed).boxed()),
            (SettlingSource::Timer, async move {
                clock.sleep(wait).await;
                SettlingNews::TimeUp
            }.boxed()),
        ]
    }
}

impl Desk<Settling, SettlingNews> for SettlingDesk<'_> {
    fn hear(&mut self, news: SettlingNews) -> SettlingNews {
        news
    }

    async fn carry_out(&mut self, act: SettlingAct) -> SettlingNews {
        match act {
            SettlingAct::Settle => {
                let settled = self.revocations.settle_owed(self.segments.as_ref()).await;
                if let Err(error) = &settled {
                    tracing::warn!(code = %error.code.name, "The served log could not take a settlement; it is retried");
                }
                SettlingNews::Settled { failed: settled.is_err() }
            }
            // A claim of a database this node no longer reads is settled by reading its head here.
            SettlingAct::ReadHeads => {
                if let Err(error) = self.logs.settle_open_claims(self.revocations).await {
                    tracing::warn!(code = %error.code.name, "The served claims' heads could not be read; the next pass retries");
                }
                SettlingNews::HeadsRead
            }
        }
    }
}

struct SettlingStop(tokio_util::sync::CancellationToken);

impl Sources<Settling, SettlingNews> for SettlingStop {
    fn sources(&mut self, _: &Settling) -> Vec<(SettlingSource, BoxFuture<'_, SettlingNews>)> {
        vec![(SettlingSource::Stop, self.0.cancelled().map(|()| SettlingNews::Stop).boxed())]
    }
}

impl LogkeeperLogs {
    /// Restart: replays this node's served log (every incident it raised before is in the feed again) and settles every
    /// claim still open by its database's checked head, so a claim served before the process died is settled now
    /// (`RTDB.Log.Served.served_restart`). A head that cannot be read leaves its claims to the next checked read.
    pub async fn recover_served(&self) -> Result<()> {
        let revocations = self.own_claims()?;
        revocations.open().await?;
        self.settle_open_claims(revocations).await
    }

    /// The own logs of `node`, which was in this node's pool and has ended.
    fn ended_node_logs(&self, node: &rtdb_store::register::NodeId) -> Result<rtdb_log::ended_node::EndedNodeLogs> {
        self.writes.member()?;
        Ok(rtdb_log::ended_node::EndedNodeLogs::of(
            self.client()?, &self.tier.scoped_heads(),
            ended_nodes::log_node(node)?, self.limits.clock_bounds,
        )?.with_quiet_ms(self.limits.quiet_ms()))
    }

    /// Who tells an operator of a served log that does not come back.
    pub fn served_watch(&self) -> Option<&Arc<ServedLogWatch>> { self.served_watch.as_ref() }

    /// What other nodes of the pool ask when their served log is broken.
    pub fn keeper_probe(&self) -> Option<&Arc<NodeProbe>> { self.keeper_probe.as_ref() }

    /// A pool member's own served log. A reader that writes nothing has none to recover or settle.
    fn own_claims(&self) -> Result<&Arc<Revocations>> {
        self.claims.own().ok_or_else(|| Anomaly::from_code(
            crate::errors::CERTIFICATE_ROLE, "Only a pool member keeps a served log",
        ))
    }

    /// Reads the checked head of every database with a claim still open, which settles it
    /// ([`rtdb_log::checked_head`]). A head that cannot be read leaves its claims to the next pass.
    async fn settle_open_claims(&self, revocations: &Revocations) -> Result<()> {
        let open = revocations.open_databases();
        if open.is_empty() {
            return Ok(());
        }
        let own = self.of(&Pool::new(self.own.name.as_str())).await?;
        for db in open {
            let log = own.database(db);
            let settled = match log.head().await {
                Ok(head) => rtdb_log::checked_head(&log, &head.value),
                Err(error) => Err(rtdb_log::log_error(error)),
            };
            if let Err(error) = settled {
                tracing::warn!(%db, code = %error.code.name, "A served claim's head could not be read; the next pass settles it");
            }
        }
        Ok(())
    }

    /// The served-log settler: until cancelled, appends what settlements owe the node's served log, walking lineages
    /// back to each served segment's end, and raises each incident once its record is in the log
    /// ([`rtdb_log::served::Revocations::settle_owed`]); when idle it reads the head of every database with a claim
    /// still open, so a database this node never reads again is still settled.
    pub async fn run_served(&self, cancellation: tokio_util::sync::CancellationToken) -> Result<()> {
        let revocations = self.own_claims()?;
        let segments: Arc<dyn logkeeper_contract::SegmentReads> = self.client()?;
        let mut desk = SettlingDesk { logs: self, revocations: revocations.as_ref(), segments };
        drive_exclusive(Settling::Pass, &mut desk, &mut SettlingStop(cancellation)).await;
        Ok(())
    }

    /// Re-reads the leaves of this node's hash points in the cell's keeper hints.
    /// The transport dials the learned addresses until their hints expire.
    /// Returns how many are eligible.
    pub async fn refresh_keepers(&self) -> Result<usize> {
        self.tier.refresh_keepers().await.map_err(rtdb_log::log_error)
    }

    /// The one client of this process, which every pool log shares.
    pub fn client(&self) -> Result<Arc<logkeeper::Log>> {
        self.tier.log().map_err(tier_error)
    }


    /// Refreshes keeper hints until cancelled.
    /// A failed read keeps the last hints.
    pub async fn run_keepers(&self, cancellation: tokio_util::sync::CancellationToken) {
        loop {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return,
                _ = self.tier.monotonic().sleep(KEEPER_HINTS_EVERY) => {}
            }
            if tracing::enabled!(tracing::Level::DEBUG) && let Some(totals) = self.append_capacity.try_totals() {
                tracing::debug!(cell = %self.cell_id.as_str(), pool = %self.own.name.as_str(),
                    ack_groups = totals.groups, overlapping_ack_groups = totals.overlapping_groups,
                    submit_ack_groups = totals.submit_groups, acked_submits = totals.submits,
                    ack_elapsed_ns = %totals.elapsed.as_nanos(), "Cumulative keeper client acknowledgements");
            }
            if let Err(error) = self.refresh_keepers().await {
                tracing::warn!(code = %error.code.name, "The keeper hints could not be read; segments go on the last ones read");
            }
        }
    }

    /// The agent seals heads as `identity.key().digest()` and Logkeeper writes geneses as `port.key()`; a node whose
    /// two disagree would lose every head it won, so it refuses to start.
    /// The node's log tier over its keeper boundary (Pass O §3.1: built by `assemble`, never by a provider).
    /// `readers` asks a node of the pool to keep the served claims of a process that writes nothing; a pool member keeps
    /// its own and has none.
    /// `limits.quiet_ms()` must be the keepers' own `q`; `verifier` verifies the keepers' identities.
    #[allow(clippy::too_many_arguments)]
    pub fn over(
        identity: &NodeIdentity,
        storage_domain: &rtdb_domain::storage_domain::StorageDomain,
        keepers: KeeperBoundary,
        heads: Arc<dyn logkeeper::Objects>,
        feed_keys: rtdb_cell_records::records::ControlRecords,
        limits: CellLimits,
        scale: Scale,
        verifier: Arc<dyn EvidenceVerifier>,
        segment_keys: Arc<dyn SegmentKeys>,
        recovery_history: Option<RecoveryHistory>,
        cell_write_fence: Option<Arc<dyn CellWriteFence>>,
        frame_facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
        effects: &Effects,
        readers: Option<Arc<dyn PoolClaims>>,
    ) -> Result<Arc<Self>> {
        if keepers.key() != identity.key().digest() {
            return Err(Anomaly::from_code(crate::errors::WRITER_KEY_MISMATCH, "The keepers' transport presents a key digest other than the node certificate's"));
        }
        let (cell, own) = placement(identity, storage_domain)?;
        let (writes, keepers) = KeeperWrites::bound(identity, keepers);
        // Only a member performs regional discovery and repair.
        if matches!(&writes, KeeperWrites::Pool(_))
            && segment_keys.retirement_inventory(&log_address::scope_id(&own.domain)).map_err(retirement_error)?.is_none()
        {
            return Err(rtdb_log::log_error(Cause::InvalidSegmentKey));
        }
        let recovery = segment_shipper(recovery_history, &keepers)?;
        let verifier = keepers.verifier(verifier);
        let parent_roots = Arc::new(ParentRoots::reading(Arc::clone(&verifier)));
        let config = scale.log_config(LogConfig::new(limits.quiet()));
        let pipeline_depth = NonZeroUsize::new(config.pipeline_depth)
            .ok_or_else(|| Anomaly::from_code(crate::errors::LOG_TIER_INPUT, "The pipeline depth is zero"))?;
        let heads: Arc<dyn logkeeper::Objects> = Arc::new(crate::head_objects::HeadObjects::new(heads, feed_keys.store().space().clone()));
        let tier = LogTier::new(
            keepers, heads.clone(), cell.clone(), own.clone(), limits.quiet_ms(), config, Arc::clone(&verifier), segment_keys,
            rtdb_log::keeper::node_ports(effects),
        )
        .map_err(|refusal| Anomaly::from_code(crate::errors::LOG_TIER_INPUT, refusal.to_string()))?
        .with_frame_facts(frame_facts)
        .with_feed_key_lookup(Arc::new(BirthFeedKeys::new(feed_keys.clone())))
        .with_framed_records();
        let tier = Arc::new(tier);
        let (claims, keeper_probe) = claim_keeper(&writes, readers, || {
            served_claims(&tier, identity, &feed_keys, limits)
        })?;
        let served_watch = claims.own().map(|own| Arc::new(ServedLogWatch::new(
            identity.node().to_string(), Arc::clone(own), Arc::clone(effects.monotonic()),
        )));
        Ok(Arc::new(Self {
            tier,
            writes,
            cell_id: cell,
            limits,
            parent_roots,
            #[cfg(test)]
            head_objects: heads,
            own,
            records: feed_keys,
            append_capacity: Arc::new(AppendCapacity::new(
                pipeline_depth,
                Arc::clone(effects.monotonic()),
            ).with_burst_capacity(scale.burst_capacity)),
            recovery,
            wall_gap: Arc::new(rtdb_log::wall_gap::WallGap::new(Arc::clone(effects.wall()))),
            cell_write_fence,
            claims,
            served_watch,
            keeper_probe,
        }))
    }

}

/// The cell and the pool that the certificate of a node names, in the storage domain of its pool.
fn placement(identity: &NodeIdentity, storage_domain: &rtdb_domain::storage_domain::StorageDomain) -> Result<(CellName, PoolId)> {
    let scope = identity.scope();
    if !scope.is_data() {
        return Err(Anomaly::from_code(rtdb_cell_records::errors::POOL, "Only a data-pool certificate names a Logkeeper client"));
    }
    let cell = CellName::try_from(scope.cell.to_owned())
        .map_err(|_| Anomaly::from_code(crate::errors::CELL, "The node certificate names no valid cell"))?;
    let domain = DomainName::try_from(storage_domain.as_str().to_owned())
        .map_err(|_| Anomaly::from_code(rtdb_cell_records::errors::POOL_DOMAIN, "The pool's storage domain has no valid name"))?;
    let name = PoolName::try_from(scope.pool.as_str().to_owned())
        .map_err(|_| Anomaly::from_code(rtdb_cell_records::errors::POOL, "The node certificate names no valid pool"))?;
    Ok((cell, PoolId::new(domain, name)))
}

fn segment_shipper(history: Option<RecoveryHistory>, keepers: &KeeperBoundary) -> Result<Option<SegmentShipper>> {
    let port = match keepers {
        KeeperBoundary::Reader(_) => return Ok(None),
        KeeperBoundary::Standard { port, .. } => Some(port),
        KeeperBoundary::LocalSingleKeeper { .. } => None,
    };
    match (step::recovery_plan(history.is_some(), port.is_some()), history, port) {
        (RecoveryPlan::Off, _, _) => Ok(None),
        (RecoveryPlan::Ship, Some(history), Some(port)) => Ok(Some(SegmentShipper::new(Arc::clone(port), history))),
        (RecoveryPlan::Ship | RecoveryPlan::Refused, _, _) =>
            Err(Anomaly::from_code(crate::errors::LOG_TIER_INPUT, "Recovery history requires standard keeper replication")),
    }
}

/// Who keeps the served claims of a process, and the probe of a node that keeps its own.
type Claims = (ClaimKeeper, Option<Arc<NodeProbe>>);

/// The claims of a pool member are its `own`, and any other process asks its pool.
fn claim_keeper(
    writes: &KeeperWrites, readers: Option<Arc<dyn PoolClaims>>, own: impl FnOnce() -> Result<Claims>,
) -> Result<Claims> {
    match (step::claim_plan(writes.member().is_ok(), readers.is_some()), readers) {
        (ClaimPlan::Own, _) => own(),
        (ClaimPlan::Pool, Some(pool)) => Ok((ClaimKeeper::Pool(pool), None)),
        (ClaimPlan::Pool | ClaimPlan::Refused, _) => Err(Anomaly::from_code(
            crate::errors::CERTIFICATE_ROLE, "A pool member keeps its own served claims, and any other process asks its pool",
        )),
    }
}

/// What a node serves from unended tails is kept in its own served log, the same database across restarts. Its probe log
/// is another one, and a row names the node before either is born.
fn served_claims(
    tier: &LogTier, identity: &NodeIdentity, records: &rtdb_cell_records::records::ControlRecords,
    limits: rtdb_log::CellLimits,
) -> Result<Claims> {
    let roles = tier.log().map_err(tier_error)?;
    let monotonic = Arc::clone(roles.monotonic());
    let node = logkeeper_contract::NodeId(identity.node().as_uuid().as_u128());
    let served = tier.scoped_heads().served_database(&roles, node).map_err(rtdb_log::log_error)?;
    let verifier = roles.shared_evidence_verifier();
    let row = leaving::NodeRow {
        records: records.clone(), pool: Pool::new(served.pool.name.as_str()),
        node: rtdb_store::register::NodeId::new(identity.node().to_string()),
    };
    let heads = Arc::new(NodeHeads::running(roles.clone(), Arc::new(row), served.cell.clone(), served.pool.clone(), node));
    let probe = ProbeLog::of(Arc::clone(&heads), Arc::clone(&roles) as Arc<dyn logkeeper_contract::HeadReads>);
    let revocations = Arc::new(Revocations::over(
        heads, roles as Arc<dyn logkeeper_contract::HeadReads>, served, verifier,
        Arc::clone(&monotonic), limits.clock_bounds,
    ).with_quiet_ms(limits.quiet_ms()));
    let probe = NodeProbe::new(probe, Arc::clone(&revocations), monotonic);
    Ok((ClaimKeeper::Own(revocations), Some(Arc::new(probe))))
}

#[async_trait::async_trait]
impl PoolLogs for LogkeeperLogs {
    /// Addresses a pool through the node's authenticated client.
    /// Logkeeper admits own-pool writes and same-domain reads and endings.
    async fn of(&self, pool: &Pool) -> Result<PoolLog> {
        let pool = if pool.as_str() == self.own.name.as_str() {
            self.own.clone()
        } else {
            self.records.log_pool(pool).await?
        };
        if pool.domain != self.own.domain {
            return Err(rtdb_log::log_error(Cause::NotInScope));
        }
        let own = pool == self.own;
        let log = PoolLog::for_node(
            &self.tier, self.limits, Scope { cell: self.cell_id.clone(), pool }, self.claims.clone(),
        )
            .map_err(tier_error)?
            .with_wall_gap(Arc::clone(&self.wall_gap));
        let log = match &self.recovery {
            Some(shipper) => log.with_recovery_history(shipper.clone()),
            _ => log,
        };
        let log = match &self.cell_write_fence {
            Some(fence) => log.with_cell_write_fence(Arc::clone(fence)),
            None => log,
        };
        // Only a local member spends this node's append capacity.
        Ok(if own && matches!(&self.writes, KeeperWrites::Pool(_)) {
            log.with_append_capacity(Arc::clone(&self.append_capacity))
        } else {
            log
        })
    }
}

impl LogkeeperLogs {
    /// What this process measured of its wall clock, over the keepers of every pool that it addresses.
    pub fn wall_gap(&self) -> &Arc<rtdb_log::wall_gap::WallGap> { &self.wall_gap }

    pub fn pool_feed(self: &Arc<Self>) -> Arc<crate::pool_feed::PoolFeed> {
        Arc::new(crate::pool_feed::PoolFeed::new(self.tier.shared_monotonic(), Arc::clone(self) as Arc<dyn KeeperAdvanceSource>))
    }

    pub fn lifecycle_logs(self: &Arc<Self>) -> LifecycleLogs {
        LifecycleLogs {
            pools: self.clone(),
            parent_roots: Some(Arc::clone(&self.parent_roots)),
        }
    }
}

fn hull(first: &rtdb_log::feed_key::FeedInterval, rest: &[rtdb_log::feed_key::FeedInterval]) -> rtdb_log::feed_key::FeedInterval {
    let mut bounds = first.clone();
    for interval in rest {
        bounds.start = bounds.start.min(interval.start.clone());
        let ends = step::hull_ends(bounds.end.is_some(), interval.end.is_some());
        bounds.end = if ends { bounds.end.max(interval.end.clone()) } else { None };
    }
    bounds
}

/// A continuation is scoped to one pool and records the last consumed WAL position of each store.
/// The next keeper rotates so a busy WAL cannot starve the others.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CommitCursor {
    scope: (String, String, String),
    positions: std::collections::BTreeMap<u128, (u128, u64)>,
    next: Option<u128>,
}

fn expired() -> ReadRangeError { ReadRangeError::CursorExpired { keeper_floor: Vec::new() } }

fn malformed() -> ReadRangeError {
    ReadRangeError::MalformedFrame { detail: "Invalid keeper WAL continuation".into() }
}

impl CommitCursor {
    fn new(scope: &Scope) -> Self {
        Self {
            scope: (scope.cell.as_str().into(), scope.pool.domain.as_str().into(), scope.pool.name.as_str().into()),
            positions: Default::default(), next: None,
        }
    }

    fn decode(scope: &Scope, cursor: &RangeCursor) -> std::result::Result<Self, ReadRangeError> {
        let value: Self = serde_json::from_slice(&cursor.at).map_err(|_| malformed())?;
        if value.scope != Self::new(scope).scope || cursor.range_id.birth_view != 1 {
            return Err(malformed());
        }
        Ok(value)
    }

    fn encode(&self) -> std::result::Result<Vec<u8>, Cause> {
        serde_json::to_vec(self).map_err(|_| Cause::Corrupted)
    }

    fn receive(&mut self, keeper: KeeperId, page: &CommitPage, max: u32) -> std::result::Result<(), ReadRangeError> {
        if let Some(&(store, since)) = self.positions.get(&keeper.0)
            && !page.continues(StoreIncarnation(store), since)
        {
            return Err(expired());
        }
        if page.next_wal_seq < page.from_wal_seq || page.commits.len() > max as usize
            || (page.is_current() && !page.commits.is_empty())
        {
            return Err(malformed());
        }
        self.positions.insert(keeper.0, (page.store.0, page.next_wal_seq));
        Ok(())
    }
}

impl LogkeeperLogs {
    fn feed_scope(&self) -> Scope { Scope { cell: self.cell_id.clone(), pool: self.own.clone() } }

    /// The catalog includes heads placed by other writers whose keeper sets can differ from this node's.
    async fn commit_sources(&self, scope: &Scope) -> std::result::Result<Vec<KeeperId>, Cause> {
        let mut sources = self.tier.static_keepers();
        let cell = rtdb_store::register::Cell::new(scope.cell.as_str());
        let heads = self.tier.scoped_heads();
        for database in self.records.named_databases(&cell).await.map_err(|_| Cause::Unreachable)? {
            let db = scope.db(database.0);
            let observed = match heads.read(&db, None).await {
                Ok(head) => head,
                Err(Cause::NotFound | Cause::NotInScope | Cause::Exists) => continue,
                Err(cause) => return Err(cause),
            };
            if observed.head.owner != log_address::group_id(&scope.pool) { continue; }
            if let Some(segment) = observed.head.value.segment() {
                sources.extend(segment.members().iter().map(|member| member.keeper));
            } else if let Some(checkpoint) = observed.head.value.checkpoint() {
                sources.extend(checkpoint.genesis().members.iter().map(|member| member.keeper));
            }
        }
        sources.sort_by_key(|keeper| keeper.0);
        sources.dedup();
        Ok(sources)
    }

    async fn keeper_advance(
        &self, log: &logkeeper::Log, scope: &Scope, commit: CommittedSeal, source_id: u64, source_seq: u64,
    ) -> std::result::Result<Option<KeeperAdvance>, ReadRangeError> {
        let db = scope.db(log_address::database_id(commit.log));
        let cell = rtdb_store::register::Cell::new(scope.cell.as_str());
        let Some(named) = self.records.named(&cell, rtdb_store::register::Db(db.db)).await
            .map_err(|_| ReadRangeError::KeeperRefused(Cause::Unreachable))? else {
            // Node-private logs have no database birth.
            return Ok(None);
        };
        let feed_key = rtdb_log::feed_key::at_birth(&named.value.feed_key, db.db).into();
        let observed = self.tier.scoped_heads().read(&db, None).await.map_err(|cause| match cause {
            Cause::NotFound | Cause::Exists => expired(),
            other => ReadRangeError::KeeperRefused(other),
        })?;
        let reference = log_address::log_ref(&db);
        if observed.head.owner != reference.owner { return Err(expired()); }
        let segment = match observed.head.value.segment().filter(|segment| segment.id == commit.segment) {
            Some(segment) => segment,
            None => SegmentReads::recorded_genesis(log, &reference, commit.segment).await
                .map_err(ReadRangeError::KeeperRefused)?.ok_or_else(expired)?,
        };
        // The WAL names the announcing seal. Its commit can precede its last record.
        // Re-read the batch at that commit through the independently verified committed bound.
        let seal = log.seal_holding(&segment, commit.end_lsn).await.map_err(|cause| match cause {
            Cause::Trimmed { .. } | Cause::NotFound | Cause::Punctured | Cause::Lapsed => expired(),
            other => ReadRangeError::KeeperRefused(other),
        })?;
        if segment.id != commit.segment || segment.log_ref() != &reference || !segment.consistent()
            || seal.last != commit.end_lsn || !segment.signed(&seal)
        {
            return Err(ReadRangeError::KeeperRefused(Cause::Corrupted));
        }
        let birth = observed.birth(&db).map_err(rtdb_log::log_error)
            .and_then(|birth| birth.map(|birth| birth.encode().map(bytes::Bytes::from)).transpose());
        let standing = match crate::head_evidence::feed_end(&observed.head) {
            Ok(Some(end)) => Ok(FeedStanding::Ended(end)),
            Ok(None) => {
                let bytes = HeadAnnex::decode(&observed.head.annex).ok_or(Cause::Corrupted)
                    .and_then(|annex| annex.control_body(ControlKind::Standing)).map_err(ReadRangeError::KeeperRefused)?;
                crate::head_access::decode_feed_standing(&bytes)
            }
            Err(error) => Err(error),
        };
        Ok(Some(KeeperAdvance {
            db,
            standing,
            feed_key,
            head_version: observed.head.version.0,
            head: observed.head.value.clone(),
            annex_bytes: observed.head.annex.clone(),
            previous_fired_root: None,
            source_id,
            source_seq,
            seal: Some((Arc::new(segment.genesis), seal)),
            birth,
        }))
    }
}

#[async_trait::async_trait]
impl KeeperAdvanceSource for LogkeeperLogs {
    async fn lookup(&self, selection: &[rtdb_log::feed_key::FeedInterval]) -> std::result::Result<Vec<RangeRef>, Cause> {
        let Some((first, rest)) = selection.split_first() else { return Ok(Vec::new()) };
        let range_id = RangeId { interval: hull(first, rest), birth_view: 1 };
        let start_cursor = RangeCursor { range_id: range_id.clone(), at: CommitCursor::new(&self.feed_scope()).encode()? };
        Ok(vec![RangeRef { range_id, start_cursor }])
    }

    async fn read(&self, cursor: &RangeCursor, limit: usize) -> std::result::Result<RangePage, ReadRangeError> {
        let scope = self.feed_scope();
        let group = log_address::group_ref(&scope);
        let mut state = CommitCursor::decode(&scope, cursor)?;
        let log = self.tier.log().map_err(|_| ReadRangeError::KeeperRefused(Cause::Unreachable))?;
        let mut sources = self.commit_sources(&scope).await.map_err(ReadRangeError::KeeperRefused)?;
        if state.positions.keys().any(|id| sources.binary_search_by_key(id, |keeper| keeper.0).is_err()) {
            return Err(expired());
        }
        if let Some(next) = state.next {
            let start = sources.partition_point(|keeper| keeper.0 < next);
            sources.rotate_left(start);
        }
        if limit == 0 { return Err(malformed()); }
        // Only the last WAL sequence of a page is exposed. With one row it identifies
        // the exact source position even when the WAL skips uncommitted rows.
        let max = 1;
        let mut entries = Vec::new();
        for (index, &keeper) in sources.iter().enumerate() {
            let since = state.positions.get(&keeper.0).map_or(0, |(_, seq)| *seq);
            let page = log.read_keeper_commits(keeper, &group, since, max).await.map_err(ReadRangeError::KeeperRefused)?;
            state.receive(keeper, &page, max)?;
            if page.is_current() { continue; }
            state.next = sources.get(index + 1).or_else(|| sources.first()).map(|next| next.0);
            let source = (keeper.0 ^ (keeper.0 >> 64)) as u64;
            for commit in page.commits {
                if let Some(entry) = self.keeper_advance(&log, &scope, commit, source, page.next_wal_seq).await? {
                    entries.push(entry);
                }
            }
            break;
        }
        let next_cursor = RangeCursor {
            range_id: cursor.range_id.clone(), at: state.encode().map_err(ReadRangeError::KeeperRefused)?,
        };
        Ok(RangePage { entries, end: RangePageEnd::More { next_cursor }, complete_through_us: None })
    }

    async fn replay(&self, cursor: &RangeCursor, span: &ReplaySpan<'_>) -> std::result::Result<ReplayOutcome, ReadRangeError> {
        CommitCursor::decode(&self.feed_scope(), cursor)?;
        Ok(ReplayOutcome::ReplayRefused { gap: ReplayGap {
            range: cursor.range_id.clone(), from: cursor.at.clone(), to: span.to.clone().unwrap_or_default(),
        } })
    }

    async fn await_advance(&self, cursor: &RangeCursor, bound: Duration) -> std::result::Result<AdvanceWait, ReadRangeError> {
        let clock = self.tier.monotonic();
        let deadline = clock.now().saturating_add(bound);
        let poll = async {
            loop {
                let page = self.read(cursor, 1).await?;
                if !matches!(page.end, RangePageEnd::More { ref next_cursor } if next_cursor == cursor) {
                    return Ok(AdvanceWait::Advanced);
                }
                let remaining = deadline.saturating_duration_since(clock.now());
                if !logkeeper_logs_w42_step::rejoin(remaining.as_nanos()) { return Ok(AdvanceWait::Elapsed); }
                clock.sleep(Duration::from_millis(100).min(remaining)).await;
            }
        };
        logkeeper_effects::within(clock, bound, poll).await.unwrap_or(Ok(AdvanceWait::Elapsed))
    }
}

fn tier_error(error: std::io::Error) -> Anomaly {
    let code = match error.kind() {
        std::io::ErrorKind::InvalidInput => crate::errors::LOG_TIER_INPUT,
        _ => crate::errors::LOG_TIER,
    };
    Anomaly::from_code(code, error.to_string())
}

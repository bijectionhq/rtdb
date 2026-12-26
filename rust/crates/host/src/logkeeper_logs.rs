use std::{
    num::NonZeroUsize,
    sync::{Arc, OnceLock, Weak},
    time::Duration,
};

use rtdb_cell::PoolLogs;
use rtdb_cell::lifecycle::LifecycleLogs;
use rtdb_cell_records::feed_keys::BirthFeedKeys;
use rtdb_pool_feed::{
    AdvanceWait, FeedStanding, KeeperAdvance, KeeperAdvanceSource, RangeCursor, RangeId, RangePage, RangePageEnd,
    RangeRef, ReadRangeError, ReplayGap, ReplayOutcome, ReplaySpan,
};
use rtdb_fold_persisted::durable_roots::cold_root_time;
use rtdb_fold_persisted::durable_roots::{ParentLogs, ParentRoots};
use logkeeper::LogConfig;
use logkeeper_contract::{
    AdvanceReplayPoint, AdvanceStream, AdvanceVector, CellId, DbRef, DomainId, FeedKey, FeedKeyRange, HeadReads,
    EvidenceVerifier, KeeperId, OwnerAdvance, OwnerCursor, OwnerPage, PoolFeed, PoolId, Refusal, RootFetch, Scope,
    SegmentKeys,
};
use rtdb_store::register::Pool;
use rtdb_identity::{MemberCertificate, NodeIdentity};
use rtdb_effects::Effects;
use rtdb_effects::actor::{Desk, Sources, drive_exclusive};
use rtdb_log::{CellLimits, PoolLog, head_annex::ControlKind};
use rtdb_log::append_capacity::AppendCapacity;
use rtdb_log::database_scope::{CellWriteFence, KeyTombstone, SegmentKeyReconciliation, UnretiredSegmentPage};
use rtdb_log::keeper::{KeeperBoundary, LogTier, Scale};
use rtdb_log::probe::{NodeProbe, ProbeLog};
use rtdb_log::recovery_history::{RecoveryHistory, SegmentShipper};
use rtdb_log::node_heads::NodeHeads;
use rtdb_log::served::{ClaimKeeper, PoolClaims, Revocations};
use rtdb_value::error::{Anomaly, Result};
use futures::{FutureExt, future::BoxFuture};

use logkeeper_logs_step::{self as step, ClaimPlan, KeyFault, KeyRefusal, RecoveryPlan};
use settling::{Settling, SettlingAct, SettlingNews, SettlingSource};

mod advance_reads;
mod ended_nodes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod give_up;
mod leaving;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod logkeeper_logs_step;
mod served_watch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settle_node;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settling;

pub(crate) use ended_nodes::EndedNodes;
pub(crate) use leaving::Leaving;
pub(crate) use served_watch::ServedLogWatch;

#[cfg(test)]
mod tests;

/// Fail only selected secondary writes. Reads and unrelated key creation remain available.
#[cfg(any(test, feature = "sim"))]
pub(crate) struct RecoveryKeyBucket {
    pub(crate) inner: keyhome::MemoryKeyBucket,
    pub(crate) faults: parking_lot::Mutex<std::collections::BTreeMap<String, RecoveryWrites>>,
}

#[cfg(any(test, feature = "sim"))]
#[derive(Default)]
pub(crate) struct RecoveryWrites {
    pub(crate) available: bool,
    pub(crate) lose_reply: Option<tokio::sync::oneshot::Sender<()>>,
    pub(crate) polled: u64,
    pub(crate) busy: u64,
    pub(crate) stored: u64,
}

#[cfg(any(test, feature = "sim"))]
impl logkeeper_proto::Objects for RecoveryKeyBucket {
    fn get<'a>(&'a self, path: &'a str) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, logkeeper_proto::Tag)>, logkeeper_proto::RegisterError>> {
        self.inner.get(path)
    }

    fn put_if<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: logkeeper_proto::Condition,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_proto::Tag, logkeeper_proto::RegisterError>> {
        Box::pin(async move {
            if let Some(writes) = self.faults.lock().get_mut(path) {
                writes.polled += 1;
                if !writes.available {
                    writes.busy += 1;
                    return Err(logkeeper_proto::RegisterError::Busy);
                }
            }
            let result = self.inner.put_if(path, bytes, condition).await;
            if result.is_ok() && let Some(writes) = self.faults.lock().get_mut(path) {
                writes.stored += 1;
                if let Some(lost) = writes.lose_reply.take() {
                    let _ = lost.send(());
                    return Err(logkeeper_proto::RegisterError::Ambiguous);
                }
            }
            result
        })
    }
}

#[cfg(any(test, feature = "sim"))]
impl logkeeper_proto::Bucket for RecoveryKeyBucket {
    fn name(&self) -> &str { self.inner.name() }

    fn versioning(&self) -> logkeeper_contract::BoxFuture<'_, std::result::Result<logkeeper_proto::Versioning, logkeeper_proto::RegisterError>> {
        self.inner.versioning()
    }

    fn list<'a>(&'a self, path: &'a str) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Vec<String>, logkeeper_proto::RegisterError>> {
        self.inner.list(path)
    }

    fn list_sizes_page<'a>(
        &'a self, prefix: &'a str, after: Option<&'a str>, limit: usize,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_proto::BucketListPage, logkeeper_proto::RegisterError>> {
        self.inner.list_sizes_page(prefix, after, limit)
    }

    /// The marker's label reaches the bucket only through this call, so a keeper's read of it sees what a production key
    /// bucket shows. Without it the keepers would keep every dropped segment's records.
    fn put_retired<'a>(
        &'a self, path: &'a str, condition: logkeeper_proto::Condition,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_proto::Tag, logkeeper_proto::RegisterError>> {
        self.inner.put_retired(path, condition)
    }
}

/// What the process's certificate lets it write through its log tier (premise X-23).
enum KeeperWrites {
    /// Every database of its pool.
    Pool(MemberCertificate),
    /// Nothing: a read follower, or a stateless analytical reader.
    Nothing,
}

impl KeeperWrites {
    /// The boundary to build the tier over. Without a member certificate the raw one is given up here, so the tier
    /// holds no way to write any database.
    fn bound(
        identity: &NodeIdentity, keepers: KeeperBoundary, heads: Arc<dyn logkeeper::Objects>,
    ) -> (Self, KeeperBoundary, Arc<dyn logkeeper::Objects>) {
        if let Some(member) = identity.member() {
            return (Self::Pool(member), keepers, heads);
        }
        let (keepers, heads) = rtdb_log::keeper::read_only(keepers, heads);
        (Self::Nothing, keepers, heads)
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

struct SegmentKeyHome(Arc<keyhome::KeyHome>);

impl SegmentKeyReconciliation for SegmentKeyHome {
    fn reconcile(
        &self, db: logkeeper_contract::DbId, segment: logkeeper_contract::SegmentId,
    ) -> logkeeper_contract::BoxFuture<'_, KeyTombstone> {
        Box::pin(async move {
            // This is the pinned Logkeeper locator. The wrapping pool can change after Move.
            let path = keyhome::seg_path(db, segment);
            match self.0.follow_retirement(&path).await {
                Ok(true) => KeyTombstone::Retired,
                Ok(false) | Err(_) => KeyTombstone::Pending,
            }
        })
    }

    fn unretired(
        &self, db: logkeeper_contract::DbId,
    ) -> logkeeper_contract::BoxFuture<'_, Result<Vec<logkeeper_contract::SegmentId>>> {
        use logkeeper_contract::Refusal;

        Box::pin(async move {
            let prefix = keyhome::seg_prefix(db);
            let paths = self.0.unretired(&prefix).await.map_err(|error| rtdb_log::log_error(match error {
                keyhome::Error::Denied { operation, object } => Refusal::StorageDenied { operation, object },
                _ => Refusal::Unreachable,
            }))?;
            paths.iter().map(|path| {
                keyhome::parse_canonical_segment_name(&prefix, path)
                    .ok_or_else(|| rtdb_log::log_error(Refusal::Corrupted))
            }).collect()
        })
    }

    fn unretired_page(
        &self,
        db: logkeeper_contract::DbId,
        after: Option<logkeeper_contract::SegmentId>,
        limit: usize,
    ) -> logkeeper_contract::BoxFuture<'_, Result<UnretiredSegmentPage>> {
        Box::pin(async move {
            let prefix = keyhome::seg_prefix(db);
            let after_path = after.map(|segment| keyhome::seg_path(db, segment));
            let page = self
                .0
                .unretired_page(&prefix, after_path.as_deref(), limit)
                .await
                .map_err(|error| rtdb_log::log_error(page_refusal(error)))?;
            let parse_seg = |path: &str| {
                keyhome::parse_canonical_segment_name(&prefix, path)
                    .ok_or_else(|| rtdb_log::log_error(Refusal::Corrupted))
            };
            let segments = page.paths.iter().map(|path| parse_seg(path)).collect::<Result<Vec<_>>>()?;
            let next_after = page.next_after.as_deref().map(parse_seg).transpose()?;
            Ok(UnretiredSegmentPage { segments, next_after })
        })
    }
}

/// What a caller of the log hears when the key home gives no page.
fn page_refusal(error: keyhome::Error) -> Refusal {
    let fault = match &error {
        keyhome::Error::Denied { .. } => KeyFault::Denied,
        keyhome::Error::Invalid(_) => KeyFault::Invalid,
        keyhome::Error::Corrupt(_) => KeyFault::Corrupt,
        keyhome::Error::Diverged(_) => KeyFault::Diverged,
        _ => KeyFault::Other,
    };
    match (step::key_refusal(fault), error) {
        (KeyRefusal::Denied, keyhome::Error::Denied { operation, object }) => Refusal::StorageDenied { operation, object },
        (KeyRefusal::InvalidBasis, _) => Refusal::InvalidBasis,
        (KeyRefusal::Corrupted, _) => Refusal::Corrupted,
        (KeyRefusal::Denied | KeyRefusal::Unreachable, _) => Refusal::Unreachable,
    }
}

/// The production log tier, through Logkeeper: heads in the node's registers store, segments on the cell's keepers over
/// mTLS with the node's certificate, written under the cell's limits.
///
/// Keepers are chosen from the hints they advertise themselves at `hint/<cell>/<zone>/b<prefix>/` in the registers
/// store ([`LogkeeperLogs::refresh_keepers`]), never from a configured list: a node reads the leaves of its own few hash
/// points in each of the cell's zones, a segment's members are the better loaded of two rendezvous candidates per zone
/// among their eligible hints, and the transport dials the address each hint names, learned by the cell's one
/// [`rtdb_log::keeper::KeeperDirectory`] until its hint expires, or else looked up. A stale hint costs a failed genesis, never safety.
pub(crate) struct LogkeeperLogs {
    tier: Arc<LogTier>,
    writes: KeeperWrites,
    cell_id: CellId,
    limits: CellLimits,
    verifier: Arc<dyn EvidenceVerifier>,
    segment_key_reconciliation: Arc<dyn SegmentKeyReconciliation>,
    /// Every pool log's `RootFetch`: the domain's root objects once its opened databases give it their store
    /// (`rtdb_writer::OpenerParts::parent_roots`), and a database's current head for a root not yet written as an object.
    parent_roots: Arc<ParentRoots>,
    #[cfg(test)]
    head_objects: Arc<dyn logkeeper::Objects>,
    /// The pool this node writes, whose log places segments.
    own: PoolId,
    records: rtdb_cell_records::records::ControlRecords,
    append_capacity: Arc<AppendCapacity>,
    recovery: Option<SegmentShipper>,
    /// Asks the keepers of the node's own pool to release dropped segments.
    own_keepers: Arc<dyn logkeeper::KeeperPort>,
    /// This host's wall clock against the keepers of every pool it addresses.
    wall_gap: Arc<rtdb_log::wall_gap::WallGap>,
    cell_write_fence: Option<Arc<dyn CellWriteFence>>,
    /// The held tail reads and head reads every pool-feed subscriber on this node shares.
    advances: advance_reads::AdvanceReads,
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

pub(crate) fn register_append_metrics(
    metrics: &crate::metrics::Registry, cell: &rtdb_store::register::Cell, pool: &Pool, capacity: Arc<AppendCapacity>,
) -> Result<crate::metrics::MetricRegistration> {
    let tags = std::collections::BTreeMap::from([
        ("cell".to_owned(), cell.as_str().to_owned()), ("pool".to_owned(), pool.as_str().to_owned()),
    ]);
    let series = [
        "rtdb.keeper.client.ack_groups",
        "rtdb.keeper.client.overlapping_ack_groups",
        "rtdb.keeper.client.submit_ack_groups",
        "rtdb.keeper.client.acked_submits",
        "rtdb.keeper.client.ack_elapsed_ns",
    ].map(|name| crate::metrics::ObservedSeries { name, tags: tags.clone() });
    // The registry serializes observations. Retain the previous coherent sample during a busy scrape.
    let previous = parking_lot::Mutex::new(rtdb_log::append_capacity::AppendTotals::default());
    metrics.register_observed_counters(series.into(), Arc::new(move || {
        let mut sample = previous.lock();
        if let Some(totals) = capacity.try_totals() {
            *sample = totals;
        }
        vec![sample.groups, sample.overlapping_groups, sample.submit_groups, sample.submits,
            u64::try_from(sample.elapsed.as_nanos()).unwrap_or(u64::MAX)]
    }), crate::metrics::MetricScope::Process)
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
        let failed = matches!(core, Settling::Waiting { retry: true });
        let wait = Duration::from_secs(step::settling_pause(failed, SERVED_SETTLER_IDLE_SECS, SERVED_SETTLER_RETRY_SECS));
        vec![
            (SettlingSource::Owed, self.revocations.owed().map(|()| SettlingNews::Owed).boxed()),
            (SettlingSource::Timer, async move {
                tokio::time::sleep(wait).await;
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
    /// (`Logkeeper.Served.served_restart`). A head that cannot be read leaves its claims to the next checked read.
    pub(crate) async fn recover_served(&self) -> Result<()> {
        let revocations = self.own_claims()?;
        revocations.open().await?;
        self.settle_open_claims(revocations).await
    }

    /// The own logs of `node`, which was in this node's pool and has ended.
    fn ended_node_logs(&self, node: &rtdb_store::register::NodeId) -> Result<rtdb_log::ended_node::EndedNodeLogs> {
        self.writes.member()?;
        rtdb_log::ended_node::EndedNodeLogs::of(
            self.client()?, &self.tier.scoped_heads(), Arc::clone(&self.verifier), self.cell_id.clone(), self.own.clone(),
            ended_nodes::log_node(node)?,
        )
    }

    /// Who tells an operator of a served log that does not come back.
    pub(crate) fn served_watch(&self) -> Option<&Arc<ServedLogWatch>> { self.served_watch.as_ref() }

    /// What other nodes of the pool ask when their served log is broken.
    pub(crate) fn keeper_probe(&self) -> Option<&Arc<NodeProbe>> { self.keeper_probe.as_ref() }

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
    pub(crate) async fn run_served(&self, cancellation: tokio_util::sync::CancellationToken) -> Result<()> {
        let revocations = self.own_claims()?;
        let segments: Arc<dyn logkeeper_contract::SegmentReads> = self.client()?;
        let mut desk = SettlingDesk { logs: self, revocations: revocations.as_ref(), segments };
        drive_exclusive(Settling::Pass, &mut desk, &mut SettlingStop(cancellation)).await;
        Ok(())
    }

    /// Re-reads the leaves of this node's hash points in the cell's keeper hints.
    /// The transport dials the learned addresses until their hints expire.
    /// Returns how many are eligible.
    pub(crate) async fn refresh_keepers(&self) -> Result<usize> {
        self.tier.refresh_keepers().await.map_err(rtdb_log::log_error)
    }

    /// The one client of this process, which every pool log shares.
    pub(crate) fn client(&self) -> Result<Arc<logkeeper::Log>> {
        self.tier.log().map_err(tier_error)
    }

    pub(crate) fn start_retirements(&self) -> Result<()> {
        self.writes.member()?;
        self.tier.log().map_err(tier_error)?.start_retirements().map_err(rtdb_log::log_error)
    }

    /// Refreshes keeper hints until cancelled.
    /// A failed read keeps the last hints.
    pub(crate) async fn run_keepers(&self, cancellation: tokio_util::sync::CancellationToken) {
        loop {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return,
                _ = tokio::time::sleep(KEEPER_HINTS_EVERY) => {}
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
    pub(crate) fn over(
        identity: &NodeIdentity,
        storage_domain: &rtdb_keys::StorageDomain,
        keepers: KeeperBoundary,
        heads: Arc<dyn logkeeper::Objects>,
        feed_keys: rtdb_cell_records::records::ControlRecords,
        limits: CellLimits,
        scale: Scale,
        verifier: Arc<dyn EvidenceVerifier>,
        segment_keys: Arc<dyn SegmentKeys>,
        key_home: Arc<keyhome::KeyHome>,
        recovery_history: Option<RecoveryHistory>,
        cell_write_fence: Option<Arc<dyn CellWriteFence>>,
        frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
        effects: &Effects,
        readers: Option<Arc<dyn PoolClaims>>,
    ) -> Result<Arc<Self>> {
        if keepers.key() != identity.key().digest() {
            return Err(Anomaly::from_code(crate::errors::WRITER_KEY_MISMATCH, "The keepers' transport presents a key digest other than the node certificate's"));
        }
        let (cell, own) = placement(identity, storage_domain)?;
        let (writes, keepers, heads) = KeeperWrites::bound(identity, keepers, heads);
        let recovery = segment_shipper(recovery_history, &keepers)?;
        let verifier = keepers.verifier(verifier);
        let own_keepers = keepers.port();
        // The tier takes its root fetch at construction (API-v1), and the root fetch reads a parent's head through the
        // tier: it reaches the tier through a cell set once the tier is built.
        let built: Arc<OnceLock<Weak<LogTier>>> = Arc::new(OnceLock::new());
        let parent_roots = late_roots(Arc::clone(&built), &verifier);
        let config = scale.log_config(LogConfig::new(limits.quiet()));
        let pipeline_depth = NonZeroUsize::new(config.pipeline_depth)
            .ok_or_else(|| Anomaly::from_code(crate::errors::LOG_TIER_INPUT, "The pipeline depth is zero"))?;
        let tier = LogTier::new(
            keepers, heads.clone(), cell.clone(), own.clone(), limits.quiet_ms(), config, Arc::clone(&verifier), segment_keys,
            Arc::clone(&parent_roots) as Arc<dyn RootFetch>, rtdb_log::keeper::node_ports(effects),
        )
        .map_err(|refusal| Anomaly::from_code(crate::errors::LOG_TIER_INPUT, refusal.to_string()))?
        .with_frame_facts(frame_facts)
        .with_feed_key_lookup(Arc::new(BirthFeedKeys::new(feed_keys.clone())))
        .with_root_time(cold_root_time);
        let tier = Arc::new(tier);
        let _ = built.set(Arc::downgrade(&tier));
        let (claims, keeper_probe) = claim_keeper(&writes, readers, || {
            served_claims(&tier, identity, &feed_keys, &cell, &own, &verifier, effects)
        })?;
        let served_watch = claims.own().map(|own| Arc::new(ServedLogWatch::new(
            identity.node().to_string(), Arc::clone(own), Arc::clone(effects.monotonic()),
        )));
        Ok(Arc::new(Self {
            tier,
            writes,
            cell_id: cell,
            limits,
            verifier,
            segment_key_reconciliation: Arc::new(SegmentKeyHome(key_home)),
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
            own_keepers,
            wall_gap: Arc::new(rtdb_log::wall_gap::WallGap::new(Arc::clone(effects.wall()))),
            cell_write_fence,
            advances: advance_reads::AdvanceReads::new(),
            claims,
            served_watch,
            keeper_probe,
        }))
    }

}

/// The cell and the pool that the certificate of a node names, in the storage domain of its pool.
fn placement(identity: &NodeIdentity, storage_domain: &rtdb_keys::StorageDomain) -> Result<(CellId, PoolId)> {
    let cell = CellId::new(identity.scope().cell)
        .ok_or_else(|| Anomaly::from_code(crate::errors::CELL, "The node certificate names no valid cell"))?;
    let domain = DomainId::new(storage_domain.as_str())
        .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::POOL_DOMAIN, "The pool storage domain is not a valid Logkeeper domain"))?;
    let name = logkeeper_contract::PoolName::new(identity.scope().pool.as_str())
        .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::POOL, "The node certificate names no valid pool"))?;
    Ok((cell, PoolId::new(domain, name)))
}

fn segment_shipper(history: Option<RecoveryHistory>, keepers: &KeeperBoundary) -> Result<Option<SegmentShipper>> {
    let port = match keepers {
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

/// The parents' roots, read through the tier that `built` holds once it is built.
fn late_roots(built: Arc<OnceLock<Weak<LogTier>>>, verifier: &Arc<dyn EvidenceVerifier>) -> Arc<ParentRoots> {
    let logs: ParentLogs = Arc::new(move |_| {
        let log = built.get()?.upgrade()?.log().ok()?;
        Some(log as Arc<dyn HeadReads>)
    });
    Arc::new(ParentRoots::reading(logs, Arc::clone(verifier)))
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
    tier: &LogTier, identity: &NodeIdentity, records: &rtdb_cell_records::records::ControlRecords, cell: &CellId, own: &PoolId,
    verifier: &Arc<dyn EvidenceVerifier>, effects: &Effects,
) -> Result<Claims> {
    let roles = tier.log().map_err(tier_error)?;
    let node = logkeeper_contract::NodeId(identity.node().as_uuid().as_u128());
    let served = tier.scoped_heads().served_database(&roles, node).map_err(rtdb_log::log_error)?;
    let row = leaving::NodeRow {
        records: records.clone(), pool: Pool::new(own.name.as_str()),
        node: rtdb_store::register::NodeId::new(identity.node().to_string()),
    };
    let heads = Arc::new(NodeHeads::running(roles.clone(), Arc::new(row), cell.clone(), own.clone(), node));
    let probe = ProbeLog::of(Arc::clone(&heads), Arc::clone(&roles) as Arc<dyn logkeeper_contract::HeadReads>);
    let revocations = Arc::new(Revocations::over(
        heads, roles as Arc<dyn logkeeper_contract::HeadReads>, served, Arc::clone(verifier),
    ));
    let probe = NodeProbe::new(probe, Arc::clone(&revocations), Arc::clone(effects.monotonic()));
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
            return Err(rtdb_log::log_error(Refusal::NotInScope));
        }
        let log = self.tier.log().map_err(tier_error)?;
        let own = pool == self.own;
        let log = PoolLog::for_node(
            log, Arc::clone(&self.verifier), self.limits, Scope { cell: self.cell_id.clone(), pool }, self.claims.clone(),
        )
            .with_scoped_heads(self.tier.scoped_heads())
            .with_segment_key_reconciliation(Arc::clone(&self.segment_key_reconciliation))
            .with_wall_gap(Arc::clone(&self.wall_gap));
        let log = match &self.recovery {
            Some(shipper) => log.with_recovery_history(shipper.clone()),
            _ => log,
        };
        let log = match &self.cell_write_fence {
            Some(fence) => log.with_cell_write_fence(Arc::clone(fence)),
            None => log,
        };
        // Only a node of a segment's own pool asks its keepers to release it.
        Ok(if own {
            log.with_append_capacity(Arc::clone(&self.append_capacity)).with_own_keepers(Arc::clone(&self.own_keepers))
        } else {
            log
        })
    }
}

impl LogkeeperLogs {
    pub(crate) fn pool_feed(self: &Arc<Self>) -> Arc<rtdb_pool_feed::PoolFeed> {
        Arc::new(rtdb_pool_feed::PoolFeed::new(Arc::clone(self) as Arc<dyn KeeperAdvanceSource>))
    }

    pub(crate) fn lifecycle_logs(self: &Arc<Self>) -> LifecycleLogs {
        LifecycleLogs {
            pools: self.clone(),
            parent_roots: Some(Arc::clone(&self.parent_roots)),
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct KeeperCursorToken {
    owner: u128,
    generation: u128,
    seq: u64,
    delivered: Vec<(u128, u128, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replay: Option<KeeperReplayContinuation>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct KeeperReplayContinuation {
    through: Vec<u8>,
    point: (u128, u128, u64),
}

fn keeper_range(interval: &rtdb_log::feed_key::FeedInterval) -> std::result::Result<FeedKeyRange, Refusal> {
    let start = FeedKey::new(interval.start.clone()).ok_or(Refusal::Corrupted)?;
    let end = interval.end.as_ref().map(|e| FeedKey::new(e.clone()).ok_or(Refusal::Corrupted)).transpose()?;
    Ok(FeedKeyRange { start, end })
}

fn stream_interval(stream: &AdvanceStream) -> rtdb_log::feed_key::FeedInterval {
    rtdb_log::feed_key::FeedInterval {
        start: stream.range.start.as_bytes().to_vec(),
        end: stream.range.end.as_ref().map(|e| e.as_bytes().to_vec()),
    }
}

fn encode_cursor_token(cursor: &OwnerCursor, delivered: &AdvanceVector) -> Vec<u8> {
    encode_keeper_cursor(cursor, delivered, None)
}

fn encode_keeper_cursor(
    cursor: &OwnerCursor,
    delivered: &AdvanceVector,
    replay: Option<KeeperReplayContinuation>,
) -> Vec<u8> {
    let token = KeeperCursorToken {
        owner: cursor.owner.0,
        generation: cursor.generation,
        seq: cursor.seq,
        delivered: delivered
            .iter()
            .map(|(src, &seq)| (src.keeper.0, src.generation(), seq))
            .collect(),
        replay,
    };
    #[allow(clippy::expect_used, reason = "The token holds numbers and lists, which JSON always takes.")]
    serde_json::to_vec(&token).expect("KeeperCursorToken serializes")
}

fn decode_cursor_token(
    scope: &Scope,
    range_id: &RangeId,
    bytes: &[u8],
) -> std::result::Result<(OwnerCursor, AdvanceVector, Option<KeeperReplayContinuation>), ReadRangeError> {
    let token: KeeperCursorToken = serde_json::from_slice(bytes).map_err(|e| ReadRangeError::MalformedFrame {
        detail: format!("Malformed keeper cursor token: {e}"),
    })?;
    let range = keeper_range(&range_id.interval).map_err(|_| ReadRangeError::MalformedFrame {
        detail: "Invalid feed key interval in cursor".into(),
    })?;
    let cursor = OwnerCursor {
        stream: AdvanceStream { scope: scope.clone(), range, birth: range_id.birth_view },
        owner: KeeperId(token.owner),
        generation: token.generation,
        seq: token.seq,
    };
    let mut delivered = AdvanceVector::new();
    for (keeper, generation, seq) in token.delivered {
        let point = logkeeper_contract::AdvanceReplayPoint::new(KeeperId(keeper), generation, seq);
        delivered.insert(point.source, point.sequence);
    }
    Ok((cursor, delivered, token.replay))
}

struct KeeperReplayBounds {
    after: OwnerCursor,
    after_vec: AdvanceVector,
    through: OwnerCursor,
    through_vec: AdvanceVector,
    point: Option<AdvanceReplayPoint>,
}

fn checked_replay_bounds(
    scope: &Scope,
    range: &RangeId,
    after_bytes: &[u8],
    to_bytes: &[u8],
) -> std::result::Result<KeeperReplayBounds, ReadRangeError> {
    let (after, after_vec, replay) = decode_cursor_token(scope, range, after_bytes)?;
    if replay.as_ref().is_some_and(|resume| resume.through.as_slice() != to_bytes) {
        return Err(ReadRangeError::MalformedFrame {
            detail: "Keeper replay continuation has a different ceiling".into(),
        });
    }
    let (through, through_vec, nested_replay) = decode_cursor_token(scope, range, to_bytes)?;
    if nested_replay.is_some() {
        return Err(ReadRangeError::MalformedFrame {
            detail: "Keeper replay ceiling contains a continuation".into(),
        });
    }
    if after_vec.iter().any(|(source, &after)| through_vec.get(source).copied().unwrap_or(0) < after)
        || after.owner == through.owner && after.generation == through.generation && after.seq > through.seq
    {
        return Err(ReadRangeError::MalformedFrame {
            detail: "Keeper replay ceiling precedes its start".into(),
        });
    }
    let point = replay.map(|replay| {
        let (keeper, generation, seq) = replay.point;
        AdvanceReplayPoint::new(KeeperId(keeper), generation, seq)
    });
    Ok(KeeperReplayBounds { after, after_vec, through, through_vec, point })
}

/// The smallest interval that holds `first` and each of `rest`.
fn hull(first: &rtdb_log::feed_key::FeedInterval, rest: &[rtdb_log::feed_key::FeedInterval]) -> rtdb_log::feed_key::FeedInterval {
    let mut bounds = first.clone();
    for interval in rest {
        bounds.start = bounds.start.min(interval.start.clone());
        let ends = step::hull_ends(bounds.end.is_some(), interval.end.is_some());
        bounds.end = if ends { bounds.end.max(interval.end.clone()) } else { None };
    }
    bounds
}

/// What the owner of `cursor` had delivered there.
async fn delivered_at(log: &logkeeper::Log, cursor: &OwnerCursor) -> std::result::Result<AdvanceVector, Refusal> {
    if step::issued(cursor.seq) { log.advance_replay_vector(cursor).await } else { Ok(AdvanceVector::new()) }
}

/// The range of the stream of `cursor`, which a reader starts at `cursor`.
fn range_from(cursor: &OwnerCursor, stream: &AdvanceStream, delivered: &AdvanceVector) -> RangeRef {
    let range_id = RangeId { interval: stream_interval(stream), birth_view: stream.birth };
    RangeRef { range_id: range_id.clone(), start_cursor: RangeCursor { range_id, at: encode_cursor_token(cursor, delivered) } }
}

/// Where a reader of `range_id` goes on after a page that ended at `next`.
async fn page_end(
    log: &logkeeper::Log, range_id: &RangeId, next: &OwnerCursor, delivered: AdvanceVector, successors: &[OwnerCursor],
) -> std::result::Result<RangePageEnd, ReadRangeError> {
    if step::range_continues(successors.len()) {
        let delivered = delivered_through(log, next, delivered).await?;
        let next_cursor = RangeCursor { range_id: range_id.clone(), at: encode_cursor_token(next, &delivered) };
        return Ok(RangePageEnd::More { next_cursor });
    }
    let mut ranges = Vec::with_capacity(successors.len());
    for successor in successors {
        let delivered = delivered_at(log, successor).await.map_err(ReadRangeError::KeeperRefused)?;
        ranges.push(range_from(successor, &successor.stream, &delivered));
    }
    let start_cursors = ranges.iter().map(|range| range.start_cursor.clone()).collect();
    Ok(RangePageEnd::Successors { ranges, start_cursors })
}

/// `delivered` with what the owner of `next` had delivered there.
async fn delivered_through(
    log: &logkeeper::Log, next: &OwnerCursor, mut delivered: AdvanceVector,
) -> std::result::Result<AdvanceVector, ReadRangeError> {
    for (source, seq) in delivered_at(log, next).await.map_err(ReadRangeError::KeeperRefused)? {
        let latest = step::later_sequence(delivered.get(&source).copied(), seq);
        delivered.insert(source, latest);
    }
    Ok(delivered)
}

impl LogkeeperLogs {
    /// The next page of an owner. A cursor below its floor is refused with a cursor at the floor.
    async fn owner_page(
        log: &logkeeper::Log, range: &FeedKeyRange, owner_cursor: &OwnerCursor, delivered: &AdvanceVector, limit: usize,
    ) -> std::result::Result<OwnerPage, ReadRangeError> {
        let routing = log
            .advance_routes(range, std::slice::from_ref(&owner_cursor.stream))
            .await
            .map_err(ReadRangeError::KeeperRefused)?;
        let route = routing
            .routes
            .into_iter()
            .find(|r| r.stream == owner_cursor.stream)
            .ok_or_else(|| ReadRangeError::CursorExpired { keeper_floor: Vec::new() })?;
        let page = match log
            .advances_from(&route.stream, routing.view, &route.owners, Some(owner_cursor), Some(delivered), range, limit)
            .await
        {
            Ok(page) => page,
            Err(Refusal::CursorExpired { floor }) => {
                let floor_vec = if floor.seq != 0 {
                    log.advance_replay_vector(&floor)
                        .await
                        .map_err(ReadRangeError::KeeperRefused)?
                } else {
                    AdvanceVector::new()
                };
                return Err(ReadRangeError::CursorExpired {
                    keeper_floor: encode_cursor_token(&floor, &floor_vec),
                });
            }
            Err(error) => return Err(ReadRangeError::KeeperRefused(error)),
        };
        Ok(page)
    }

    /// One advance with the head that its database has now. `source_id` names the owner that gave it.
    async fn keeper_advance(&self, entry: OwnerAdvance, source_id: u64) -> std::result::Result<KeeperAdvance, ReadRangeError> {
        let scoped_heads = self.tier.scoped_heads();
        let evidence = entry.advance.evidence;
        let db = evidence.genesis.db.clone();
        // Every subscriber reading this advance shares one head-register read of it.
        let advance = (db.clone(), evidence.segment, evidence.seal.last);
        let observed = self.advances.head(advance, || {
            let (heads, db) = (Arc::clone(&scoped_heads), db.clone());
            async move { heads.read(&db, None).await.map(Arc::new) }.boxed()
        }).await.map_err(ReadRangeError::KeeperRefused)?;
        let birth = observed.birth(&db).map_err(rtdb_log::log_error)
            .and_then(|birth| birth.map(|birth| birth.encode().map(bytes::Bytes::from)).transpose());
        let standing = match rtdb_cell::head_evidence::feed_end(&observed.head.value) {
            Ok(Some(end)) => Ok(FeedStanding::Ended(end)),
            Ok(None) => {
                let bytes = scoped_heads.read_control_record(&db, &observed.head.annex, ControlKind::Standing)
                    .await.map_err(ReadRangeError::KeeperRefused)?;
                rtdb_cell::head_access::decode_feed_standing(&bytes)
            }
            Err(error) => Err(error),
        };
        Ok(KeeperAdvance {
            db,
            standing,
            feed_key: evidence.feed_key.into(),
            head_version: observed.head.version.0,
            head: observed.head.value.clone(),
            annex_bytes: observed.head.annex.clone(),
            previous_fired_root: None,
            source_id,
            source_seq: entry.seq,
            seal: Some((evidence.genesis, evidence.seal)),
            birth,
        })
    }
}

#[async_trait::async_trait]
impl KeeperAdvanceSource for LogkeeperLogs {
    async fn lookup(&self, selection: &[rtdb_log::feed_key::FeedInterval]) -> std::result::Result<Vec<RangeRef>, Refusal> {
        let Some((first, rest)) = selection.split_first() else {
            return Ok(Vec::new());
        };
        let log = self.tier.log().map_err(|_| Refusal::Unreachable)?;
        let range = keeper_range(&hull(first, rest))?;
        let routing = log.advance_routes(&range, &[]).await?;
        let mut refs = Vec::new();
        for route in routing.routes {
            let interval = stream_interval(&route.stream);
            if !step::route_taken(route.active, selection.iter().any(|selected| interval.intersects(selected))) {
                continue;
            }
            let cursor = log.advance_position(&route.stream, routing.view, &route.owners).await?;
            let delivered = delivered_at(&log, &cursor).await?;
            refs.push(range_from(&cursor, &route.stream, &delivered));
        }
        Ok(refs)
    }

    async fn read(&self, cursor: &RangeCursor, limit: usize) -> std::result::Result<RangePage, ReadRangeError> {
        let scope = Scope { cell: self.cell_id.clone(), pool: self.own.clone() };
        let (owner_cursor, delivered, replay) = decode_cursor_token(&scope, &cursor.range_id, &cursor.at)?;
        if let Some(replay) = replay {
            return Err(ReadRangeError::CursorExpired { keeper_floor: replay.through });
        }
        let log = self.tier.log().map_err(|_| ReadRangeError::KeeperRefused(Refusal::Unreachable))?;
        let range = keeper_range(&cursor.range_id.interval).map_err(|_| ReadRangeError::MalformedFrame {
            detail: "Invalid feed key interval".into(),
        })?;
        let OwnerPage { entries: advances, next, complete_through, successors } =
            Self::owner_page(&log, &range, &owner_cursor, &delivered, limit).await?;
        let source_id = step::owner_name(next.owner.0);
        let mut entries = Vec::with_capacity(advances.len());
        for advance in advances {
            entries.push(self.keeper_advance(advance, source_id).await?);
        }
        let end = page_end(&log, &cursor.range_id, &next, delivered, &successors).await?;
        Ok(RangePage { entries, end, complete_through_us: complete_through })
    }

    fn admits_replay_bounds(&self, after: &RangeCursor, through: &RangeCursor) -> bool {
        let scope = Scope { cell: self.cell_id.clone(), pool: self.own.clone() };
        after.range_id == through.range_id
            && checked_replay_bounds(&scope, &after.range_id, &after.at, &through.at).is_ok()
    }

    async fn replay(
        &self,
        cursor: &RangeCursor,
        span: &ReplaySpan<'_>,
    ) -> std::result::Result<ReplayOutcome, ReadRangeError> {
        let scope = Scope { cell: self.cell_id.clone(), pool: self.own.clone() };
        let to_bytes = span.to.as_deref().unwrap_or(&[]);
        if to_bytes.is_empty() {
            let (_, _, replay) = decode_cursor_token(&scope, &cursor.range_id, &cursor.at)?;
            if replay.is_some() {
                return Err(ReadRangeError::MalformedFrame {
                    detail: "Keeper replay continuation has no ceiling".into(),
                });
            }
            return Ok(ReplayOutcome::ReplayRefused {
                gap: ReplayGap {
                    range: cursor.range_id.clone(),
                    from: cursor.at.clone(),
                    to: Vec::new(),
                },
            });
        }
        let KeeperReplayBounds { after: after_cursor, after_vec, through: through_cursor, through_vec, point } =
            checked_replay_bounds(&scope, &cursor.range_id, &cursor.at, to_bytes)?;
        let log = self.tier.log().map_err(|_| ReadRangeError::KeeperRefused(Refusal::Unreachable))?;
        let range = keeper_range(&cursor.range_id.interval).map_err(|_| ReadRangeError::MalformedFrame {
            detail: "Invalid feed key interval".into(),
        })?;
        let routing = log
            .advance_routes(&range, std::slice::from_ref(&after_cursor.stream))
            .await
            .map_err(ReadRangeError::KeeperRefused)?;
        let Some(route) = routing.routes.into_iter().find(|r| r.stream == after_cursor.stream) else {
            return Ok(ReplayOutcome::ReplayRefused {
                gap: ReplayGap {
                    range: cursor.range_id.clone(),
                    from: cursor.at.clone(),
                    to: to_bytes.to_vec(),
                },
            });
        };
        let page = match log
            .replay_advances(
                &route.stream,
                routing.view,
                &route.owners,
                &range,
                &after_vec,
                &through_vec,
                point,
                span.limit,
            )
            .await
        {
            Ok(page) => page,
            Err(Refusal::CursorExpired { .. } | Refusal::NotFound) => {
                return Ok(ReplayOutcome::ReplayRefused {
                    gap: ReplayGap {
                        range: cursor.range_id.clone(),
                        from: cursor.at.clone(),
                        to: to_bytes.to_vec(),
                    },
                });
            }
            Err(error) => return Err(ReadRangeError::KeeperRefused(error)),
        };

        // A replay coordinate names a historical commit but carries neither the head selected at
        // publication nor its seal. The current head register cannot supply that opening.
        if page.changes.iter().any(|change| {
            span.selection.iter().any(|interval| interval.contains(change.feed_key.as_bytes()))
        }) {
            return Ok(ReplayOutcome::ReplayRefused {
                gap: ReplayGap {
                    range: cursor.range_id.clone(),
                    from: cursor.at.clone(),
                    to: to_bytes.to_vec(),
                },
            });
        }

        let next = if page.more {
            let last = page.changes.last().ok_or_else(|| ReadRangeError::MalformedFrame {
                detail: "Keeper repair returned a continuation without any change".into(),
            })?.point;
            let replay = KeeperReplayContinuation {
                through: to_bytes.to_vec(),
                point: (last.source.keeper.0, last.source.generation(), last.sequence),
            };
            encode_keeper_cursor(&after_cursor, &after_vec, Some(replay))
        } else {
            encode_cursor_token(&through_cursor, &through_vec)
        };
        Ok(ReplayOutcome::Page {
            examined: page.changes.len(),
            page: RangePage {
                entries: Vec::new(),
                complete_through_us: None,
                end: RangePageEnd::More {
                    next_cursor: RangeCursor {
                        range_id: cursor.range_id.clone(),
                        at: next,
                    },
                },
            },
        })
    }

    /// One held read at `cursor`'s owner, shared with every subscriber on this node waiting at the same cursor, and
    /// joined again while it answers `Elapsed` before `bound`: nothing polls the owner's tail.
    async fn await_advance(
        &self,
        cursor: &RangeCursor,
        bound: Duration,
    ) -> std::result::Result<AdvanceWait, ReadRangeError> {
        let scope = Scope { cell: self.cell_id.clone(), pool: self.own.clone() };
        let (owner_cursor, _, _) = decode_cursor_token(&scope, &cursor.range_id, &cursor.at)?;
        let range = keeper_range(&cursor.range_id.interval).map_err(|_| ReadRangeError::MalformedFrame {
            detail: "Invalid feed key interval".into(),
        })?;
        let deadline = tokio::time::Instant::now() + bound;
        loop {
            let log = self.tier.log().map_err(|_| ReadRangeError::KeeperRefused(Refusal::Unreachable))?;
            let held = self.advances.wait(log, range.clone(), owner_cursor.clone());
            match tokio::time::timeout_at(deadline, held).await {
                Err(_) => return Ok(AdvanceWait::Elapsed),
                Ok(Ok(AdvanceWait::Elapsed)) if tokio::time::Instant::now() < deadline => continue,
                Ok(answer) => return answer,
            }
        }
    }
}

fn tier_error(error: std::io::Error) -> Anomaly {
    let code = match error.kind() {
        std::io::ErrorKind::InvalidInput => crate::errors::LOG_TIER_INPUT,
        _ => crate::errors::LOG_TIER,
    };
    Anomaly::from_code(code, error.to_string())
}

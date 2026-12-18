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
    IdentityVerifier, KeeperId, OwnerCursor, PoolFeed, PoolId, Refusal, RootFetch, Scope,
    SegmentKeys,
};
use rtdb_store::register::Pool;
use rtdb_identity::NodeIdentity;
use rtdb_effects::Effects;
use rtdb_log::{CellLimits, PoolLog, head_annex::ControlKind};
use rtdb_log::append_capacity::AppendCapacity;
use rtdb_log::database_scope::{CellWriteFence, KeyTombstone, SegmentKeyReconciliation, UnretiredSegmentPage};
use rtdb_log::keeper::{KeeperBoundary, LogTier, Scale};
use rtdb_log::recovery_history::{RecoveryHistory, SegmentShipper};
use rtdb_value::error::{Anomaly, Result};
use futures::FutureExt;

mod advance_reads;

#[cfg(test)]
mod tests;

struct SegmentKeyHome(Arc<keyhome::KeyHome>);

impl SegmentKeyReconciliation for SegmentKeyHome {
    fn reconcile(
        &self, db: logkeeper_contract::DbId, segment: logkeeper_contract::SegmentId,
    ) -> logkeeper_contract::BoxFuture<'_, KeyTombstone> {
        Box::pin(async move {
            // This is the pinned Logkeeper locator. The wrapping pool can change after Move.
            let path = format!("db/{:032x}/seg/{:032x}", db.0, segment.0);
            if !matches!(self.0.read(&path).await, Err(keyhome::Error::Punctured)) {
                return KeyTombstone::Pending;
            }
            match self.0.commit(&path, keyhome::Change::Keep).await {
                Ok(settled) if matches!(settled.held, keyhome::Held::Retired) => KeyTombstone::Retired,
                _ => KeyTombstone::Pending,
            }
        })
    }

    fn unretired(
        &self, db: logkeeper_contract::DbId,
    ) -> logkeeper_contract::BoxFuture<'_, Result<Vec<logkeeper_contract::SegmentId>>> {
        use logkeeper_contract::{Refusal, SegmentId};

        Box::pin(async move {
            let prefix = format!("db/{:032x}/seg/", db.0);
            let paths = self.0.unretired(&prefix).await.map_err(|error| rtdb_log::log_error(match error {
                keyhome::Error::Denied { operation, object } => Refusal::StorageDenied { operation, object },
                _ => Refusal::Unreachable,
            }))?;
            paths.iter().map(|path| {
                path.strip_prefix(&prefix).filter(|name| name.len() == 32)
                    .and_then(|name| u128::from_str_radix(name, 16).ok()).map(SegmentId)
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
        use logkeeper_contract::{Refusal, SegmentId};

        Box::pin(async move {
            let prefix = format!("db/{:032x}/seg/", db.0);
            let after_path = after.map(|segment| format!("{prefix}{:032x}", segment.0));
            let page = self
                .0
                .unretired_page(&prefix, after_path.as_deref(), limit)
                .await
                .map_err(|error| rtdb_log::log_error(match error {
                    keyhome::Error::Denied { operation, object } => Refusal::StorageDenied { operation, object },
                    keyhome::Error::Invalid(_) => Refusal::InvalidBasis,
                    keyhome::Error::Corrupt(_) | keyhome::Error::Diverged(_) => Refusal::Corrupted,
                    _ => Refusal::Unreachable,
                }))?;
            let parse_seg = |path: &str| {
                path.strip_prefix(&prefix)
                    .filter(|name| {
                        name.len() == 32
                            && name.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
                    })
                    .and_then(|name| u128::from_str_radix(name, 16).ok())
                    .map(SegmentId)
                    .ok_or_else(|| rtdb_log::log_error(Refusal::Corrupted))
            };
            let segments = page.paths.iter().map(|path| parse_seg(path)).collect::<Result<Vec<_>>>()?;
            let next_after = page.next_after.as_deref().map(parse_seg).transpose()?;
            Ok(UnretiredSegmentPage { segments, next_after })
        })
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
    cell_id: CellId,
    limits: CellLimits,
    verifier: Arc<dyn IdentityVerifier>,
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
    cell_write_fence: Option<Arc<dyn CellWriteFence>>,
    /// The held tail reads and head reads every pool-feed subscriber on this node shares.
    advances: advance_reads::AdvanceReads,
}

/// How often a node re-reads the keeper hints.
const KEEPER_HINTS_EVERY: Duration = Duration::from_secs(10);

/// How long a root fetch waits on a read of a database's current head.
const ROOT_HEAD_BOUND: Duration = Duration::from_secs(5);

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

impl LogkeeperLogs {
    /// Re-reads the leaves of this node's hash points in the cell's keeper hints.
    /// The transport dials the learned addresses until their hints expire.
    /// Returns how many are eligible.
    pub(crate) async fn refresh_keepers(&self) -> Result<usize> {
        self.tier.refresh_keepers().await.map_err(rtdb_log::log_error)
    }

    /// Refreshes keeper hints until cancelled.
    /// A failed read keeps the last hints.
    pub(crate) async fn run_keepers(&self, cancellation: tokio_util::sync::CancellationToken) {
        loop {
            tokio::select! {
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
        verifier: Arc<dyn IdentityVerifier>,
        segment_keys: Arc<dyn SegmentKeys>,
        key_home: Arc<keyhome::KeyHome>,
        recovery_history: Option<RecoveryHistory>,
        cell_write_fence: Option<Arc<dyn CellWriteFence>>,
        frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
        effects: &Effects,
    ) -> Result<Arc<Self>> {
        let recovery = match (recovery_history, &keepers) {
            (None, _) => None,
            (Some(history), KeeperBoundary::Standard { port, .. }) => Some(SegmentShipper::new(Arc::clone(port), history)),
            (Some(_), KeeperBoundary::LocalSingleKeeper { .. }) => {
                return Err(Anomaly::from_code(crate::errors::LOG_TIER_INPUT, "Recovery history requires standard keeper replication"));
            }
        };
        if keepers.key() != identity.key().digest() {
            return Err(Anomaly::from_code(crate::errors::WRITER_KEY_MISMATCH, "The keepers' transport presents a key digest other than the node certificate's"));
        }
        let cell = CellId::new(identity.scope().cell)
            .ok_or_else(|| Anomaly::from_code(crate::errors::CELL, "The node certificate names no valid cell"))?;
        let domain = DomainId::new(storage_domain.as_str())
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::POOL_DOMAIN, "The pool storage domain is not a valid Logkeeper domain"))?;
        let name = logkeeper_contract::PoolName::new(identity.scope().pool.as_str())
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::POOL, "The node certificate names no valid pool"))?;
        let own = PoolId::new(domain, name);
        let verifier = keepers.verifier(verifier);
        // The tier takes its root fetch at construction (API-v1), and the root fetch reads a parent's head through the
        // tier: it reaches the tier through a cell set once the tier is built.
        let built: Arc<OnceLock<Weak<LogTier>>> = Arc::new(OnceLock::new());
        let parent_roots = Arc::new(match tokio::runtime::Handle::try_current() {
            Ok(_) => {
                let heads = Arc::clone(&built);
                let logs: ParentLogs = Arc::new(move |_| {
                    let log = heads.get()?.upgrade()?.log().ok()?;
                    Some(log as Arc<dyn HeadReads>)
                });
                ParentRoots::reading(logs, Arc::clone(&verifier))
            }
            Err(_) => ParentRoots::cached(),
        });
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let roots_weak = Arc::downgrade(&parent_roots);
            let heads = Arc::clone(&built);
            let verifier = Arc::clone(&verifier);
            let objects = rtdb_writer::root_fetch::BlockingFetch::start(runtime.clone()).ok();
            parent_roots.set_sync_fallback(Arc::new(move |parent, digest| {
                let roots = roots_weak.upgrade()?;
                if let (Some(store), Some(objects)) = (roots.object_store(), &objects) {
                    let (db, digest) = (parent.clone(), *digest);
                    let fetched = objects.run(rtdb_fold_persisted::durable_roots::STORE_BOUND, async move {
                        rtdb_fold_persisted::durable_roots::fetch_from_store(store.as_ref(), &db, &digest).await
                    });
                    if let Some(rtdb_fold_persisted::durable_roots::RootFetchOutcome::Found(root)) = fetched {
                        return Some(root);
                    }
                }
                if tokio::runtime::Handle::try_current().is_ok_and(|c| c.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread) {
                    return None;
                }
                let log: Arc<dyn HeadReads> = heads.get()?.upgrade()?.log().ok()?;
                let verifier = Arc::clone(&verifier);
                let parent = parent.clone();
                let (sent, received) = std::sync::mpsc::sync_channel(1);
                runtime.spawn(async move {
                    let head = log.head(&parent).await.ok().flatten().map(|versioned| versioned.value);
                    let root = head.and_then(|head| rtdb_fold_persisted::durable_roots::fetched_cold_head(&parent, &head, verifier.as_ref()));
                    let _ = sent.send(root);
                });
                let (found, root) = received.recv_timeout(ROOT_HEAD_BOUND).ok()??;
                (found == *digest).then_some(root)
            }));
        }
        let wall = Arc::clone(effects.wall());
        let config = scale.log_config(LogConfig::new(limits.quiet()));
        let pipeline_depth = config.pipeline_depth;
        let tier = LogTier::new(
            keepers,
            heads.clone(),
            cell.clone(),
            own.clone(),
            limits.quiet_ms(),
            config,
            Arc::clone(&verifier),
            segment_keys,
            Arc::clone(&parent_roots) as Arc<dyn RootFetch>,
        )
        .map_err(|refusal| Anomaly::from_code(crate::errors::LOG_TIER_INPUT, refusal.to_string()))?
        .with_frame_facts(frame_facts)
        .with_feed_key_lookup(Arc::new(BirthFeedKeys::new(feed_keys.clone())))
        .with_root_time(cold_root_time);
        let tier = Arc::new(tier);
        let _ = built.set(Arc::downgrade(&tier));
        Ok(Arc::new(Self {
            tier,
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
                NonZeroUsize::new(pipeline_depth).expect("the log tier validated the pipeline depth"),
                Arc::clone(effects.monotonic()),
            ).with_burst_capacity(scale.burst_capacity)),
            recovery,
            cell_write_fence,
            advances: advance_reads::AdvanceReads::new(),
        }))
    }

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
        let log = PoolLog::new(log, Arc::clone(&self.verifier), self.limits, Scope { cell: self.cell_id.clone(), pool })
            .with_clock_bounds(self.limits.clock_bounds)
            .with_scoped_heads(self.tier.scoped_heads())
            .with_segment_key_reconciliation(Arc::clone(&self.segment_key_reconciliation));
        let log = match &self.recovery {
            Some(shipper) => log.with_recovery_history(shipper.clone()),
            _ => log,
        };
        let log = match &self.cell_write_fence {
            Some(fence) => log.with_cell_write_fence(Arc::clone(fence)),
            None => log,
        };
        Ok(if own { log.with_append_capacity(Arc::clone(&self.append_capacity)) } else { log })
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

#[async_trait::async_trait]
impl KeeperAdvanceSource for LogkeeperLogs {
    async fn lookup(&self, selection: &[rtdb_log::feed_key::FeedInterval]) -> std::result::Result<Vec<RangeRef>, Refusal> {
        let Some(first) = selection.first() else {
            return Ok(Vec::new());
        };
        let mut bounds = first.clone();
        for interval in &selection[1..] {
            bounds.start = bounds.start.min(interval.start.clone());
            bounds.end = match (bounds.end, &interval.end) {
                (Some(left), Some(right)) => Some(left.max(right.clone())),
                _ => None,
            };
        }
        let log = self.tier.log().map_err(|_| Refusal::Unreachable)?;
        let range = keeper_range(&bounds)?;
        let routing = log.advance_routes(&range, &[]).await?;
        let mut refs = Vec::new();
        for route in routing.routes {
            let interval = stream_interval(&route.stream);
            if !route.active || !selection.iter().any(|selected| interval.intersects(selected)) {
                continue;
            }
            let cursor = log.advance_position(&route.stream, routing.view, &route.owners).await?;
            let delivered = if cursor.seq != 0 {
                log.advance_replay_vector(&cursor).await?
            } else {
                AdvanceVector::new()
            };
            let range_id = RangeId {
                interval,
                birth_view: route.stream.birth,
            };
            let start_cursor = RangeCursor {
                range_id: range_id.clone(),
                at: encode_cursor_token(&cursor, &delivered),
            };
            refs.push(RangeRef { range_id, start_cursor });
        }
        Ok(refs)
    }

    async fn read(&self, cursor: &RangeCursor, limit: usize) -> std::result::Result<RangePage, ReadRangeError> {
        let scope = Scope { cell: self.cell_id.clone(), pool: self.own.clone() };
        let (owner_cursor, mut delivered, replay) = decode_cursor_token(&scope, &cursor.range_id, &cursor.at)?;
        if let Some(replay) = replay {
            return Err(ReadRangeError::CursorExpired { keeper_floor: replay.through });
        }
        let log = self.tier.log().map_err(|_| ReadRangeError::KeeperRefused(Refusal::Unreachable))?;
        let range = keeper_range(&cursor.range_id.interval).map_err(|_| ReadRangeError::MalformedFrame {
            detail: "Invalid feed key interval".into(),
        })?;
        let routing = log
            .advance_routes(&range, std::slice::from_ref(&owner_cursor.stream))
            .await
            .map_err(ReadRangeError::KeeperRefused)?;
        let route = routing
            .routes
            .into_iter()
            .find(|r| r.stream == owner_cursor.stream)
            .ok_or_else(|| ReadRangeError::CursorExpired { keeper_floor: Vec::new() })?;
        let page = match log
            .advances_from(
                &route.stream,
                routing.view,
                &route.owners,
                Some(&owner_cursor),
                Some(&delivered),
                &range,
                limit,
            )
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

        let scoped_heads = self.tier.scoped_heads();
        let mut entries = Vec::with_capacity(page.entries.len());
        for entry in page.entries {
            let evidence = entry.advance.evidence;
            let db = evidence.genesis.db.clone();
            // Every subscriber reading this advance shares one head-register read of it.
            let advance = (db.clone(), evidence.segment, evidence.seal.last);
            let observed = self.advances.head(advance, || {
                let (heads, db) = (Arc::clone(&scoped_heads), db.clone());
                async move { heads.read(&db, None).await.map(Arc::new) }.boxed()
            }).await.map_err(ReadRangeError::KeeperRefused)?;
            let birth = observed
                .birth(&db)
                .ok()
                .flatten()
                .and_then(|b| b.encode().ok())
                .map(bytes::Bytes::from);
            let standing = if matches!(&observed.head.value, logkeeper_contract::Head::End { .. }) {
                Ok(FeedStanding::Serving)
            } else {
                let bytes = scoped_heads.read_control_record(&db, &observed.head.annex, ControlKind::Standing)
                    .await.map_err(ReadRangeError::KeeperRefused)?;
                rtdb_cell::head_access::decode_feed_standing(&bytes)
            };
            entries.push(KeeperAdvance {
                db,
                standing,
                feed_key: evidence.feed_key.into(),
                head_version: observed.head.version.0,
                head: observed.head.value.clone(),
                annex_bytes: observed.head.annex.clone(),
                previous_fired_root: None,
                source_id: page.next.owner.0 as u64,
                source_seq: entry.seq,
                seal: Some((evidence.genesis, evidence.seal)),
                birth,
            });
        }

        let end = if !page.successors.is_empty() {
            let mut ranges = Vec::with_capacity(page.successors.len());
            let mut start_cursors = Vec::with_capacity(page.successors.len());
            for succ in page.successors {
                let succ_vec = if succ.seq != 0 {
                    log.advance_replay_vector(&succ)
                        .await
                        .map_err(ReadRangeError::KeeperRefused)?
                } else {
                    AdvanceVector::new()
                };
                let range_id = RangeId {
                    interval: stream_interval(&succ.stream),
                    birth_view: succ.stream.birth,
                };
                let start_cursor = RangeCursor {
                    range_id: range_id.clone(),
                    at: encode_cursor_token(&succ, &succ_vec),
                };
                ranges.push(RangeRef { range_id, start_cursor: start_cursor.clone() });
                start_cursors.push(start_cursor);
            }
            RangePageEnd::Successors { ranges, start_cursors }
        } else {
            if page.next.seq != 0 {
                let local = log
                    .advance_replay_vector(&page.next)
                    .await
                    .map_err(ReadRangeError::KeeperRefused)?;
                for (source, seq) in local {
                    delivered.entry(source).and_modify(|s| *s = (*s).max(seq)).or_insert(seq);
                }
            }
            RangePageEnd::More {
                next_cursor: RangeCursor {
                    range_id: cursor.range_id.clone(),
                    at: encode_cursor_token(&page.next, &delivered),
                },
            }
        };

        Ok(RangePage { entries, end, complete_through_us: page.complete_through })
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

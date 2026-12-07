//! Single pool-feed reader (`PoolFeed`) and per-subscriber Active Object (`FeedSubscription`)
//! over Logkeeper's head-advance stream ONLY
//! (Pass C §1.8, §2, §3.3, §3.5, T27, T28, T29, T31, T32, binding Amendment 7 & Amendment 11).
//!
//! Binding Amendment 11 (LKVIEW-v1):
//! - Logkeeper owns ranges and membership in one view epoch (`view_epoch`).
//! - [`FeedPosition`] is an opaque wrapper over per-range cursors (`RangeCursor`) and their
//!   split/merge successors.
//! - Closed ranges stay readable through retention before advancing to successors.
//! - `keeper_floor` replay is lossless, returning a repaired [`FeedPosition`].
//! - Clients only ever ask by feed-key interval (`FeedInterval`); there is no first-key-byte
//!   shard rule.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use logkeeper_contract::{DbRef, EndCause, Head, OwnerCursor, Refusal};
use rtdb_log::feed_key::FeedInterval;
use rtdb_log::head_annex::HeadAnnex;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::standing::{Service, Standing, TerminalDecision};

const POSITION_TAG: &[u8] = b"rtdb/pool-feed-pos/v1\0";

/// One LKVIEW-v1 range cursor inside [`FeedPosition`]: the feed-key interval, its active
/// Logkeeper owner cursor, and any split/merge successor cursors handed off when the range closes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeCursor {
    pub interval_start: Vec<u8>,
    pub interval_end: Option<Vec<u8>>,
    pub owner_id: u64,
    pub epoch: u64,
    pub sequence: u64,
    #[serde(default)]
    pub closed: bool,
    #[serde(default)]
    pub successors: Vec<RangeCursor>,
}

impl RangeCursor {
    pub fn from_owner_cursor(interval: &FeedInterval, cursor: &OwnerCursor, closed: bool) -> Self {
        Self {
            interval_start: interval.start.to_vec(),
            interval_end: interval.end.as_ref().map(|e| e.to_vec()),
            owner_id: cursor.owner,
            epoch: cursor.epoch,
            sequence: cursor.seq,
            closed,
            successors: Vec::new(),
        }
    }

    /// Replaces a closed, drained range with its split/merge successors (Amendment 11).
    pub fn expand_drained(self) -> Vec<RangeCursor> {
        if self.closed && !self.successors.is_empty() {
            self.successors
        } else {
            vec![self]
        }
    }
}

/// Opaque pool-feed position wrapping LKVIEW-v1 view epoch, per-range cursors, and split/merge
/// successors (Pass C §1.8, Amendment 11).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeedPosition {
    pub view_epoch: u64,
    pub ranges: Vec<RangeCursor>,
}

impl FeedPosition {
    pub fn new(view_epoch: u64, ranges: Vec<RangeCursor>) -> Self {
        Self { view_epoch, ranges }
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let body = serde_json::to_vec(self)
            .map_err(|e| Anomaly::fault("rtdb.pool_feed/codec", e.to_string()))?;
        let mut out = Vec::with_capacity(POSITION_TAG.len() + body.len());
        out.extend_from_slice(POSITION_TAG);
        out.extend_from_slice(&body);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let body = bytes.strip_prefix(POSITION_TAG).ok_or_else(|| {
            Anomaly::incorrect("rtdb.pool_feed/malformed-position", "Unknown PoolFeed position tag")
        })?;
        serde_json::from_slice(body)
            .map_err(|e| Anomaly::incorrect("rtdb.pool_feed/malformed-position", e.to_string()))
    }

    /// Repairs a range cursor to `keeper_floor` for lossless replay (Amendment 11).
    pub fn repair_floor(&self, owner_id: u64, epoch: u64, keeper_floor: u64) -> Self {
        let mut repaired = self.clone();
        for range in &mut repaired.ranges {
            if range.owner_id == owner_id && range.epoch == epoch && range.sequence < keeper_floor {
                range.sequence = keeper_floor;
            }
        }
        repaired
    }

    /// Expands any closed ranges that have finished draining into their successor ranges.
    pub fn advance_closed_ranges(self) -> Self {
        let ranges = self.ranges.into_iter().flat_map(RangeCursor::expand_drained).collect();
        Self { view_epoch: self.view_epoch, ranges }
    }
}

/// Pure classification of a committed head transition (Pass C §3.3, T28, T31, T32, Amendment 7).
///
/// Carries no cause field, no database-deadline `Due` kind, and no `RootsRotated` event
/// (pass M's grant-root follower delivers rotations). Keeps `RowDue` per Amendment 7.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedChangeKind {
    Hot { writer_epoch: u64 },
    Cold { through: u64 },
    Suspended,
    Resuming,
    Quarantined,
    /// Kept per binding Amendment 7: row-deadline fired root advanced.
    RowDue { fired_root: [u8; 32] },
    Ended(TerminalDecision),
}

/// Pure head classifier in `rtdb-cell` (T28): inspects only the committed `Head`, `HeadAnnex`,
/// and `Standing` control section.
pub fn classify_head(
    head: &Head,
    annex: &HeadAnnex,
    standing: &Standing,
    previous_fired_root: Option<[u8; 32]>,
) -> FeedChangeKind {
    if let Standing::Ended(decision) = standing {
        return FeedChangeKind::Ended(decision.clone());
    }
    if let Head::End { end, cause, .. } = head {
        let decision = match cause {
            EndCause::Moved { to, .. } => TerminalDecision::Moved {
                to_pool: to.as_str().to_owned(),
                end_position: end.0,
            },
            EndCause::Lost { successor, .. } => TerminalDecision::Lost {
                successor: uuid::Uuid::from_u128(successor.0),
                end_position: end.0,
            },
            EndCause::Terminal { memo, .. } if memo.is_empty() => {
                TerminalDecision::Dropped { end_position: end.0 }
            }
            EndCause::Terminal { .. } | EndCause::Split { .. } => {
                TerminalDecision::Dropped { end_position: end.0 }
            }
        };
        return FeedChangeKind::Ended(decision);
    }
    if standing.is_quarantined() {
        return FeedChangeKind::Quarantined;
    }
    if let Some(fired_root) = annex.row_deadlines.fired
        && previous_fired_root != Some(fired_root)
    {
        return FeedChangeKind::RowDue { fired_root };
    }
    if let Standing::Live { service, .. } = standing {
        match service {
            Service::Suspending { .. } | Service::Suspended { .. } => return FeedChangeKind::Suspended,
            Service::Resuming { .. } => return FeedChangeKind::Resuming,
            Service::Serving { .. } => {}
        }
    }
    match head {
        Head::Hot { .. } => FeedChangeKind::Hot { writer_epoch: head.recorded().0 },
        Head::Cold(_) => FeedChangeKind::Cold { through: head.recorded().0 },
        Head::End { end, .. } => FeedChangeKind::Ended(TerminalDecision::Dropped { end_position: end.0 }),
    }
}

/// One classified head change delivered in a [`FeedPage`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedChange {
    pub db: DbRef,
    pub feed_key: Bytes,
    pub head_version: u64,
    pub kind: FeedChangeKind,
}

/// Why a [`FeedPage`] lost continuity (Pass C §2, §3.5, I09-50).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResetReason {
    HistoryLost,
    EpochChanged,
    CursorRepaired,
}

/// Continuity indicator carried by every [`FeedPage`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Continuity {
    Continuous,
    Reset { reason: ResetReason },
}

/// One page returned by [`PoolFeed`] for adapter-server to render directly (I09-50).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedPage {
    pub changes: Vec<FeedChange>,
    pub position: FeedPosition,
    pub continuity: Continuity,
}

/// One raw advance delivered by Logkeeper's head-advance stream (Pass L/C boundary).
#[derive(Clone, Debug)]
pub struct KeeperAdvance {
    pub db: DbRef,
    pub feed_key: Bytes,
    pub head_version: u64,
    pub head: Head,
    pub annex_bytes: Bytes,
    pub previous_fired_root: Option<[u8; 32]>,
}

/// Raw batch returned by Logkeeper's advance stream for a feed-key interval.
#[derive(Clone, Debug)]
pub enum KeeperAdvanceBatch {
    Advances {
        advances: Vec<KeeperAdvance>,
        next_position: FeedPosition,
        repaired_floor: bool,
    },
    HistoryLost {
        repaired_position: FeedPosition,
    },
    MalformedFrame {
        detail: String,
    },
}

/// Passive keeper advance-stream port backing [`PoolFeed`].
#[async_trait]
pub trait KeeperAdvanceSource: Send + Sync {
    async fn read_advances(
        &self,
        interval: &FeedInterval,
        position: Option<&FeedPosition>,
        limit: usize,
    ) -> std::result::Result<KeeperAdvanceBatch, Refusal>;
}

/// The single cell pool-feed reader (Pass C §1.8, §2, §3.3, I05-19, I09-50).
pub struct PoolFeed {
    source: Arc<dyn KeeperAdvanceSource>,
    advance_signal: Arc<Notify>,
}

impl PoolFeed {
    pub fn new(source: Arc<dyn KeeperAdvanceSource>, advance_signal: Arc<Notify>) -> Self {
        Self { source, advance_signal }
    }

    pub fn advance_signal(&self) -> &Arc<Notify> { &self.advance_signal }

    /// Reads one [`FeedPage`] for `interval` starting at `position` (clients ask only by
    /// feed-key interval, Amendment 11).
    pub async fn read_page(
        &self,
        interval: &FeedInterval,
        position: Option<&FeedPosition>,
        limit: usize,
    ) -> std::result::Result<FeedPage, FeedPollError> {
        let batch = self
            .source
            .read_advances(interval, position, limit)
            .await
            .map_err(FeedPollError::Unavailable)?;

        match batch {
            KeeperAdvanceBatch::MalformedFrame { detail } => Err(FeedPollError::MalformedFrame { detail }),
            KeeperAdvanceBatch::HistoryLost { repaired_position } => Ok(FeedPage {
                changes: Vec::new(),
                position: repaired_position.advance_closed_ranges(),
                continuity: Continuity::Reset { reason: ResetReason::HistoryLost },
            }),
            KeeperAdvanceBatch::Advances { advances, next_position, repaired_floor } => {
                let mut changes = Vec::with_capacity(advances.len());
                for adv in advances {
                    let annex = HeadAnnex::decode(&adv.annex_bytes).ok_or_else(|| {
                        FeedPollError::MalformedFrame { detail: "Invalid HeadAnnex bytes on keeper advance".into() }
                    })?;
                    let standing = Standing::decode(&annex.control).map_err(|e| {
                        FeedPollError::MalformedFrame { detail: e.to_string() }
                    })?;
                    let kind = classify_head(&adv.head, &annex, &standing, adv.previous_fired_root);
                    changes.push(FeedChange {
                        db: adv.db,
                        feed_key: adv.feed_key,
                        head_version: adv.head_version,
                        kind,
                    });
                }
                let continuity = if repaired_floor {
                    Continuity::Reset { reason: ResetReason::CursorRepaired }
                } else {
                    Continuity::Continuous
                };
                Ok(FeedPage {
                    changes,
                    position: next_position.advance_closed_ranges(),
                    continuity,
                })
            }
        }
    }
}

/// Error from a single [`PoolFeed::read_page`] attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedPollError {
    Unavailable(Refusal),
    MalformedFrame { detail: String },
}

/// Typed terminal end of a [`FeedSubscription`] (Pass C §2, §3.3, I05-16, I05-18, I09-51).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedEnd {
    /// Bounded backoff exhausted; carries the resumable [`FeedPosition`].
    Unavailable { position: Option<FeedPosition> },
    /// Malformed keeper frame ended the subscription immediately (never loops forever).
    MalformedFrame { detail: String },
    /// Cancelled cleanly by subscriber or shutdown.
    Cancelled,
}

impl FeedEnd {
    pub fn into_anomaly(self) -> Anomaly {
        match self {
            Self::Unavailable { .. } => Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb.pool_feed/unavailable",
                "Pool feed subscription ended after bounded backoff",
            ),
            Self::MalformedFrame { detail } => Anomaly::incorrect(
                "rtdb.pool_feed/malformed-frame",
                detail,
            ),
            Self::Cancelled => Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb.pool_feed/cancelled",
                "Pool feed subscription cancelled",
            ),
        }
    }
}

/// Bounded backoff configuration for [`FeedSubscription`] (no 250 ms forever loop, I05-16, I09-51).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubscriptionConfig {
    pub max_consecutive_failures: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub page_limit: usize,
}

impl Default for SubscriptionConfig {
    fn default() -> Self {
        Self {
            max_consecutive_failures: 5,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(5),
            page_limit: 256,
        }
    }
}

/// Per-subscriber Active Object selecting over the keeper advance signal, bounded backoff
/// deadline, and cancellation (Pass C §2, §3.3).
pub struct FeedSubscription {
    feed: Arc<PoolFeed>,
    interval: FeedInterval,
    position: Option<FeedPosition>,
    config: SubscriptionConfig,
}

impl FeedSubscription {
    pub fn new(
        feed: Arc<PoolFeed>,
        interval: FeedInterval,
        initial_position: Option<FeedPosition>,
        config: SubscriptionConfig,
    ) -> Self {
        Self { feed, interval, position: initial_position, config }
    }

    pub fn position(&self) -> Option<&FeedPosition> { self.position.as_ref() }

    /// Runs the subscription until bounded unavailability, malformed frame, or cancellation,
    /// delivering each non-empty or reset [`FeedPage`] to `deliver`.
    pub async fn run<F, Fut>(
        mut self,
        cancellation: CancellationToken,
        mut deliver: F,
    ) -> FeedEnd
    where
        F: FnMut(FeedPage) -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let mut consecutive_failures: u32 = 0;
        loop {
            match self.feed.read_page(&self.interval, self.position.as_ref(), self.config.page_limit).await {
                Ok(page) => {
                    consecutive_failures = 0;
                    let empty_continuous =
                        page.changes.is_empty() && page.continuity == Continuity::Continuous;
                    self.position = Some(page.position.clone());
                    if !empty_continuous && !deliver(page).await {
                        return FeedEnd::Cancelled;
                    }
                    tokio::select! {
                        _ = cancellation.cancelled() => return FeedEnd::Cancelled,
                        _ = self.feed.advance_signal().notified() => {}
                    }
                }
                Err(FeedPollError::MalformedFrame { detail }) => {
                    return FeedEnd::MalformedFrame { detail };
                }
                Err(FeedPollError::Unavailable(_)) => {
                    consecutive_failures = consecutive_failures.saturating_add(1);
                    if consecutive_failures >= self.config.max_consecutive_failures {
                        return FeedEnd::Unavailable { position: self.position };
                    }
                    let shift = (consecutive_failures - 1).min(16);
                    let delay = self
                        .config
                        .initial_backoff
                        .saturating_mul(1u32 << shift)
                        .min(self.config.max_backoff);
                    tokio::select! {
                        _ = cancellation.cancelled() => return FeedEnd::Cancelled,
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use parking_lot::Mutex;
    use logkeeper_contract::{ColdImage, Cut, EMPTY_CHAIN, Lsn, RootBasis};
    use rtdb_log::deadline::RowDeadlineRoots;

    use super::*;

    struct StubSource {
        batches: Mutex<std::collections::VecDeque<std::result::Result<KeeperAdvanceBatch, Refusal>>>,
    }

    #[async_trait]
    impl KeeperAdvanceSource for StubSource {
        async fn read_advances(
            &self,
            _interval: &FeedInterval,
            _position: Option<&FeedPosition>,
            _limit: usize,
        ) -> std::result::Result<KeeperAdvanceBatch, Refusal> {
            self.batches
                .lock()
                .pop_front()
                .unwrap_or(Err(Refusal::Unreachable))
        }
    }

    #[test]
    fn feed_position_wraps_lkview_ranges_successors_and_repairs_keeper_floor() {
        let child_a = RangeCursor {
            interval_start: vec![0],
            interval_end: Some(vec![128]),
            owner_id: 2,
            epoch: 2,
            sequence: 0,
            closed: false,
            successors: Vec::new(),
        };
        let child_b = RangeCursor {
            interval_start: vec![128],
            interval_end: None,
            owner_id: 3,
            epoch: 2,
            sequence: 0,
            closed: false,
            successors: Vec::new(),
        };
        let parent = RangeCursor {
            interval_start: vec![0],
            interval_end: None,
            owner_id: 1,
            epoch: 1,
            sequence: 10,
            closed: true,
            successors: vec![child_a.clone(), child_b.clone()],
        };
        let pos = FeedPosition::new(7, vec![parent]);
        let encoded = pos.encode().unwrap();
        assert_eq!(FeedPosition::decode(&encoded).unwrap(), pos);
        assert!(FeedPosition::decode(b"bad-tag").is_err());

        let repaired = pos.repair_floor(1, 1, 15);
        assert_eq!(repaired.ranges[0].sequence, 15);

        let expanded = pos.advance_closed_ranges();
        assert_eq!(expanded.ranges, vec![child_a, child_b]);
    }

    #[test]
    fn classify_head_handles_standing_terminal_and_amendment_7_row_due() {
        let cold = Head::Cold(ColdImage {
            cut: Cut { through: Lsn(5), chain: EMPTY_CHAIN, last_masking: Lsn(0) },
            root: None,
            basis: RootBasis::Empty,
        });
        let annex = HeadAnnex {
            row_deadlines: RowDeadlineRoots { slots: None, fired: Some([9; 32]) },
            ..HeadAnnex::default()
        };
        assert_eq!(
            classify_head(&cold, &annex, &Standing::default(), None),
            FeedChangeKind::RowDue { fired_root: [9; 32] }
        );
        assert_eq!(
            classify_head(&cold, &annex, &Standing::default(), Some([9; 32])),
            FeedChangeKind::Cold { through: 5 }
        );
        let ended = Standing::Ended(TerminalDecision::Dropped { end_position: 5 });
        assert_eq!(
            classify_head(&cold, &HeadAnnex::default(), &ended, None),
            FeedChangeKind::Ended(TerminalDecision::Dropped { end_position: 5 })
        );
    }

    #[tokio::test]
    async fn subscription_ends_in_typed_unavailable_or_malformed_frame() {
        let interval = FeedInterval { start: Bytes::new(), end: None };

        // Bounded backoff ends in typed Unavailable carrying resumable position.
        let pos = FeedPosition::new(1, Vec::new());
        let src = Arc::new(StubSource {
            batches: Mutex::new(std::collections::VecDeque::from([
                Err(Refusal::Unreachable),
                Err(Refusal::Unreachable),
            ])),
        });
        let feed = Arc::new(PoolFeed::new(src, Arc::new(Notify::new())));
        let sub = FeedSubscription::new(
            feed,
            interval.clone(),
            Some(pos.clone()),
            SubscriptionConfig {
                max_consecutive_failures: 2,
                initial_backoff: Duration::from_millis(1),
                max_backoff: Duration::from_millis(2),
                page_limit: 10,
            },
        );
        assert_eq!(sub.run(CancellationToken::new(), |_| async { true }).await, FeedEnd::Unavailable { position: Some(pos) });

        // Malformed frame ends immediately in typed MalformedFrame.
        let src = Arc::new(StubSource {
            batches: Mutex::new(std::collections::VecDeque::from([Ok(KeeperAdvanceBatch::MalformedFrame {
                detail: "corrupt".into(),
            })])),
        });
        let feed = Arc::new(PoolFeed::new(src, Arc::new(Notify::new())));
        let sub = FeedSubscription::new(feed, interval, None, SubscriptionConfig::default());
        assert_eq!(
            sub.run(CancellationToken::new(), |_| async { true }).await,
            FeedEnd::MalformedFrame { detail: "corrupt".into() }
        );
    }
}

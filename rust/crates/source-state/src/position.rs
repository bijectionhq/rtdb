use std::collections::BTreeMap;

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use crate::SourceKindId;

/// Ordering tier within a [`Mark`]: `Snapshot(_)` strictly precedes `Stream` at the same `at`.
/// Consulted only by `Ord` — phase is always derived from [`Frontier`], never from `Tier` (M4, D1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Tier {
    Snapshot(u64),
    Stream,
}

/// Kind-agnostic upstream position with derived `Ord` on `(at, tier)` (Pass F D1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Mark {
    pub at: u64,
    pub tier: Tier,
}

impl Mark {
    pub const fn snapshot(at: u64, seq: u64) -> Self {
        Self { at, tier: Tier::Snapshot(seq) }
    }

    pub const fn stream(at: u64) -> Self {
        Self { at, tier: Tier::Stream }
    }

    /// Constructs a Kafka stream mark; refuses negative offsets as a protocol fault (D1).
    pub fn kafka_offset(offset: i64) -> Result<Self> {
        let at = u64::try_from(offset).map_err(|_| {
            Anomaly::incorrect(
                "rtdb/source-protocol",
                format!("Kafka offset {offset} is negative"),
            )
        })?;
        Ok(Self::stream(at))
    }
}

/// One independently ordered lane of an upstream source.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Lane {
    /// Single ordered lane (Postgres logical replication + exported snapshot).
    Single,
    /// One Kafka topic partition (`>= 0`).
    Partition(i32),
}

impl Lane {
    pub fn partition(partition: i32) -> Result<Self> {
        if partition < 0 {
            return Err(Anomaly::incorrect(
                "rtdb/source-protocol",
                format!("Kafka partition id {partition} is negative"),
            ));
        }
        Ok(Self::Partition(partition))
    }
}

impl std::fmt::Display for Lane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Single => f.write_str("single"),
            Self::Partition(p) => write!(f, "p{p}"),
        }
    }
}

/// Per-lane inclusive "through" cursor (Pass F M3, I10-32, I10-35).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum LaneCursor {
    #[default]
    Unread,
    Through(Mark),
}

impl LaneCursor {
    /// `admits(p) = p > through` (M3). An `Unread` lane admits every mark.
    pub fn admits(&self, mark: Mark) -> bool {
        match self {
            Self::Unread => true,
            Self::Through(through) => mark > *through,
        }
    }

    /// Monotonic join: never moves backwards.
    pub fn advanced_by(&self, end: Self) -> Self {
        match (*self, end) {
            (Self::Unread, other) | (other, Self::Unread) => other,
            (Self::Through(a), Self::Through(b)) => Self::Through(a.max(b)),
        }
    }

    /// The sole arithmetic conversion in source code: Kafka reader seek target (Pass F D5).
    /// - `Through(m)` -> `m.at + 1`
    /// - `Unread` with frontier entry -> `accepted_start.at`
    /// - `Unread` absent from frontier -> `0`
    pub fn kafka_seek_offset(&self, frontier: Option<&LaneFrontier>) -> u64 {
        match self {
            Self::Through(mark) => mark.at.saturating_add(1),
            Self::Unread => frontier.map_or(0, |lane| lane.accepted_start.at),
        }
    }
}

/// Upstream identity learned at first open (Pass F D2).
/// Comparing positions across different upstreams yields [`CursorComparison::Incomparable`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum UpstreamId {
    /// Postgres `IDENTIFY_SYSTEM` system identifier + database name.
    Postgres { system_id: String, database: String },
    /// Kafka cluster id + topic id.
    Kafka { cluster_id: String, topic_id: String },
}

impl UpstreamId {
    pub fn postgres(system_id: impl Into<String>, database: impl Into<String>) -> Result<Self> {
        let system_id = system_id.into();
        let database = database.into();
        if system_id.is_empty() || database.is_empty() {
            return Err(Anomaly::incorrect(
                "rtdb/source-protocol",
                "Postgres upstream identity requires non-empty system_id and database",
            ));
        }
        Ok(Self::Postgres { system_id, database })
    }

    pub fn kafka(cluster_id: impl Into<String>, topic_id: impl Into<String>) -> Result<Self> {
        let cluster_id = cluster_id.into();
        let topic_id = topic_id.into();
        if cluster_id.is_empty() || topic_id.is_empty() {
            return Err(Anomaly::incorrect(
                "rtdb/source-protocol",
                "Kafka upstream identity requires non-empty cluster_id and topic_id",
            ));
        }
        Ok(Self::Kafka { cluster_id, topic_id })
    }

    pub const fn kind(&self) -> SourceKindId {
        match self {
            Self::Postgres { .. } => SourceKindId::Postgres,
            Self::Kafka { .. } => SourceKindId::Kafka,
        }
    }

    /// Stable deduplication key for pool watch registers (Pass F D2).
    pub fn dedupe_key(&self) -> String {
        match self {
            Self::Postgres { system_id, database } => format!("postgres:{system_id}:{database}"),
            Self::Kafka { cluster_id, topic_id } => format!("kafka:{cluster_id}:{topic_id}"),
        }
    }
}

/// One upstream row's full typed coordinate.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Position {
    pub upstream: UpstreamId,
    pub lane: Lane,
    pub mark: Mark,
}

impl Position {
    pub const fn new(upstream: UpstreamId, lane: Lane, mark: Mark) -> Self {
        Self { upstream, lane, mark }
    }
}

/// Result of comparing a [`Position`] against a [`Cursor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorComparison {
    /// Position is strictly above the cursor's lane mark (or lane is unread) on the same upstream.
    Admitted,
    /// Position is at or below the cursor's lane mark on the same upstream.
    Covered,
    /// Position belongs to a different [`UpstreamId`] (D2).
    Incomparable,
}

/// Kind-agnostic folded cursor carrying its [`UpstreamId`] and inclusive per-lane marks.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Cursor {
    pub upstream: UpstreamId,
    pub lanes: BTreeMap<Lane, LaneCursor>,
}

impl Cursor {
    pub fn new(upstream: UpstreamId, lanes: BTreeMap<Lane, LaneCursor>) -> Self {
        Self { upstream, lanes }
    }

    pub fn single(upstream: UpstreamId, cursor: LaneCursor) -> Self {
        Self {
            upstream,
            lanes: BTreeMap::from([(Lane::Single, cursor)]),
        }
    }

    pub fn lane(&self, lane: Lane) -> LaneCursor {
        self.lanes.get(&lane).copied().unwrap_or(LaneCursor::Unread)
    }

    /// Whether `position` is above this cursor, covered by it, or incomparable (cross-upstream).
    pub fn admits(&self, position: &Position) -> CursorComparison {
        if self.upstream != position.upstream {
            return CursorComparison::Incomparable;
        }
        if self.lane(position.lane).admits(position.mark) {
            CursorComparison::Admitted
        } else {
            CursorComparison::Covered
        }
    }

    /// Fail-closed erase comparison (D2): returns `true` if `position` is covered by this cursor
    /// OR belongs to an incomparable upstream.
    pub fn covers_or_incomparable(&self, position: &Position) -> bool {
        matches!(
            self.admits(position),
            CursorComparison::Covered | CursorComparison::Incomparable
        )
    }

    /// Monotonically advances each lane without moving backwards. Refuses cross-upstream merges.
    pub fn advanced_by(&self, end: &Cursor) -> Result<Cursor> {
        if self.upstream != end.upstream {
            return Err(incomparable_upstream(&self.upstream, &end.upstream));
        }
        let mut merged = self.lanes.clone();
        for (&lane, &end_cursor) in &end.lanes {
            let entry = merged.entry(lane).or_insert(LaneCursor::Unread);
            *entry = entry.advanced_by(end_cursor);
        }
        Ok(Cursor {
            upstream: self.upstream.clone(),
            lanes: merged,
        })
    }
}

/// Which read of upstream a row belongs to, derived exclusively from [`Frontier`] (M4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SourcePhase {
    Snapshot,
    Stream,
}

/// Per-lane frontier fixed at first open: the retained start accepted and the high-water mark
/// below which positions belong to the snapshot phase (M4, M5, D5).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LaneFrontier {
    pub accepted_start: Mark,
    pub high_water: Mark,
}

/// Per-lane frontier fixed atomically at first open of a from-start binding (M5).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Frontier {
    pub upstream: UpstreamId,
    pub lanes: BTreeMap<Lane, LaneFrontier>,
}

impl Frontier {
    pub fn new(upstream: UpstreamId, lanes: BTreeMap<Lane, LaneFrontier>) -> Self {
        Self { upstream, lanes }
    }

    /// Postgres frontier: `Stream@consistent_lsn`. Every snapshot batch sorts strictly below it
    /// by type, with no sentinel (D1, M5).
    pub fn postgres(upstream: UpstreamId, consistent_lsn: u64) -> Result<Self> {
        if upstream.kind() != SourceKindId::Postgres {
            return Err(Anomaly::incorrect(
                "rtdb/source-upstream-mismatch",
                "Postgres frontier requires a Postgres upstream identity",
            ));
        }
        Ok(Self {
            upstream,
            lanes: BTreeMap::from([(
                Lane::Single,
                LaneFrontier {
                    accepted_start: Mark::snapshot(consistent_lsn, 0),
                    high_water: Mark::stream(consistent_lsn),
                },
            )]),
        })
    }

    /// Derives phase from the frontier without consulting `Tier` (M4):
    /// a position strictly below `frontier[lane].high_water` is `Snapshot`, else `Stream`.
    pub fn phase(&self, position: &Position) -> Result<SourcePhase> {
        if self.upstream != position.upstream {
            return Err(incomparable_upstream(&self.upstream, &position.upstream));
        }
        let is_snapshot = self
            .lanes
            .get(&position.lane)
            .is_some_and(|lane| position.mark < lane.high_water);
        Ok(if is_snapshot {
            SourcePhase::Snapshot
        } else {
            SourcePhase::Stream
        })
    }

    /// Whether `cursor` is still strictly below this frontier on any lane (M9, X12'''').
    /// Returns `true` when `cursor` is absent, from a different upstream, or has any frontier lane
    /// unread or `Through(m)` with `m < lane.high_water` (when the lane has snapshot work).
    pub fn cursor_below(&self, cursor: Option<&Cursor>) -> bool {
        let Some(cursor) = cursor else {
            return !self.lanes.is_empty();
        };
        if cursor.upstream != self.upstream {
            return true;
        }
        self.lanes.iter().any(|(&lane, lf)| {
            if lf.accepted_start >= lf.high_water {
                return false;
            }
            match cursor.lane(lane) {
                LaneCursor::Unread => true,
                LaneCursor::Through(mark) => mark < lf.high_water,
            }
        })
    }
}

/// Carried on the first batch of a from-start binding and folded atomically with it (M5, D2).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FrontierFixed {
    pub upstream: UpstreamId,
    pub frontier: Frontier,
}

impl FrontierFixed {
    pub fn new(upstream: UpstreamId, frontier: Frontier) -> Result<Self> {
        if upstream != frontier.upstream {
            return Err(incomparable_upstream(&upstream, &frontier.upstream));
        }
        Ok(Self { upstream, frontier })
    }
}

pub fn incomparable_upstream(expected: &UpstreamId, actual: &UpstreamId) -> Anomaly {
    Anomaly::incorrect(
        "rtdb/source-upstream-mismatch",
        format!(
            "Source position upstream {} does not match binding upstream {}",
            actual.dedupe_key(),
            expected.dedupe_key()
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pg_upstream() -> UpstreamId {
        UpstreamId::postgres("sys-1", "app").unwrap()
    }

    fn kafka_upstream() -> UpstreamId {
        UpstreamId::kafka("cluster-a", "topic-1").unwrap()
    }

    #[test]
    fn mark_orders_snapshots_before_stream_at_same_at_and_refuses_negative_kafka_offset() {
        assert!(Mark::snapshot(100, 0) < Mark::snapshot(100, 1));
        assert!(Mark::snapshot(100, u64::MAX) < Mark::stream(100));
        assert!(Mark::stream(99) < Mark::snapshot(100, 0));
        assert_eq!(Mark::kafka_offset(0).unwrap(), Mark::stream(0));
        assert_eq!(Mark::kafka_offset(42).unwrap(), Mark::stream(42));
        assert_eq!(Mark::kafka_offset(-1).unwrap_err().code, "rtdb/source-protocol");
        assert_eq!(Lane::partition(-1).unwrap_err().code, "rtdb/source-protocol");
    }

    #[test]
    fn inclusive_through_cursor_admits_strictly_greater_and_refuses_cross_upstream() {
        let up = kafka_upstream();
        let cursor = Cursor::new(
            up.clone(),
            BTreeMap::from([
                (Lane::Partition(0), LaneCursor::Through(Mark::stream(10))),
                (Lane::Partition(1), LaneCursor::Unread),
            ]),
        );
        assert_eq!(
            cursor.admits(&Position { upstream: up.clone(), lane: Lane::Partition(0), mark: Mark::stream(10) }),
            CursorComparison::Covered
        );
        assert_eq!(
            cursor.admits(&Position { upstream: up.clone(), lane: Lane::Partition(0), mark: Mark::stream(11) }),
            CursorComparison::Admitted
        );
        assert_eq!(
            cursor.admits(&Position { upstream: up.clone(), lane: Lane::Partition(1), mark: Mark::stream(0) }),
            CursorComparison::Admitted
        );
        assert_eq!(
            cursor.admits(&Position { upstream: up.clone(), lane: Lane::Partition(2), mark: Mark::stream(0) }),
            CursorComparison::Admitted
        );
        let foreign = Position { upstream: pg_upstream(), lane: Lane::Single, mark: Mark::stream(999) };
        assert_eq!(cursor.admits(&foreign), CursorComparison::Incomparable);
        assert!(cursor.covers_or_incomparable(&foreign), "erase filter fails closed on Incomparable");
    }

    #[test]
    fn kafka_seek_rules_follow_d5() {
        let lf = LaneFrontier { accepted_start: Mark::stream(5), high_water: Mark::stream(20) };
        assert_eq!(LaneCursor::Through(Mark::stream(10)).kafka_seek_offset(Some(&lf)), 11);
        assert_eq!(LaneCursor::Unread.kafka_seek_offset(Some(&lf)), 5);
        assert_eq!(LaneCursor::Unread.kafka_seek_offset(None), 0);
    }

    #[test]
    fn phase_derives_from_frontier_not_tier_and_cursor_below_tracks_owed_snapshot() {
        let pg = pg_upstream();
        let frontier = Frontier::postgres(pg.clone(), 500).unwrap();
        assert_eq!(
            frontier.phase(&Position { upstream: pg.clone(), lane: Lane::Single, mark: Mark::snapshot(500, 9) }).unwrap(),
            SourcePhase::Snapshot
        );
        assert_eq!(
            frontier.phase(&Position { upstream: pg.clone(), lane: Lane::Single, mark: Mark::stream(500) }).unwrap(),
            SourcePhase::Stream
        );
        assert!(frontier.cursor_below(None));
        assert!(frontier.cursor_below(Some(&Cursor::single(pg.clone(), LaneCursor::Unread))));
        assert!(frontier.cursor_below(Some(&Cursor::single(pg.clone(), LaneCursor::Through(Mark::snapshot(500, 3))))));
        assert!(!frontier.cursor_below(Some(&Cursor::single(pg.clone(), LaneCursor::Through(Mark::stream(500))))));

        let kf = kafka_upstream();
        let kfrontier = Frontier::new(
            kf.clone(),
            BTreeMap::from([(
                Lane::Partition(0),
                LaneFrontier { accepted_start: Mark::stream(0), high_water: Mark::stream(10) },
            )]),
        );
        // Even with Tier::Stream, a Kafka mark below high_water is Snapshot phase!
        assert_eq!(
            kfrontier.phase(&Position { upstream: kf.clone(), lane: Lane::Partition(0), mark: Mark::stream(9) }).unwrap(),
            SourcePhase::Snapshot
        );
        assert_eq!(
            kfrontier.phase(&Position { upstream: kf, lane: Lane::Partition(0), mark: Mark::stream(10) }).unwrap(),
            SourcePhase::Stream
        );
    }
}

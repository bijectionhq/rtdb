//! What a refusal tells beside its kind, for a caller that can act on it.
//!
//! The constructor and the reader of a fact stand together here, so the site that raises a refusal and the adapter that
//! answers it cannot name a fact in two ways. A fact travels in the context of the anomaly between the nodes of a cell.

use crate::error::public;
use super::{Anomaly, HEAD_MOVED, SUSPENDED, reading};
use crate::{ordered_hex::{hex_bytes, parse_hex_bytes}, text_lookup};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod facts_step;

const DATABASE: &str = "database";
const WRITER_EPOCH: &str = "writer-epoch";
const POOL: &str = "pool";
const CELL: &str = "cell";
const FENCE_POSITION: &str = "fence-position";
const FENCE_TIME: &str = "fence-time";
const HEAD_POSITION: &str = "head-position";
const HEAD_TIME: &str = "head-time";
const HEAD_VERSION: &str = "head-version";
const SUSPENSION_KEY: &str = "suspension-retry-key";
const RESTORED_MARKER: &str = "restored-marker";
const CAP_POSITION: &str = "cap-position";
const CAP_TIME: &str = "cap-time";
const NAME: &str = "name";
const EPOCH: &str = "epoch";
const TABLE: &str = "table";
const MISSING_EVIDENCE: &str = "missing-evidence";
pub(super) const ROOT_VERSION: &str = "current-root-version";
const LINEAGE: &str = "fence-lineage";
const LINEAGE_GENERATION: &str = "fence-generation";
const LINEAGE_STORE_EPOCH: &str = "fence-store-epoch";
const ANSWER_FLOOR: &str = "answer-floor";

/// A writer epoch of a database, and the pool and the cell that hold it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldScope {
    pub database: [u8; 16],
    pub writer_epoch: u64,
    pub pool: String,
    pub cell: String,
}

/// The head that stands where an order expected another one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MovedHead {
    pub database: [u8; 16],
    pub position: u64,
    pub time_micros: Option<i64>,
    pub version: u64,
    /// The suspension under which the head moved.
    pub held: Option<HeldSuspension>,
}

/// A suspension, named by its scope and by the retry key of the order that began it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldSuspension {
    pub scope: HeldScope,
    pub retry_key: Vec<u8>,
}

/// The restore in place that undid a cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UndoneBy {
    pub database: [u8; 16],
    pub marker: u64,
    pub cap: u64,
    pub cap_time_micros: Option<i64>,
}

/// The fence lineage that is in force.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CurrentLineage {
    pub lineage: [u8; 28],
    pub generation: u64,
    pub store_epoch: u64,
}

impl Anomaly {
    /// The database is suspended under `scope`, fenced at `fence` (version and recorded time) once the suspension is decided.
    pub fn suspended(scope: &HeldScope, fence: Option<(u64, Option<i64>)>) -> Self {
        Self::from_code(
            public::SUSPENDED.named(SUSPENDED),
            "The database is suspended until a resume",
        )
        .with_held_scope(scope)
        .with_known(FENCE_POSITION, facts_step::fence_position(fence).map(|position| position.into()))
        .with_known(FENCE_TIME, facts_step::fence_time(fence).map(|time| time.into()))
    }

    pub fn suspension_fence(&self) -> Option<(u64, Option<i64>)> {
        facts_step::fence_of(self.number(FENCE_POSITION), self.time(FENCE_TIME))
    }

    /// The head of the database is `head`, where the order expected another one. Nothing was applied.
    pub fn head_moved(head: &MovedHead) -> Self {
        Self::from_code(
            public::HEAD_MOVED.named(HEAD_MOVED),
            "The database head moved past the expected cut",
        )
        .with_context(DATABASE, hex_bytes(&head.database).into())
        .with_context(HEAD_POSITION, head.position.into())
        .with_context(HEAD_TIME, head.time_micros.into())
        .with_context(HEAD_VERSION, head.version.into())
        .with_scope(head.held.as_ref().map(|held| &held.scope))
        .with_known(SUSPENSION_KEY, head.held.as_ref().map(|held| hex_bytes(&held.retry_key).into()))
    }

    /// The head that [`Self::head_moved`] told. A head that moved in a race of two seals is raised without one.
    pub fn moved_head(&self) -> Option<MovedHead> {
        facts_step::all_of_three(self.id(DATABASE), self.number(HEAD_POSITION), self.number(HEAD_VERSION))
            .map(|(database, position, version)| MovedHead {
                database, position, time_micros: self.time(HEAD_TIME), version, held: self.held_suspension(),
            })
    }

    /// The suspension under which a head moved.
    fn held_suspension(&self) -> Option<HeldSuspension> {
        let retry_key = self.text(SUSPENSION_KEY).and_then(|key| facts_step::key_bytes(key.as_bytes()));
        facts_step::both(self.held_scope(), retry_key).map(|(scope, retry_key)| HeldSuspension { scope, retry_key })
    }

    /// Adds the scope that is in force, or the suspended one, so that the caller can go on with it.
    pub fn with_held_scope(self, scope: &HeldScope) -> Self { self.with_scope(Some(scope)) }

    fn with_scope(self, scope: Option<&HeldScope>) -> Self {
        self.with_known(DATABASE, scope.map(|scope| hex_bytes(&scope.database).into()))
            .with_known(WRITER_EPOCH, scope.map(|scope| scope.writer_epoch.into()))
            .with_known(POOL, scope.map(|scope| scope.pool.as_str().into()))
            .with_known(CELL, scope.map(|scope| scope.cell.as_str().into()))
    }

    /// Keep the logical refusal, including a suspension fence or moved cut, when it leaves the transport.
    pub fn without_writer_scope(mut self) -> Self {
        if self.context.contains_key(WRITER_EPOCH) || self.context.contains_key(EPOCH) || self.context.contains_key(SUSPENSION_KEY) {
            for field in [WRITER_EPOCH, EPOCH, POOL, CELL, SUSPENSION_KEY] { self.context.remove(field); }
            self.message = None;
        }
        self
    }

    pub fn held_scope(&self) -> Option<HeldScope> {
        facts_step::all_of_four(self.id(DATABASE), self.number(WRITER_EPOCH), self.text(POOL), self.text(CELL))
            .map(|(database, writer_epoch, pool, cell)| HeldScope {
                database, writer_epoch, pool: pool.to_owned(), cell: cell.to_owned(),
            })
    }

    pub(super) fn with_undone(self, undone: UndoneBy) -> Self {
        let cap_time = reading::cut_time(undone.cap, undone.cap_time_micros);
        self.with_context(DATABASE, hex_bytes(&undone.database).into())
            .with_context(RESTORED_MARKER, undone.marker.into())
            .with_context(CAP_POSITION, undone.cap.into())
            .with_context(CAP_TIME, cap_time.into())
    }

    pub fn undone(&self) -> Option<UndoneBy> {
        facts_step::all_of_three(self.id(DATABASE), self.number(RESTORED_MARKER), self.number(CAP_POSITION))
            .map(|(database, marker, cap)| UndoneBy { database, marker, cap, cap_time_micros: self.time(CAP_TIME) })
    }

    /// The observed retention floor, if a refusal supplies one. A missing
    /// batch or a cursor beyond the head does not establish a floor.
    pub fn retired_floor(&self) -> Option<u64> { self.number("floor") }

    pub fn with_taken_name(self, name: &str) -> Self { self.with_context(NAME, name.into()) }

    pub fn taken_name(&self) -> Option<&str> { self.text(NAME) }

    /// Adds the writer epoch that is in force where another one was named.
    pub fn with_epoch_in_force(self, epoch: u64) -> Self { self.with_context(EPOCH, epoch.into()) }

    pub fn epoch_in_force(&self) -> Option<u64> { self.number(EPOCH) }

    /// Adds the qualified name of the table that the refusal is about.
    pub fn with_table(self, table: impl std::fmt::Display) -> Self { self.with_context(TABLE, table.to_string().into()) }

    pub fn table(&self) -> Option<&str> { self.text(TABLE) }

    /// Adds the kind of evidence that a decision lacked. It never names a row or a value.
    pub fn with_missing_evidence(self, kind: impl std::fmt::Display) -> Self { self.with_context(MISSING_EVIDENCE, kind.to_string().into()) }

    pub fn missing_evidence(&self) -> Option<&str> { self.text(MISSING_EVIDENCE) }

    pub fn with_current_root_version(self, version: u64) -> Self { self.with_context(ROOT_VERSION, version.into()) }

    pub fn current_root_version(&self) -> Option<u64> { self.number(ROOT_VERSION) }

    pub fn with_current_lineage(self, current: CurrentLineage) -> Self {
        self.with_context(LINEAGE, hex_bytes(&current.lineage).into())
            .with_context(LINEAGE_GENERATION, current.generation.into())
            .with_context(LINEAGE_STORE_EPOCH, current.store_epoch.into())
    }

    pub fn current_lineage(&self) -> Option<CurrentLineage> {
        facts_step::all_of_three(self.id(LINEAGE), self.number(LINEAGE_GENERATION), self.number(LINEAGE_STORE_EPOCH))
            .map(|(lineage, generation, store_epoch)| CurrentLineage { lineage, generation, store_epoch })
    }

    /// Adds the lowest position whose answers can still be held, where a held answer is refused because it is older. Only a
    /// handle whose seal was opened is told this, so a forged one learns nothing.
    pub fn with_answer_floor(self, position: u64) -> Self { self.with_context(ANSWER_FLOOR, position.into()) }

    pub fn answer_floor(&self) -> Option<u64> { self.number(ANSWER_FLOOR) }

    fn text(&self, key: &str) -> Option<&str> { text_lookup::under(&self.context, key)?.as_str() }

    /// An id of `N` bytes, which travels as its digits.
    fn id<const N: usize>(&self, key: &str) -> Option<[u8; N]> { parse_hex_bytes(self.text(key)?) }

    fn number(&self, key: &str) -> Option<u64> { text_lookup::under(&self.context, key)?.as_u64() }

    fn time(&self, key: &str) -> Option<i64> { text_lookup::under(&self.context, key)?.as_i64() }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope() -> HeldScope { HeldScope { database: [0xab; 16], writer_epoch: 9, pool: "p".into(), cell: "c".into() } }

    /// The anomaly as another node of the cell reads it.
    fn relayed(error: &Anomaly) -> Anomaly { serde_json::from_value(serde_json::to_value(error).unwrap()).unwrap() }

    #[test]
    fn each_fact_is_read_as_it_was_told_also_on_another_node() {
        let head = MovedHead { database: [0xab; 16], position: 12, time_micros: Some(-4), version: 15, held: None };
        let held = MovedHead { held: Some(HeldSuspension { scope: scope(), retry_key: vec![0, 3, 0xff] }), time_micros: None, ..head.clone() };
        for told in [head, held] {
            assert_eq!(relayed(&Anomaly::head_moved(&told)).moved_head(), Some(told));
        }
        for fence in [None, Some((0, None)), Some((40, Some(4_000)))] {
            let refused = relayed(&Anomaly::suspended(&scope(), fence));
            assert_eq!((refused.held_scope(), refused.suspension_fence()), (Some(scope()), fence));
        }
        let undone = relayed(&Anomaly::cut_undone([7; 16], 12, 8, Some(40))).undone();
        assert_eq!(undone, Some(UndoneBy { database: [7; 16], marker: 12, cap: 8, cap_time_micros: Some(40) }));
        let current = CurrentLineage { lineage: [5; 28], generation: 2, store_epoch: 3 };
        let bare = Anomaly::from_code(public::HEAD_MOVED.code(), "another seal won");
        assert_eq!(relayed(&bare.clone().with_current_lineage(current)).current_lineage(), Some(current));
        assert_eq!(relayed(&bare.clone().with_answer_floor(41)).answer_floor(), Some(41));
        assert_eq!(bare.answer_floor(), None);
        assert_eq!((bare.moved_head(), bare.held_scope(), bare.undone(), bare.current_lineage()), (None, None, None, None));
    }
}

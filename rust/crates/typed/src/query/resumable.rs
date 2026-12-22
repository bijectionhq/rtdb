//! Resumable physical execution primitives for ordered group streams and
//! immutable retained group pages.
//!
//! Two execution strategies replace whole-join recomputation per page:
//! 1. [`plan_group_seek`] decides purely from declarations whether a grouped
//!    join's total output order aligns with the leading free column of the
//!    base index so partitions can stream and seek without materializing the
//!    whole input. Two-phase seeking (`SeekPhase::NonNull` with `lower > Null`,
//!    then `SeekPhase::Null` with `upper <= Null`) preserves `group_page`'s
//!    `nulls_last` order even though RTDB indexes order absent/null lowest.
//! 2. [`OrderedGroups`] holds complete validated groups in exact
//!    [`super::group_page`] total order as an immutable sequence. Callers may
//!    slice pages repeatedly or concurrently from any `after` group key with
//!    zero mutation, making retried continuations idempotent and concurrent
//!    reads race-free, and [`retained_groups_bytes`] accounts for its exact
//!    retained memory footprint.
pub mod equality;

use super::{
    Group, NULL,
    equijoin::{JoinedRow, SIDE_LIMIT},
    group_page::{GroupOrder, GroupTerm, sort_complete_groups},
    tuple_expr::compare_values,
    window::window_nulls_last as nulls_last,
};
use crate::{errors::INVALID_PREDICATE, model::Value};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::cmp::Ordering;

/// Maximum base index windows scanned by [`SeekPlan::OrderedSeek`] without
/// filling a page before emitting a strictly advancing progress continuation.
pub const MAX_SEEK_EMPTY_WINDOWS: usize = 8;

const PREFIX_CHAIN_INIT: &[u8] = b"bijection.equijoin.prefix-chain.v1\0";
const PREFIX_CHAIN_STEP: &[u8] = b"bijection.equijoin.prefix-step.v1\0";

/// Domain-separated rolling SHA-256 chain committing to the exact ordered
/// sequence and multiplicity of right rows already emitted for one left slot.
///
/// Unlike hashing a monolithic row array, a rolling chain extends in O(1)
/// state across arbitrary 2nd, 3rd, and N-th `ACT_BYTES` splits inside the
/// same duplicate run.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PrefixChain([u8; 32]);

impl PrefixChain {
    /// Commitment to an empty emitted prefix (zero rows).
    pub fn empty() -> Self {
        let mut hash = Sha256::new();
        hash.update(PREFIX_CHAIN_INIT);
        Self(hash.finalize().into())
    }

    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub const fn into_bytes(self) -> [u8; 32] {
        self.0
    }

    /// Extend this prefix commitment by one emitted right row's canonical SHA-256 digest.
    pub fn extend_digest(self, row_digest: &[u8; 32]) -> Self {
        let mut hash = Sha256::new();
        hash.update(PREFIX_CHAIN_STEP);
        hash.update(self.0);
        hash.update(row_digest);
        Self(hash.finalize().into())
    }

    /// Extend this prefix commitment by one canonical encoded right row.
    pub fn extend_bytes(self, canonical_row: &[u8]) -> Self {
        let row_digest: [u8; 32] = Sha256::digest(canonical_row).into();
        self.extend_digest(&row_digest)
    }

    /// Extend this prefix commitment across a sequence of row digests in order.
    pub fn extend_all_digests<'a>(self, digests: impl IntoIterator<Item = &'a [u8; 32]>) -> Self {
        digests.into_iter().fold(self, Self::extend_digest)
    }

    /// Verify that extending `anchor` by `segment_digests` yields `expected`.
    pub fn verify_segment<'a>(
        anchor: Self,
        segment_digests: impl IntoIterator<Item = &'a [u8; 32]>,
        expected: Self,
    ) -> bool {
        anchor.extend_all_digests(segment_digests) == expected
    }
}

/// Anchored duplicate-run progress for repeated reply-byte splits without
/// unbounded replay.
///
/// `emitted` and `behind` track the cumulative emitted prefix across all prior
/// pages of the current left slot, while `run_skip` and `run_behind` track the
/// bounded suffix (`0 <= run_skip <= SIDE_LIMIT`) strictly after the latest
/// sealed right-index continuation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RunSplitAnchor {
    pub emitted: usize,
    pub behind: PrefixChain,
    pub run_skip: usize,
    pub run_behind: PrefixChain,
}

impl RunSplitAnchor {
    /// Start of a fresh left slot with zero emitted pairs.
    pub fn fresh() -> Self {
        let empty = PrefixChain::empty();
        Self { emitted: 0, behind: empty, run_skip: 0, run_behind: empty }
    }

    /// Advance cleanly to a new sealed right-index continuation boundary with
    /// zero pending suffix replay (`run_skip = 0`).
    pub fn advance_anchored(self, emitted_now: usize, next_behind: PrefixChain) -> Result<Self> {
        let emitted = self
            .emitted
            .checked_add(emitted_now)
            .ok_or_else(|| invalid("Duplicate run emitted count overflowed"))?;
        Ok(Self { emitted, behind: next_behind, run_skip: 0, run_behind: next_behind })
    }

    /// Split mid-page after emitting `emitted_now` rows beyond the current
    /// anchor (`run_skip` must be `0` before reading the page), preserving
    /// the prior anchor so the next resume replays at most one page.
    pub fn split_after_anchor(self, emitted_now: usize, next_behind: PrefixChain) -> Result<Self> {
        if self.run_skip != 0 || emitted_now > SIDE_LIMIT {
            return Err(invalid("Run split exceeded single-page replay bound"));
        }
        let emitted = self
            .emitted
            .checked_add(emitted_now)
            .ok_or_else(|| invalid("Duplicate run emitted count overflowed"))?;
        Ok(Self { emitted, behind: next_behind, run_skip: emitted_now, run_behind: self.behind })
    }

    /// Split inside a settled batched window (whose complete run is strictly
    /// bounded by `SIDE_LIMIT`), retaining exact cumulative prefix evidence.
    pub fn split_in_batch(self, emitted_now: usize, next_behind: PrefixChain) -> Result<Self> {
        let emitted = self
            .emitted
            .checked_add(emitted_now)
            .ok_or_else(|| invalid("Duplicate run emitted count overflowed"))?;
        if emitted > SIDE_LIMIT {
            return Err(invalid("Batched run split exceeded window bound"));
        }
        Ok(Self {
            emitted,
            behind: next_behind,
            run_skip: emitted,
            run_behind: PrefixChain::empty(),
        })
    }

    /// Settle a bounded suffix replay once `run_skip` rows after the sealed
    /// anchor have been re-hashed and verified against `self.behind`.
    pub fn verify_skip(self, verified_behind: PrefixChain) -> Result<Self> {
        if verified_behind != self.behind {
            return Err(invalid("Duplicate run prefix evidence mismatch"));
        }
        Ok(Self { emitted: self.emitted, behind: self.behind, run_skip: 0, run_behind: self.behind })
    }
}

/// Closed, disclosure-safe physical resume strategy actually executed on a
/// resumed page. Omitted on initial pages and cleared on refused spans.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumeStrategy {
    LeftWindowSeek,
    LeftSlotSeek,
    BatchRunResume,
    RunCursorSeek,
    RunSplitResume,
    OrderedSeek,
    RetainedHit,
    RetainedThenSeek,
    PartitionRefold,
    RecomputedPage,
    SeekProgressEmpty,
}

impl ResumeStrategy {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LeftWindowSeek => "left_window_seek",
            Self::LeftSlotSeek => "left_slot_seek",
            Self::BatchRunResume => "batch_run_resume",
            Self::RunCursorSeek => "run_cursor_seek",
            Self::RunSplitResume => "run_split_resume",
            Self::OrderedSeek => "ordered_seek",
            Self::RetainedHit => "retained_hit",
            Self::RetainedThenSeek => "retained_then_seek",
            Self::PartitionRefold => "partition_refold",
            Self::RecomputedPage => "recomputed_page",
            Self::SeekProgressEmpty => "seek_progress_empty",
        }
    }

    /// True iff this resumed page read at least part of its answer from bounded retained state.
    pub const fn used_retained_state(self) -> bool {
        matches!(self, Self::RetainedHit | Self::RetainedThenSeek)
    }

    /// True iff this resumed page recomputed the full input at the sealed cut.
    pub const fn recomputed_full_input(self) -> bool {
        matches!(self, Self::RecomputedPage)
    }
}

/// Closed, disclosure-safe reason why a retained continuation snapshot fell
/// back to bounded refolding or same-cut recomputation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumeFallback {
    Evicted,
    CrossProcess,
    NotRetained,
    WitnessUnavailable,
}

impl ResumeFallback {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Evicted => "evicted",
            Self::CrossProcess => "cross_process",
            Self::NotRetained => "not_retained",
            Self::WitnessUnavailable => "witness_unavailable",
        }
    }
}

/// One free key column of base relation 0's index after its fixed equality prefix.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SeekColumn {
    pub field: String,
    /// True iff the store's index order for this column matches `Value::cmp`
    /// (bool, int64, text, instant, date, decimal, reference — never float).
    pub order_preserving: bool,
    /// True iff facts may store `Null` or omit this column.
    pub nullable: bool,
}

/// Declarative inputs to [`plan_group_seek`]. No data, cardinality or runtime
/// estimate enters the plan.
#[derive(Clone, Copy, Debug)]
pub struct SeekInputs<'a> {
    /// Free columns of base relation 0's index after its fixed equality prefix.
    pub index_fields: &'a [SeekColumn],
    /// Output dimensions as `(relation, field)` pairs (`0` is the base relation).
    pub dimensions: &'a [(usize, &'a str)],
    /// Declared sort terms (`GroupOrder`).
    pub order: &'a [GroupOrder],
    /// Whether the base selection uses `any_of` membership probes.
    pub has_any_of: bool,
    /// Whether the base selection already excludes null/absent on its lead free column
    /// (for example, an explicit lower bound or an exclusive upper bound on null).
    pub lead_excludes_null: bool,
    /// Whether any measure (`Sum`) or fallible scalar evaluation (`matching`, computed
    /// measures, join keys, or `on_predicate`) can refuse on a later partition due to
    /// overflow or inexact cast, requiring a complete fold before returning page 1.
    pub has_overflowing_measure: bool,
    /// Whether caller semantics require checking total groups `<= limit` before
    /// returning page 1 (for example `.first(n).atMost(limit)` with `n < limit`).
    pub require_eager_bound_check: bool,
}

/// Two-phase base scan order preserving `nulls_last` when the leading seek
/// column may hold `Null` or be absent while RTDB indexes order absent/null first.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum SeekPhase {
    NonNull,
    Null,
}

/// Declarative physical pagination strategy for a grouped join.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SeekPlan {
    /// Stream base relation 0 partition by partition over its leading free
    /// index column `field`. Every distinct value of `field` holds disjoint
    /// group keys and sorts strictly in [`SeekPhase`] order, so pages can stop
    /// once full and resume by seeking exclusively past the last completed
    /// partition value.
    OrderedSeek {
        /// Leading free base index column that partitions the stream.
        field: String,
        /// Output dimension index corresponding to `field`.
        dimension: usize,
        /// True iff a `SeekPhase::Null` pass (`upper <= Null`) follows
        /// `SeekPhase::NonNull` (`lower > Null`) to place null-keyed groups last.
        null_phase_after: bool,
    },
    /// Fold the complete input once and page from immutable retained groups
    /// (or recompute on eviction).
    Materialized,
}

/// Choose between stateless partition-ordered seeks and materialized paging
/// purely from declarations, returning both the chosen [`SeekPlan`] and its
/// closed disclosure-safe [`crate::planning::PlanReceipt`].
pub fn plan_group_seek_with_receipt(inputs: SeekInputs<'_>) -> crate::planning::PlanChoice<SeekPlan> {
    use crate::planning::{
        PhysicalStrategy, PlanChoice, PlanDomain, PlanReceipt, RejectedCandidate, RejectionReason,
        SelectionBasis,
    };

    let materialized = |reason: RejectionReason| PlanChoice {
        plan: SeekPlan::Materialized,
        receipt: PlanReceipt::with_rejected(
            PlanDomain::Group,
            PhysicalStrategy::GroupMaterializedFold,
            SelectionBasis::OnlyLegalCandidate,
            [RejectedCandidate::new(PhysicalStrategy::GroupOrderedSeek, reason)],
        ),
    };

    if inputs.dimensions.is_empty() || inputs.has_any_of {
        return materialized(RejectionReason::UnsupportedShape);
    }
    if inputs.has_overflowing_measure {
        return materialized(RejectionReason::OverflowRequiresCompleteFold);
    }
    if inputs.require_eager_bound_check {
        return materialized(RejectionReason::EagerBoundCheckRequired);
    }
    let Some(lead) = inputs.index_fields.first() else {
        return materialized(RejectionReason::MissingIndex);
    };
    if !lead.order_preserving {
        return materialized(RejectionReason::OrderNotSatisfied);
    }

    // The effective first sort term is the first declared order term, or else
    // dimension 0 ascending (from `group_page::compare`'s full-key tiebreak).
    let first = inputs.order.first().copied().unwrap_or(GroupOrder {
        term: GroupTerm::Key(0),
        descending: false,
    });
    let GroupOrder { term: GroupTerm::Key(dimension), descending: false } = first else {
        return materialized(RejectionReason::OrderNotSatisfied);
    };
    if inputs.dimensions.get(dimension).copied() != Some((0, lead.field.as_str())) {
        return materialized(RejectionReason::OrderNotSatisfied);
    }

    PlanChoice {
        plan: SeekPlan::OrderedSeek {
            field: lead.field.clone(),
            dimension,
            null_phase_after: lead.nullable && !inputs.lead_excludes_null,
        },
        receipt: PlanReceipt::with_rejected(
            PlanDomain::Group,
            PhysicalStrategy::GroupOrderedSeek,
            SelectionBasis::DeclarativePreference,
            [RejectedCandidate::new(
                PhysicalStrategy::GroupMaterializedFold,
                RejectionReason::HigherEstimatedCost,
            )],
        ),
    }
}

/// Choose between stateless partition-ordered seeks and materialized paging
/// purely from declarations.
pub fn plan_group_seek(inputs: SeekInputs<'_>) -> SeekPlan {
    plan_group_seek_with_receipt(inputs).plan
}

/// Extract a base row's leading partition value. A missing field reads as `Value::Null`.
pub fn partition_value(row: &JoinedRow, field: &str) -> Value {
    row.get(field).cloned().unwrap_or(Value::Null)
}

/// Compare two values in `order_groups` order (ascending, nulls last).
pub fn compare_partition_value(a: &Value, b: &Value) -> Ordering {
    nulls_last(a, b, false)
}

/// Compare two group keys in `order_groups` tiebreak order (ascending, nulls last).
pub fn compare_group_keys(a: &[Value], b: &[Value]) -> Ordering {
    a.iter()
        .zip(b.iter())
        .map(|(left, right)| nulls_last(left, right, false))
        .find(|ordering| ordering.is_ne())
        .unwrap_or_else(|| a.len().cmp(&b.len()))
}

/// Whether `row` belongs to the partition identified by `expected` under exact
/// relation-IR value equality (including cross-scale decimals and binary64 total order).
pub fn matches_partition(row: &JoinedRow, field: &str, expected: &Value) -> bool {
    compare_values(row.get(field).unwrap_or(&NULL), expected).is_eq()
}

/// One borrowed slice of an [`OrderedGroups`] snapshot.
#[derive(Clone, Debug, PartialEq)]
pub struct GroupSlice<'a> {
    pub groups: &'a [Group],
    /// The last emitted group key while later groups remain in the snapshot.
    pub resume: Option<Vec<Value>>,
}

/// Validated complete groups in exact [`super::group_page`] total order.
/// Immutable once constructed so retried or concurrent pages slice
/// deterministically from any `after` key without mutating shared state.
#[derive(Clone, Debug, PartialEq)]
pub struct OrderedGroups {
    groups: Vec<Group>,
    order: Vec<GroupOrder>,
    width: (usize, usize),
}

fn invalid(detail: &'static str) -> Anomaly {
    Anomaly::from_code(INVALID_PREDICATE, detail)
}

impl OrderedGroups {
    /// Validate arity and key uniqueness, then sort into total order.
    pub fn new(groups: Vec<Group>, width: (usize, usize), order: Vec<GroupOrder>) -> Result<Self> {
        let groups = sort_complete_groups(groups, width, &order)?;
        Ok(Self { groups, order, width })
    }

    pub fn len(&self) -> usize {
        self.groups.len()
    }

    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    pub fn groups(&self) -> &[Group] {
        &self.groups
    }

    pub fn order(&self) -> &[GroupOrder] {
        &self.order
    }

    pub fn width(&self) -> (usize, usize) {
        self.width
    }

    /// Checked retained memory footprint of this ordered snapshot.
    pub fn checked_held_bytes(&self) -> Result<u64> {
        checked_retained_groups_bytes(&self.groups, &self.order)
    }

    /// Exact retained memory footprint of this ordered snapshot.
    pub fn held_bytes(&self) -> u64 {
        retained_groups_bytes(&self.groups, &self.order)
    }

    /// First index strictly after `after`, or `0` when `after` is `None`.
    /// Refuses with `INVALID_PREDICATE` when `after` is absent from the snapshot.
    pub fn start_after(&self, after: Option<&[Value]>) -> Result<usize> {
        let Some(after) = after else {
            return Ok(0);
        };
        if after.len() != self.width.0 {
            return Err(invalid("Stale group continuation"));
        }
        let found = if self.order.is_empty() {
            // Groups are sorted purely by `key` ascending with `nulls_last`.
            self.groups
                .binary_search_by(|group| compare_group_keys(&group.key, after))
                .ok()
        } else {
            self.groups
                .iter()
                .position(|group| compare_group_keys(&group.key, after).is_eq())
        };
        let index = found.ok_or_else(|| invalid("Stale group continuation"))?;
        Ok(index + 1)
    }

    /// Borrow all remaining groups strictly after `after`. Callers that apply a
    /// reply byte bound iterate this slice and stop before the first row that
    /// would exceed the bound after emitting at least one group.
    pub fn tail_after(&self, after: Option<&[Value]>) -> Result<&[Group]> {
        let start = self.start_after(after)?;
        Ok(&self.groups[start..])
    }

    /// Borrow up to `size` groups strictly after `after`, with the exact resume
    /// key while later groups remain.
    pub fn page(&self, after: Option<&[Value]>, size: usize) -> Result<GroupSlice<'_>> {
        if size == 0 {
            return Err(invalid("A group page holds at least one group"));
        }
        let tail = self.tail_after(after)?;
        let take = tail.len().min(size);
        let resume = (take < tail.len()).then(|| tail[take - 1].key.clone());
        Ok(GroupSlice { groups: &tail[..take], resume })
    }
}

/// Exact retained memory footprint of one [`Group`].
pub fn group_bytes(group: &Group) -> u64 {
    super::group_page::group_bytes(group)
}

/// Checked retained memory footprint of an [`OrderedGroups`] snapshot.
pub fn checked_retained_groups_bytes(groups: &[Group], order: &[GroupOrder]) -> Result<u64> {
    let header = u64::try_from(size_of::<OrderedGroups>())
        .map_err(|_| crate::workspace::checked_add_bytes(u64::MAX, 1).unwrap_err())?;
    let order_count = u64::try_from(order.len())
        .map_err(|_| crate::workspace::checked_add_bytes(u64::MAX, 1).unwrap_err())?;
    let order_width = u64::try_from(size_of::<GroupOrder>())
        .map_err(|_| crate::workspace::checked_add_bytes(u64::MAX, 1).unwrap_err())?;
    let base = crate::workspace::checked_add_bytes(
        header,
        crate::workspace::checked_mul_bytes(order_count, order_width)?,
    )?;
    groups.iter().try_fold(base, |acc, group| {
        crate::workspace::checked_add_bytes(acc, super::group_page::checked_group_bytes(group)?)
    })
}

/// Exact retained memory footprint of an [`OrderedGroups`] snapshot.
pub fn retained_groups_bytes(groups: &[Group], order: &[GroupOrder]) -> u64 {
    checked_retained_groups_bytes(groups, order).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::group_page::order_groups;

    fn col(field: &str, order_preserving: bool, nullable: bool) -> SeekColumn {
        SeekColumn { field: field.to_owned(), order_preserving, nullable }
    }

    fn group(keys: &[Value], measures: &[Value]) -> Group {
        Group { key: keys.to_vec(), measures: measures.to_vec() }
    }

    #[test]
    fn ordered_seek_aligns_with_leading_ascending_base_index_column() {
        let index = [col("region", true, false), col("account", true, false)];
        let dims = [(0, "region"), (0, "account"), (1, "tier")];
        let plan = plan_group_seek(SeekInputs {
            index_fields: &index,
            dimensions: &dims,
            order: &[],
            has_any_of: false,
            lead_excludes_null: false,
            has_overflowing_measure: false,
            require_eager_bound_check: false,
        });
        assert_eq!(plan, SeekPlan::OrderedSeek {
            field: "region".into(),
            dimension: 0,
            null_phase_after: false,
        });

        // Explicit ascending order on `region` with a nullable lead enables two-phase nulls_last.
        let nullable_lead = [col("region", true, true), col("account", true, false)];
        let plan = plan_group_seek(SeekInputs {
            index_fields: &nullable_lead,
            dimensions: &dims,
            order: &[GroupOrder { term: GroupTerm::Key(0), descending: false }],
            has_any_of: false,
            lead_excludes_null: false,
            has_overflowing_measure: false,
            require_eager_bound_check: false,
        });
        assert_eq!(plan, SeekPlan::OrderedSeek {
            field: "region".into(),
            dimension: 0,
            null_phase_after: true,
        });

        // When the caller's lower bound already excludes null, no null phase is needed.
        let plan = plan_group_seek(SeekInputs {
            index_fields: &nullable_lead,
            dimensions: &dims,
            order: &[GroupOrder { term: GroupTerm::Key(0), descending: false }],
            has_any_of: false,
            lead_excludes_null: true,
            has_overflowing_measure: false,
            require_eager_bound_check: false,
        });
        assert_eq!(plan, SeekPlan::OrderedSeek {
            field: "region".into(),
            dimension: 0,
            null_phase_after: false,
        });

        // Order naming a later dimension slot that still matches the leading base index column works.
        let reordered_dims = [(1, "tier"), (0, "region")];
        let plan = plan_group_seek(SeekInputs {
            index_fields: &index,
            dimensions: &reordered_dims,
            order: &[GroupOrder { term: GroupTerm::Key(1), descending: false }],
            has_any_of: false,
            lead_excludes_null: false,
            has_overflowing_measure: false,
            require_eager_bound_check: false,
        });
        assert_eq!(plan, SeekPlan::OrderedSeek {
            field: "region".into(),
            dimension: 1,
            null_phase_after: false,
        });
    }

    #[test]
    fn measure_order_descending_float_right_dim_any_of_sum_and_eager_bound_materialize() {
        let index = [col("region", true, false)];
        let dims = [(0, "region"), (1, "tier")];
        let base = SeekInputs {
            index_fields: &index,
            dimensions: &dims,
            order: &[],
            has_any_of: false,
            lead_excludes_null: false,
            has_overflowing_measure: false,
            require_eager_bound_check: false,
        };
        assert_eq!(plan_group_seek(SeekInputs { order: &[GroupOrder { term: GroupTerm::Measure(0), descending: true }], ..base }), SeekPlan::Materialized);
        assert_eq!(plan_group_seek(SeekInputs { order: &[GroupOrder { term: GroupTerm::Key(0), descending: true }], ..base }), SeekPlan::Materialized);
        assert_eq!(plan_group_seek(SeekInputs { order: &[GroupOrder { term: GroupTerm::Key(1), descending: false }], ..base }), SeekPlan::Materialized);
        assert_eq!(plan_group_seek(SeekInputs { has_any_of: true, ..base }), SeekPlan::Materialized);
        assert_eq!(plan_group_seek(SeekInputs { has_overflowing_measure: true, ..base }), SeekPlan::Materialized);
        assert_eq!(plan_group_seek(SeekInputs { require_eager_bound_check: true, ..base }), SeekPlan::Materialized);
        let float_index = [col("region", false, false)];
        assert_eq!(plan_group_seek(SeekInputs { index_fields: &float_index, ..base }), SeekPlan::Materialized);
    }

    #[test]
    fn ordered_groups_matches_order_groups_and_supports_idempotent_retries() {
        let groups = vec![
            group(&[Value::Utf8("west".into()), Value::Int64(2)], &[Value::Int64(5)]),
            group(&[Value::Null, Value::Int64(1)], &[Value::Int64(5)]),
            group(&[Value::Utf8("east".into()), Value::Int64(1)], &[Value::Int64(9)]),
            group(&[Value::Utf8("east".into()), Value::Int64(2)], &[Value::Int64(9)]),
            group(&[Value::Utf8("north".into()), Value::Int64(1)], &[Value::Int64(5)]),
        ];
        for order in [
            vec![],
            vec![GroupOrder { term: GroupTerm::Measure(0), descending: true }],
            vec![GroupOrder { term: GroupTerm::Key(0), descending: false }],
        ] {
            let ordered = OrderedGroups::new(groups.clone(), (2, 1), order.clone()).unwrap();
            assert!(ordered.held_bytes() > 0);
            let mut after: Option<Vec<Value>> = None;
            let mut collected = Vec::new();
            loop {
                let first = ordered.page(after.as_deref(), 2).unwrap();
                let retry = ordered.page(after.as_deref(), 2).unwrap();
                assert_eq!(first, retry, "idempotent retry must return identical page");
                let reference = order_groups(groups.clone(), (2, 1), &order, after.as_deref(), 2).unwrap();
                assert_eq!(first.groups, reference.groups.as_slice());
                assert_eq!(first.resume, reference.resume);
                collected.extend(first.groups.iter().cloned());
                match first.resume {
                    Some(key) => after = Some(key),
                    None => break,
                }
            }
            assert_eq!(collected.len(), groups.len());
            // Tail after the final key is empty; unknown or wrong-arity keys refuse.
            let last_key = collected.last().unwrap().key.clone();
            assert!(ordered.tail_after(Some(&last_key)).unwrap().is_empty());
            assert!(ordered.page(Some(&[Value::Utf8("gone".into()), Value::Int64(0)]), 2).is_err());
            assert!(ordered.page(Some(&[Value::Utf8("east".into())]), 2).is_err());
            assert!(ordered.page(None, 0).is_err());
        }
    }

    #[test]
    fn partition_value_comparison_places_null_last() {
        assert_eq!(compare_partition_value(&Value::Int64(1), &Value::Int64(2)), Ordering::Less);
        assert_eq!(compare_partition_value(&Value::Int64(2), &Value::Null), Ordering::Less);
        assert_eq!(compare_partition_value(&Value::Null, &Value::Int64(-99)), Ordering::Greater);
        assert_eq!(compare_partition_value(&Value::Null, &Value::Null), Ordering::Equal);
    }

    #[test]
    fn prefix_chain_and_run_split_anchor_preserve_exact_evidence_across_repeated_splits() {
        // Simulate 100 wide rows inside one duplicate run split across 5 pages
        // of 20 rows each (2nd, 3rd, 4th, and 5th ACT_BYTES splits).
        let rows: Vec<Vec<u8>> = (0..100).map(|i| format!(r#"{{"id":"r{i}","v":{i}}}"#).into_bytes()).collect();
        let digests: Vec<[u8; 32]> = rows.iter().map(|raw| Sha256::digest(raw).into()).collect();

        let full_chain = PrefixChain::empty().extend_all_digests(&digests);
        let mut cursor = RunSplitAnchor::fresh();
        for chunk in digests.chunks(20) {
            if cursor.run_skip > 0 {
                let start = cursor.emitted - cursor.run_skip;
                let verified = cursor.run_behind.extend_all_digests(&digests[start..cursor.emitted]);
                cursor = cursor.verify_skip(verified).unwrap();
                assert_eq!(cursor.run_skip, 0);
                assert_eq!(cursor.run_behind, cursor.behind);
            }
            let next_behind = cursor.behind.extend_all_digests(chunk);
            cursor = cursor.split_after_anchor(chunk.len(), next_behind).unwrap();
            assert!(cursor.run_skip <= 20, "replay suffix never grows with total emitted");
        }
        assert_eq!(cursor.emitted, 100);
        assert_eq!(cursor.behind, full_chain);
        assert!(PrefixChain::verify_segment(cursor.run_behind, &digests[80..100], cursor.behind));

        // Reordering or dropping a duplicate breaks the chain.
        let mut swapped = digests.clone();
        swapped.swap(0, 1);
        assert_ne!(PrefixChain::empty().extend_all_digests(&swapped), full_chain);
        assert!(cursor.verify_skip(PrefixChain::empty()).is_err());

        // Anchored clean boundary resets run_skip to 0 and supports runs > SIDE_LIMIT.
        let mut deep = RunSplitAnchor::fresh();
        let row_digest: [u8; 32] = Sha256::digest(b"dup").into();
        for _ in 0..60 {
            let next = deep.behind.extend_all_digests(std::iter::repeat(&row_digest).take(25));
            deep = deep.split_after_anchor(25, next).unwrap();
            assert_eq!(deep.run_skip, 25);
            let verified = deep.run_behind.extend_all_digests(std::iter::repeat(&row_digest).take(25));
            deep = deep.verify_skip(verified).unwrap();
        }
        assert_eq!(deep.emitted, 1500);
        assert_eq!(deep.run_skip, 0);
        assert!(deep.split_after_anchor(SIDE_LIMIT + 1, deep.behind).is_err());
    }

    #[test]
    fn resume_strategy_and_fallback_report_truthful_classification() {
        assert_eq!(ResumeStrategy::RetainedHit.as_str(), "retained_hit");
        assert!(ResumeStrategy::RetainedHit.used_retained_state());
        assert!(!ResumeStrategy::RetainedHit.recomputed_full_input());
        assert!(ResumeStrategy::RetainedThenSeek.used_retained_state());
        assert!(!ResumeStrategy::PartitionRefold.used_retained_state());
        assert!(!ResumeStrategy::PartitionRefold.recomputed_full_input());
        assert!(ResumeStrategy::RecomputedPage.recomputed_full_input());
        assert!(!ResumeStrategy::RecomputedPage.used_retained_state());
        assert_eq!(ResumeStrategy::RunSplitResume.as_str(), "run_split_resume");
        assert_eq!(ResumeStrategy::SeekProgressEmpty.as_str(), "seek_progress_empty");
        assert_eq!(ResumeFallback::CrossProcess.as_str(), "cross_process");
        assert_eq!(ResumeFallback::Evicted.as_str(), "evicted");
    }

    #[test]
    fn matches_partition_and_ordered_groups_resume_use_exact_cross_scale_decimal_equality() {
        let mut row = JoinedRow::new();
        row.insert("price".into(), Value::Decimal { scale: 2, unscaled: 1250 });
        assert!(matches_partition(&row, "price", &Value::Decimal { scale: 1, unscaled: 125 }));
        assert!(!matches_partition(&row, "price", &Value::Decimal { scale: 2, unscaled: 1251 }));

        let ordered = OrderedGroups::new(
            vec![
                group(&[Value::Decimal { scale: 2, unscaled: 1250 }], &[Value::Int64(20)]),
                group(&[Value::Decimal { scale: 2, unscaled: 500 }], &[Value::Int64(10)]),
            ],
            (1, 1),
            vec![GroupOrder { term: GroupTerm::Measure(0), descending: false }],
        )
        .unwrap();
        // Resume cursor encoded at normalized scale 0 (`5`) matches stored scale 2 (`5.00`)
        // even when `self.order` is non-empty (measure-ordered scan).
        let after = [Value::Decimal { scale: 0, unscaled: 5 }];
        let page = ordered.page(Some(&after), 4).unwrap();
        assert_eq!(page.groups.len(), 1);
        assert_eq!(page.groups[0].key, vec![Value::Decimal { scale: 2, unscaled: 1250 }]);
        assert_eq!(page.resume, None);
    }
}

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
use super::{
    Group, NULL,
    equijoin::JoinedRow,
    group_page::{GroupOrder, GroupTerm, nulls_last, sort_complete_groups},
};
use crate::{errors::INVALID_PREDICATE, model::Value};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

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
    /// Whether any measure can refuse on a later partition due to overflow (integer `Sum`).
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
/// purely from declarations.
pub fn plan_group_seek(inputs: SeekInputs<'_>) -> SeekPlan {
    if inputs.has_any_of
        || inputs.has_overflowing_measure
        || inputs.require_eager_bound_check
        || inputs.dimensions.is_empty()
    {
        return SeekPlan::Materialized;
    }
    let Some(lead) = inputs.index_fields.first() else {
        return SeekPlan::Materialized;
    };
    if !lead.order_preserving {
        return SeekPlan::Materialized;
    }

    // The effective first sort term is the first declared order term, or else
    // dimension 0 ascending (from `group_page::compare`'s full-key tiebreak).
    let first = inputs.order.first().copied().unwrap_or(GroupOrder {
        term: GroupTerm::Key(0),
        descending: false,
    });
    let GroupOrder { term: GroupTerm::Key(dimension), descending: false } = first else {
        return SeekPlan::Materialized;
    };
    if inputs.dimensions.get(dimension).copied() != Some((0, lead.field.as_str())) {
        return SeekPlan::Materialized;
    }

    SeekPlan::OrderedSeek {
        field: lead.field.clone(),
        dimension,
        null_phase_after: lead.nullable && !inputs.lead_excludes_null,
    }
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

/// Whether `row` belongs to the partition identified by `expected`.
pub fn matches_partition(row: &JoinedRow, field: &str, expected: &Value) -> bool {
    row.get(field).unwrap_or(&NULL) == expected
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
            self.groups.iter().position(|group| group.key == after)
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
    let key_bytes = group.key.iter().fold(0usize, |acc, v| acc.saturating_add(v.held_bytes()));
    let measure_bytes = group.measures.iter().fold(0usize, |acc, v| acc.saturating_add(v.held_bytes()));
    (size_of::<Group>()
        .saturating_add(key_bytes)
        .saturating_add(measure_bytes)) as u64
}

/// Exact retained memory footprint of an [`OrderedGroups`] snapshot.
pub fn retained_groups_bytes(groups: &[Group], order: &[GroupOrder]) -> u64 {
    let base = size_of::<OrderedGroups>()
        .saturating_add(order.len().saturating_mul(size_of::<GroupOrder>())) as u64;
    groups.iter().fold(base, |acc, group| acc.saturating_add(group_bytes(group)))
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
}

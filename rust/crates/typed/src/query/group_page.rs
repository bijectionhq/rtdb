//! Order and page complete groups. Every input group is the whole fold of
//! its key over one admitted input, so a page is a window of one total order
//! and never a sample. The full group key, ascending, breaks every tie.
//! Null sorts after every value in both directions, as the relation
//! language orders it, so reversing a term never moves its nulls. Floats
//! follow the binary64 total order (`float_order`): `-0` before `+0`, which
//! are distinct keys, and every NaN one value after `+inf`.
//! The position is the last emitted key. The caller seals it with the input
//! identity, so a resumed page sees the same groups in the same order.
use super::{
    Group,
    group_limits,
    tuple_expr::{NoOrder, compare_key, in_order},
    whole_answer,
    window::{window_nulls_last as nulls_last, window_page_size_valid},
};
use crate::{errors::INVALID_PREDICATE, model::Value};
use rtdb_value::error::{Anomaly, Result};
use std::cmp::Ordering;

#[path = "group_page_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod group_page_step;
use group_page_step::{self as step, Misshapen, Resumption};

pub use super::group_limits::{GroupOrder, GroupTerm};

#[derive(Debug, PartialEq)]
pub struct GroupPage {
    pub groups: Vec<Group>,
    /// The last emitted key while later groups remain.
    pub resume: Option<Vec<Value>>,
}

/// Checked bytes one finished [`Group`] holds in memory, its own slot included.
pub fn checked_group_bytes(group: &Group) -> Result<u64> {
    let base = u64::try_from(std::mem::size_of_val(group))
        .map_err(|_| crate::workspace::exhausted())?;
    group.key.iter().chain(&group.measures).try_fold(base, |held, value| {
        let one = u64::try_from(value.held_bytes())
            .map_err(|_| crate::workspace::exhausted())?;
        crate::workspace::checked_add_bytes(held, one)
    })
}

/// The bytes one finished [`Group`] holds in memory, its own slot included.
pub fn group_bytes(group: &Group) -> u64 {
    step::held_or_full(checked_group_bytes(group).ok())
}

fn invalid(detail: &'static str) -> Anomaly {
    Anomaly::from_code(INVALID_PREDICATE, detail)
}

#[allow(clippy::indexing_slicing, reason = "`sort_complete_groups` alone reads terms, after it checked the order and every group against the arity.")]
fn term(group: &Group, term: GroupTerm) -> &Value {
    match term {
        GroupTerm::Key(at) => &group.key[at],
        GroupTerm::Measure(at) => &group.measures[at],
    }
}

fn compare(order: &[GroupOrder], a: &Group, b: &Group) -> Ordering {
    order.iter()
        .map(|order| nulls_last(term(a, order.term), term(b, order.term), order.descending))
        .chain(a.key.iter().zip(&b.key).map(|(a, b)| nulls_last(a, b, false)))
        .find(|ordering| ordering.is_ne())
        .unwrap_or(Ordering::Equal)
}

fn admit_shape(groups: &[Group], width: (usize, usize), order: &[GroupOrder]) -> Result<()> {
    let terms_known = group_limits::first_invalid(order, width.0, width.1).is_none();
    let arity_shared = groups.iter().all(|group| group_limits::matches_width(group.key.len(), group.measures.len(), width));
    match step::misshapen(terms_known, arity_shared) {
        None => Ok(()),
        Some(Misshapen::Term) => Err(invalid("A group order names a key or measure of the group")),
        Some(Misshapen::Arity) => Err(invalid("Every group shares the declared key and measure arity")),
    }
}

/// Validate and order complete groups in the total order `order`, breaking
/// every tie by the full group key ascending with nulls last. Refuses a term whose value has no order. A key may hold such a
/// value, since a group asks only for equality.
pub fn sort_complete_groups(
    mut groups: Vec<Group>, width: (usize, usize), order: &[GroupOrder],
) -> Result<Vec<Group>> {
    admit_shape(&groups, width, order)?;
    for group in &groups {
        for order in order { in_order(term(group, order.term)).map_err(NoOrder::into_anomaly)?; }
    }
    groups.sort_unstable_by(|a, b| compare_key(&a.key, &b.key));
    if !groups.is_sorted_by(|a, b| compare_key(&a.key, &b.key).is_lt()) {
        return Err(invalid("A group page orders complete groups, one per key"));
    }
    // Distinct keys leave no tie, so sorting in place needs no scratch copy.
    groups.sort_unstable_by(|a, b| compare(order, a, b));
    Ok(groups)
}

/// `width` is the key and measure arity every group shares. Duplicate keys
/// mean the input is not one complete fold and refuse. An `after` key absent
/// from the groups refuses: the caller restarts at an admitted snapshot. The
/// caller already holds every group, so `size` needs no bound of its own.
#[allow(clippy::indexing_slicing, reason = "positioned_page proves the cursor index is in the delivered range.")]
pub fn order_groups(
    groups: Vec<Group>, width: (usize, usize), order: &[GroupOrder], after: Option<&[Value]>, size: usize,
) -> Result<GroupPage> {
    if !window_page_size_valid(size) {
        return Err(invalid("A group page holds at least one group"));
    }
    let mut groups = sort_complete_groups(groups, width, order)?;
    let from = match after {
        None => whole_answer::Position::First,
        Some(after) => whole_answer::Position::After(rtdb_value::rows::first(groups.len(),
            |at| groups.get(at).is_some_and(|group| compare_key(&group.key, after).is_eq()))),
    };
    let (start, end, cursor) = whole_answer::positioned_page(groups.len(), from, size)
        .ok_or_else(|| invalid("Stale group continuation"))?;
    let resume = cursor.map(|at| groups[at].key.clone());
    groups.truncate(end);
    groups.drain(..start);
    Ok(GroupPage { groups, resume })
}

fn column_name(names: &[String], kind: &str, at: usize) -> String {
    names.get(at).cloned().unwrap_or_else(|| format!("{kind}_{at}"))
}

/// Delivered algebra properties of ordering and paging complete groups through [`order_groups`].
/// Currently every resumed page recomputes the complete groups at the sealed cut, so `continuation`
/// reports [`crate::algebra::Continuation::RecomputesPerPage`] unless pending erasures forbid it.
pub fn group_page_properties(
    input: &crate::algebra::Properties,
    order: &[GroupOrder],
    key_names: &[String],
    measure_names: &[String],
    pending_erasure: bool,
    limit: Option<u64>,
) -> std::result::Result<crate::algebra::Properties, crate::algebra::CompositionRefusal> {
    use crate::algebra::{Continuation, CursorBinding, OrderLimitSpec, OrderTerm, compose_order_limit};
    let mut terms = Vec::with_capacity(order.len());
    for entry in order {
        let name = match entry.term {
            GroupTerm::Key(at) => column_name(key_names, "key", at),
            GroupTerm::Measure(at) => column_name(measure_names, "measure", at),
        };
        terms.push(OrderTerm { column: name, descending: entry.descending, nulls_last: true });
    }
    let paged = step::pages(pending_erasure);
    let mut props = compose_order_limit(
        input,
        OrderLimitSpec {
            terms,
            tie_broken: true,
            clear_order_fields: input.access_predicate.clear_fields_only,
            limit,
            paged,
        },
    )?;
    props.continuation = match step::resumption(paged) {
        Resumption::Forbidden => Continuation::Forbidden,
        Resumption::Recomputes => Continuation::RecomputesPerPage { binding: CursorBinding::FULL },
    };
    props.bounds.reply_byte_split = paged;
    Ok(props)
}

/// Refine an [`crate::algebra::AdmittedPlan`] with ordered group pagination properties.
pub fn admit_group_page_plan(
    admitted: crate::algebra::AdmittedPlan,
    order: &[GroupOrder],
    key_names: &[String],
    measure_names: &[String],
    pending_erasure: bool,
    limit: Option<u64>,
) -> std::result::Result<crate::algebra::AdmittedPlan, crate::algebra::CompositionRefusal> {
    let page_props = group_page_properties(
        admitted.eligible(),
        order,
        key_names,
        measure_names,
        pending_erasure,
        limit,
    )?;
    admitted.refine_eligible(page_props)
}

#[cfg(test)]
mod tests {
    use super::{GroupOrder, GroupTerm, order_groups};
    use crate::{model::Value, query::Group};

    fn group(region: &str, spend: Option<i64>) -> Group {
        Group { key: vec![Value::Utf8(region.into())], measures: vec![spend.map_or(Value::Null, Value::Int64)] }
    }

    fn keys(groups: &[Group]) -> Vec<Value> {
        groups.iter().map(|group| group.key[0].clone()).collect()
    }

    #[test]
    fn pages_concatenate_to_the_complete_order_with_key_tie_break() {
        let groups = vec![group("west", Some(5)), group("east", Some(9)), group("north", Some(5)), group("south", None)];
        let order = [GroupOrder { term: GroupTerm::Measure(0), descending: true }];
        let whole = order_groups(groups.clone(), (1, 1), &order, None, 64).unwrap();
        assert_eq!(whole.resume, None);
        let mut paged = Vec::new();
        let mut after = None;
        loop {
            let page = order_groups(groups.clone(), (1, 1), &order, after.as_deref(), 1).unwrap();
            paged.extend(page.groups);
            match page.resume { Some(key) => after = Some(key), None => break }
        }
        assert_eq!(keys(&paged), keys(&whole.groups));
        assert_eq!(keys(&whole.groups)[1..3], [Value::Utf8("north".into()), Value::Utf8("west".into())]);
        assert_eq!(keys(&whole.groups)[3], Value::Utf8("south".into()));
        let ascending = order_groups(groups, (1, 1), &[GroupOrder { term: GroupTerm::Measure(0), descending: false }], None, 64).unwrap();
        assert_eq!(keys(&ascending.groups)[3], Value::Utf8("south".into()));
    }

    #[test]
    fn a_struct_is_a_key_and_no_order_term() {
        let shown = |n| Value::Struct([("n".to_string(), Value::Int64(n))].into());
        let groups = [2, 1].map(|n| Group { key: vec![shown(n)], measures: vec![Value::Int64(n)] }).to_vec();
        let by = |term| order_groups(groups.clone(), (1, 1), &[GroupOrder { term, descending: false }], None, 64);
        assert_eq!(keys(&by(GroupTerm::Measure(0)).unwrap().groups), [shown(1), shown(2)]);
        let refused = by(GroupTerm::Key(0)).unwrap_err().to_string();
        assert!(refused.contains("a struct has no order"), "{refused}");
    }

    #[test]
    fn float_keys_use_the_total_order_with_signed_zeros_apart_and_nulls_last() {
        use crate::model::F64;
        let groups: Vec<Group> = [f64::NAN, 0.0, -0.0, f64::INFINITY, -1.0].into_iter()
            .map(|x| Group { key: vec![Value::Float64(F64(x))], measures: vec![Value::Int64(1)] })
            .chain([Group { key: vec![Value::Null], measures: vec![Value::Int64(1)] }]).collect();
        let bits = |descending| order_groups(groups.clone(), (1, 1), &[GroupOrder { term: GroupTerm::Key(0), descending }], None, 64)
            .unwrap().groups.iter().map(|group| match &group.key[0] {
                Value::Float64(F64(x)) => Some(x.to_bits()),
                _ => None,
            }).collect::<Vec<_>>();
        let expected = |xs: &[f64]| xs.iter().map(|x| Some(x.to_bits())).chain([None]).collect::<Vec<_>>();
        assert_eq!(bits(false), expected(&[-1.0, -0.0, 0.0, f64::INFINITY, f64::NAN]));
        assert_eq!(bits(true), expected(&[f64::NAN, f64::INFINITY, 0.0, -0.0, -1.0]));
    }

    #[test]
    fn groups_that_all_tie_page_disjointly_in_ascending_key_order_either_way() {
        let tied: Vec<Group> = (0..2048).map(|at| Group { key: vec![Value::Int64(2047 - at)], measures: vec![Value::Int64(7)] }).collect();
        for descending in [false, true] {
            let order = [GroupOrder { term: GroupTerm::Measure(0), descending }];
            let (mut seen, mut after) = (Vec::new(), None);
            loop {
                let page = order_groups(tied.clone(), (1, 1), &order, after.as_deref(), 1000).unwrap();
                seen.extend(page.groups.into_iter().map(|group| group.key[0].clone()));
                match page.resume { Some(key) => after = Some(key), None => break }
            }
            assert_eq!(seen, (0..2048).map(Value::Int64).collect::<Vec<_>>());
        }
    }

    #[test]
    fn one_page_may_hold_every_group_a_fold_admits() {
        let groups: Vec<Group> = (0..8191).map(|at| Group { key: vec![Value::Int64(at)], measures: vec![Value::Int64(1)] }).collect();
        for size in [8191, usize::MAX] {
            let page = order_groups(groups.clone(), (1, 1), &[], Some(&[Value::Int64(0)]), size).unwrap();
            assert_eq!((page.groups.len(), page.resume), (8190, None));
        }
        let page = order_groups(groups, (1, 1), &[], None, 5000).unwrap();
        assert_eq!((page.groups.len(), page.resume), (5000, Some(vec![Value::Int64(4999)])));
    }

    #[test]
    fn pending_erasure_forbids_both_byte_splitting_and_recomputation() {
        use crate::algebra::{Continuation, CursorBinding, AccessPredicate, Properties, ValidTime};
        let input = Properties::index_scan(vec!["region".into()], false, ValidTime::Atemporal, AccessPredicate::PUBLIC, true, Some(40));
        let page = |pending| super::group_page_properties(&input, &[], &[], &[], pending, Some(10)).unwrap();
        let held = page(true);
        assert_eq!(held.continuation, Continuation::Forbidden);
        assert!(!held.bounds.reply_byte_split);
        let ready = page(false);
        assert_eq!(ready.continuation, Continuation::RecomputesPerPage { binding: CursorBinding::FULL });
        assert!(ready.bounds.reply_byte_split);
        assert_eq!(held.bounds.logical_limit, Some(10));
        assert_eq!(ready.bounds.logical_limit, held.bounds.logical_limit);
    }

    #[test]
    fn duplicate_keys_out_of_range_terms_and_unknown_positions_refuse() {
        let order = [GroupOrder { term: GroupTerm::Key(0), descending: false }];
        assert!(order_groups(Vec::new(), (0, 1), &order, None, 4).is_err());
        assert!(order_groups(vec![group("a", None)], (1, 2), &order, None, 4).is_err());
        assert!(order_groups(vec![group("a", None), group("a", Some(1))], (1, 1), &order, None, 4).is_err());
        assert!(order_groups(vec![group("a", None)], (1, 1), &[GroupOrder { term: GroupTerm::Measure(1), descending: false }], None, 4).is_err());
        assert!(order_groups(vec![group("a", None)], (1, 1), &order, Some(&[Value::Utf8("gone".into())]), 4).is_err());
        assert!(order_groups(vec![group("a", None)], (1, 1), &order, None, 0).is_err());
        let last = order_groups(vec![group("a", None)], (1, 1), &order, Some(&[Value::Utf8("a".into())]), 4).unwrap();
        assert_eq!(last, super::GroupPage { groups: Vec::new(), resume: None });
        assert!(super::group_bytes(&group("long-region-name", Some(1))) > super::group_bytes(&group("a", Some(1))));
    }
}

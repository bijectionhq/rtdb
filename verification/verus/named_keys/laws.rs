use crate::{
    bound_key::{BoundKey, bounds_are_ordered, one_bound}, byte_order_keys::byte_strings_are_ordered, lookup::at,
    at_order::instants_are_ordered, scan::At, table_name::{TableName, names_are_ordered, one_name}, text_order::texts_are_ordered,
    snapshot_step::{LookupStatus, SnapshotMember, SnapshotView, live_by_node, lookup_by_node}, tighter_limit::tighter_limit, timestamp::Timestamp,
    timestamp_order::{time_cmp_is_order, times_are_ordered},
    removals::{Step, Told, a_deadline_is_told_at_its_first_end, asked, before, ends_it, tells, then},
    told::{alike, noted, what_is_kept_answers_as_the_steps},
};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use vstd::{laws_cmp::{group_laws_cmp, obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::cmp::OrdSpec};

verus! {

// LAW: a map that was given one table answers its value under a table of the same two names, and nothing under any other.
pub fn one_table_is_found_and_no_other(held: TableName, value: u64, key: &TableName) -> (out: Option<u64>)
    ensures out == if one_name(held, *key) { Some(value) } else { None::<u64> },
{
    proof {
        names_are_ordered();
        assert((held.cmp_spec(key) == Ordering::Equal) <==> one_name(held, *key)) by {
            names_are_ordered();
        }
    }
    let ghost given = held;
    let mut map: BTreeMap<TableName, u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(given)); }
    match at(&map, key) {
        Some(value) => Some(*value),
        None => None,
    }
}

// LAW: a charge that a batch keeps under a bound is found under the same table, index and scope, and under no other bound.
pub fn one_bound_is_found_and_no_other(held: BoundKey, value: u64, key: &BoundKey) -> (out: Option<u64>)
    ensures out == if one_bound(held, *key) { Some(value) } else { None::<u64> },
{
    proof { bounds_are_ordered(); }
    let ghost given = held;
    let mut map: BTreeMap<BoundKey, u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(given)); }
    match at(&map, key) {
        Some(value) => Some(*value),
        None => None,
    }
}

// LAW: the change of a timed bound is kept at its own instant.
pub fn one_instant_is_found_and_no_other(held: At, value: u64, key: &At) -> (out: Option<u64>)
    ensures out == if held == *key { Some(value) } else { None::<u64> },
{
    proof { instants_are_ordered(); assert(obeys_cmp_concrete_eq::<At>()); }
    let mut map: BTreeMap<At, u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(held)); }
    match at(&map, key) {
        Some(value) => Some(*value),
        None => None,
    }
}

// LAW: what is kept under a time is found under that time alone.
pub fn one_time_is_found_and_no_other(held: Timestamp, value: u64, key: &Timestamp) -> (out: Option<u64>)
    ensures out == if held == *key { Some(value) } else { None::<u64> },
{
    proof { times_are_ordered(); assert(obeys_cmp_concrete_eq::<Timestamp>()); }
    let mut map: BTreeMap<Timestamp, u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(held)); }
    match at(&map, key) {
        Some(value) => Some(*value),
        None => None,
    }
}

/// What a cap of time lets through. An absent one lets everything through.
pub open spec fn admits(cap: Option<Timestamp>, at: i64) -> bool { cap matches Some(cap) ==> at <= cap.0 }

// LAW: two caps of time let through exactly what both let through.
pub fn the_earlier_of_two_caps_holds(left: Option<Timestamp>, right: Option<Timestamp>) -> (out: Option<Timestamp>)
    ensures forall|at: i64| #[trigger] admits(out, at) == (admits(left, at) && admits(right, at)),
{
    proof {
        if let (Some(a), Some(b)) = (left, right) {
            time_cmp_is_order(a, b);
        }
    }
    tighter_limit(left, right)
}

// LAW: the member of a fresh view is found under the id of its node, letter by letter, until it expires, and under no other id.
pub fn a_member_is_found_by_its_node(refresh_by: i64, held: &str, expires: i64, node: &str, now: i64) -> (out: LookupStatus<u64>)
    ensures
        now >= refresh_by ==> out is Unknown,
        now < refresh_by ==> out is Live == (held@ == node@ && now < expires),
        now < refresh_by ==> out is Absent == !(held@ == node@ && now < expires),
{
    let members = [SnapshotMember { node: held, writer_key: None, expires_at_millis: expires, record: 0u64 }];
    let view = SnapshotView { refresh_by_millis: refresh_by, members: &members };
    let out = lookup_by_node(Some(view), &node, now);
    proof {
        assert(view.members@.len() == 1);
        assert(view.members@[0].node@ == held@);
        assert(live_by_node(view.members@[0], node, now) == (held@ == node@ && now < expires));
    }
    out
}

// LAW: the keys that the commit judge hands to `told::Told` and to `sweep_page::runs` meet what these ask of a key: a table, a
// row with its table, a deadline with its row, and a row as a sweep lends it.
pub proof fn the_judge_asks_with_lawful_keys()
    ensures
        obeys_cmp::<TableName>(),
        obeys_cmp::<(TableName, Vec<u8>)>(),
        obeys_cmp::<(TableName, Vec<u8>, String)>(),
        obeys_cmp::<(&TableName, &[u8])>(),
{
    broadcast use group_laws_cmp;
    names_are_ordered();
    texts_are_ordered();
    byte_strings_are_ordered();
    assert(obeys_cmp::<&TableName>());
}

// LAW: the state kept by the judge tells a deadline at its first end and still agrees with the history at the next write.
pub(crate) proof fn kept_deadline_has_one_first_end(steps: Seq<Step>, n: int, kept: Told)
    requires 0 <= n < steps.len(), alike(kept, before(steps, n)),
    ensures
        tells(kept, steps[n]) <==> ends_it(steps[n]) && forall|i: int| 0 <= i < n ==> !ends_it(#[trigger] steps[i]),
        alike(noted(kept, asked(steps[n].takes, kept.gone), steps[n].ends), before(steps, n + 1)),
{
    what_is_kept_answers_as_the_steps(kept, before(steps, n), steps[n]);
    a_deadline_is_told_at_its_first_end(steps, n);
    assert(before(steps, n + 1) == then(before(steps, n), steps[n]));
}

}

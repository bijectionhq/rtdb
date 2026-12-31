//! Independent list oracle, workload schedules and adapter checks for keyed collections.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if entry.0 == key { Some(entry.1) } else { None }),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.readRow
pub(super) fn lookup(entry: (u32, u32), key: u32) -> Option<u32> {
    if entry.0 == key { Some(entry.1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match value { Some(v) => Some((key, v)), None => None }),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.writeRow
pub(super) fn replacement(key: u32, value: Option<u32>) -> Option<(u32, u32)> {
    match value { Some(v) => Some((key, v)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((match after { Some(lo) => lo < key, None => true })
        && (match through { Some(hi) => key <= hi, None => true })),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.inRange
pub(super) fn in_range(key: u32, after: Option<u32>, through: Option<u32>) -> bool {
    let above = match after { Some(lo) => lo < key, None => true };
    let within = match through { Some(hi) => key <= hi, None => true };
    above && within
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!odd_only || value % 2 == 1),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.accepts
pub(super) fn passes_filter(value: u32, odd_only: bool) -> bool {
    !odd_only || value % 2 == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 168,
    ensures out < 24, out == (step * 7) % 24,
))]
pub(super) fn map_key(step: u32) -> u32 {
    step * 7 % 24
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (step % 16 == 0),
))]
pub(super) fn map_snapshot(step: u32) -> bool {
    step % 16 == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 168,
    ensures out < 6, out == (step + step / 24) % 6,
))]
pub(super) fn map_operation(step: u32) -> u32 {
    (step + step / 24) % 6
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match held { Some(v) => Err(v), None => Ok(()) }),
))]
pub(super) fn insert_result(held: Option<u32>) -> Result<(), u32> {
    match held { Some(v) => Err(v), None => Ok(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match held { Some(v) => if v % 2 == 0 { held } else { None }, None => None }),
))]
pub(super) fn keep_even(held: Option<u32>) -> Option<u32> {
    match held { Some(v) if v % 2 == 0 => held, _ => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 60,
    ensures out < 11, out == (step * 5) % 11,
))]
pub(super) fn set_item(step: u32) -> u32 {
    step * 5 % 11
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (step % 10 == 0),
))]
pub(super) fn set_snapshot(step: u32) -> bool {
    step % 10 == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (step % 3 == 0),
))]
pub(super) fn set_removal(step: u32) -> bool {
    step % 3 == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => forall|i: int| 0 <= i < entries@.len() ==> (#[trigger] entries@[i]).0 != key,
        Some(v) => exists|i: int| 0 <= i < entries@.len() && entries@[i] == (key, v)
            && (forall|j: int| 0 <= j < i ==> (#[trigger] entries@[j]).0 != key),
    },
))]
pub(super) fn get(entries: &[(u32, u32)], key: u32) -> Option<u32> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= entries@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] entries@[i]).0 != key,
        decreases entries@.len() - at,
    ))]
    while at < entries.len() {
        let found = lookup(entries[at], key);
        if found.is_some() {
            #[cfg(verus_keep_ghost)]
            proof! { assert(entries@[at as int] == (key, found->Some_0)); }
            return found;
        }
        at += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == items@.contains(item),
))]
pub(super) fn contains(items: &[u32], item: u32) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= items@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] items@[i] != item,
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        if items[at] == item { return true; }
        at += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (existing != removed),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.survives
pub(super) fn retain_other(existing: u32, removed: u32) -> bool {
    existing != removed
}

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: keyed_edits
    pub(super) open spec fn eligible(entry: (u32, u32), after: Option<u32>, through: Option<u32>, odd: bool) -> bool {
        (match after { Some(lo) => lo < entry.0, None => true })
            && (match through { Some(hi) => entry.0 <= hi, None => true })
            && (!odd || entry.1 % 2 == 1)
    }

    pub(super) open spec fn precedes(a: (u32, u32), b: (u32, u32)) -> bool {
        a.0 < b.0 || (a.0 == b.0 && a.1 <= b.1)
    }

    pub(super) open spec fn minimum(entries: Seq<(u32, u32)>, n: int, after: Option<u32>, through: Option<u32>,
                    odd: bool, best: Option<(u32, u32)>) -> bool {
        &&& (best is Some ==> eligible(best->Some_0, after, through, odd)
            && exists|i: int| 0 <= i < n && entries[i] == best->Some_0)
        &&& forall|i: int| 0 <= i < n && eligible(#[trigger] entries[i], after, through, odd)
            ==> best is Some && precedes(best->Some_0, entries[i])
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == eligible(entry, after, through, odd),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.eligible
fn candidate(entry: (u32, u32), after: Option<u32>, through: Option<u32>, odd: bool) -> bool {
    in_range(entry.0, after, through) && passes_filter(entry.1, odd)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match best {
        Some(old) => if precedes(old, entry) { old } else { entry },
        None => entry,
    }),
))]
fn earlier(best: Option<(u32, u32)>, entry: (u32, u32)) -> (u32, u32) {
    match best {
        Some(old) if old.0 < entry.0 || (old.0 == entry.0 && old.1 <= entry.1) => old,
        _ => entry,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures minimum(entries@, entries@.len() as int, after, through, odd, out),
))]
pub(super) fn first(entries: &[(u32, u32)], after: Option<u32>, through: Option<u32>, odd: bool) -> Option<(u32, u32)> {
    let mut best = None;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= entries@.len(),
            minimum(entries@, at as int, after, through, odd, best),
        decreases entries@.len() - at,
    ))]
    while at < entries.len() {
        let entry = entries[at];
        if candidate(entry, after, through, odd) {
            best = Some(earlier(best, entry));
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(minimum(entries@, at + 1, after, through, odd, best)); }
        at += 1;
    }
    best
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if held is None { Some(step) } else { None }),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.insertProposal
pub(super) fn insert_if_absent(held: Option<u32>, step: u32) -> Option<u32> {
    match held { None => Some(step), Some(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match held {
        None => out == Some(1u32),
        Some(v) => if v == u32::MAX { out is None } else { out is Some && out->Some_0 == v + 1 },
    },
))]
pub(super) fn increment(held: Option<u32>) -> Option<u32> {
    match held { None => Some(1), Some(v) => v.checked_add(1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (present != !removing),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.changes
pub(super) fn membership_changes(present: bool, removing: bool) -> bool {
    if removing { present } else { !present }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if probe == edited { written } else { previous }),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.value
pub(super) fn value_after(probe: u32, edited: u32, previous: Option<u32>, written: Option<u32>) -> Option<u32> {
    if probe == edited { written } else { previous }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((probe == edited && !removing) || (probe != edited && previous)),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.memberAt
pub(super) fn member_after(probe: u32, edited: u32, previous: bool, removing: bool) -> bool {
    if probe == edited { !removing } else { previous }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before as int + (if present { 1int } else { 0int })
        == after as int + (if was_present { 1int } else { 0int })),
))]
pub(super) fn size_agrees(before: usize, after: usize, was_present: bool, present: bool) -> bool {
    match (was_present, present) {
        (false, true) => before < after && after - before == 1,
        (true, false) => after < before && before - after == 1,
        _ => before == after,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn other_entries(xs: Seq<(u32, u32)>, n: nat, key: u32) -> Seq<(u32, u32)>
        recommends n <= xs.len(),
        decreases n,
    {
        if n == 0 { Seq::empty() } else {
            let prior = other_entries(xs, (n - 1) as nat, key);
            if xs[n - 1].0 == key { prior } else { prior.push(xs[n - 1]) }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(kept)@ == (if entry.0 == key { old(kept)@ } else { old(kept)@.push(entry) }),
))]
fn retain_entry(kept: &mut Vec<(u32, u32)>, entry: (u32, u32), key: u32) {
    if retain_other(entry.0, key) { kept.push(entry); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == other_entries(xs@, xs@.len(), key),
))]
fn filter_entries(xs: &[(u32, u32)], key: u32) -> Vec<(u32, u32)> {
    let mut kept = Vec::new();
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= xs.len(), kept@ == other_entries(xs@, at as nat, key),
        decreases xs.len() - at,
    ))]
    while at < xs.len() {
        retain_entry(&mut kept, xs[at], key);
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal_with_fuel(other_entries, 2);
            assert(kept@ == other_entries(xs@, at as nat, key));
        }
    }
    kept
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn other_items(xs: Seq<u32>, n: nat, key: u32) -> Seq<u32>
        recommends n <= xs.len(),
        decreases n,
    {
        if n == 0 { Seq::empty() } else {
            let prior = other_items(xs, (n - 1) as nat, key);
            if xs[n - 1] == key { prior } else { prior.push(xs[n - 1]) }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(kept)@ == (if item == key { old(kept)@ } else { old(kept)@.push(item) }),
))]
fn retain_item(kept: &mut Vec<u32>, item: u32, key: u32) {
    if retain_other(item, key) { kept.push(item); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == other_items(xs@, xs@.len(), key),
))]
fn filter_items(xs: &[u32], key: u32) -> Vec<u32> {
    let mut kept = Vec::new();
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= xs.len(), kept@ == other_items(xs@, at as nat, key),
        decreases xs.len() - at,
    ))]
    while at < xs.len() {
        retain_item(&mut kept, xs[at], key);
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal_with_fuel(other_items, 2);
            assert(kept@ == other_items(xs@, at as nat, key));
        }
    }
    kept
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let kept = other_entries(entries@, entries@.len(), key);
        out@ == match value { Some(v) => kept.push((key, v)), None => kept }
    }),
))]
pub(super) fn put(entries: &[(u32, u32)], key: u32, value: Option<u32>) -> Vec<(u32, u32)> {
    let mut kept = filter_entries(entries, key);
    if let Some(entry) = replacement(key, value) { kept.push(entry); }
    kept
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(items)@ == (if removing {
        other_items(old(items)@, old(items)@.len(), item)
    } else if old(items)@.contains(item) {
        old(items)@
    } else {
        old(items)@.push(item)
    }),
))]
pub(super) fn update_set(items: &mut Vec<u32>, item: u32, removing: bool) {
    if removing {
        *items = filter_items(items, item);
    } else if !contains(items, item) {
        items.push(item);
    }
}

// Callbacks supplied to the adapters are independent of the list's expected results.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match previous { Some(v) => Err(*v), None => Ok(step) }),
))]
pub(super) fn try_insert(previous: Option<&u32>, step: u32) -> Result<u32, u32> {
    match previous { Some(v) => Err(*v), None => Ok(step) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires previous is Some ==> previous->Some_0 < u32::MAX,
    ensures out is Some, out->Some_0 == (match previous { Some(v) => v + 1, None => 1int }),
))]
pub(super) fn bump(previous: Option<u32>) -> Option<u32> {
    match previous { Some(v) => Some(v + 1), None => Some(1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if previous is Some && previous->Some_0 % 2 == 1 { None } else { previous }),
))]
pub(super) fn discard_odd(previous: Option<u32>) -> Option<u32> {
    match previous { Some(v) if v % 2 != 0 => None, _ => previous }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if previous == Some(target) { None } else { previous }),
))]
pub(super) fn discard_value(previous: Option<u32>, target: u32) -> Option<u32> {
    match previous { Some(v) if v == target => None, _ => previous }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!odd || value % 2 == 1),
))]
pub(super) fn accepts_value(value: u32, odd: bool) -> bool {
    if odd { value % 2 != 0 } else { true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (*value >= minimum),
))]
pub(super) fn meets_threshold(value: &i32, minimum: i32) -> bool {
    *value >= minimum
}

// Exercise the adapters through their public laws, independently of the list model.
use super::{Edited, EmptyGroup, Members, Rows, Tables};
#[cfg(verus_keep_ghost)]
use super::{Contained, Shown, only};

pub(super) enum Edit {
    Replace,
    Insert,
    Increment,
    KeepEven,
    Remove,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 168,
    ensures ({
        let op = (step + step / 24) % 6;
        out == if op == 1 { Edit::Insert }
            else if op == 3 { Edit::Increment }
            else if op == 4 { Edit::KeepEven }
            else if op == 5 { Edit::Remove }
            else { Edit::Replace }
    }),
))]
pub(super) fn edit(step: u32) -> Edit {
    match map_operation(step) {
        0 | 2 => Edit::Replace,
        1 => Edit::Insert,
        3 => Edit::Increment,
        4 => Edit::KeepEven,
        _ => Edit::Remove,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == map.held(key),
))]
pub(super) fn read_value<M: Tables<u32, u32>>(map: &M, key: u32) -> Option<u32> {
    match map.get(&key) { Some(value) => Some(*value), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(value), only(*old(map), *final(map), key, Some(value)),
))]
pub(super) fn write_and_read<M: Edited<u32, u32>>(map: &mut M, key: u32, value: u32) -> Option<u32> {
    map.set(key, value);
    read_value(map, key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(map).held(key), None::<u32>), only(*old(map), *final(map), key, None::<u32>),
))]
pub(super) fn take_and_read<M: Rows<u32, u32>>(map: &mut M, key: u32) -> (Option<u32>, Option<u32>) {
    let taken = map.take(&key);
    (taken, read_value(map, key))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if removing { old(set).has(item) } else { !old(set).has(item) }),
        forall|other: u32| #[trigger] final(set).has(other)
            == (if other == item { !removing } else { old(set).has(other) }),
))]
pub(super) fn apply_membership<S: Members<u32>>(set: &mut S, item: u32, removing: bool) -> bool {
    if removing { set.leave(&item) } else { set.enter(item) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!old(set).has(item), false),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) || other == item),
))]
pub(super) fn enter_twice<T: Copy, S: Members<T>>(set: &mut S, item: T) -> (bool, bool) {
    let first = set.enter(item);
    (first, set.enter(item))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(set).has(*item), false),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) && other != *item),
))]
pub(super) fn leave_twice<T, S: Members<T>>(set: &mut S, item: &T) -> (bool, bool) {
    let first = set.leave(item);
    (first, set.leave(item))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!old(set).has(item), false),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) || other == item),
))]
pub(super) fn enter_and_check_empty<T, S: Members<T> + EmptyGroup<T>>(set: &mut S, item: T) -> (bool, bool) {
    let inserted = set.enter(item);
    #[cfg(verus_keep_ghost)]
    proof! { assert(set.has(item)); }
    (inserted, set.is_none())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if held is Some { Err(refusal) } else { Ok(1u32) }),
))]
pub(super) fn insert_one<E>(held: Option<&u32>, refusal: E) -> Result<u32, E> {
    match held { Some(_) => Err(refusal), None => Ok(1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held is Some ==> held->Some_0 < u32::MAX,
    ensures (out is Some) == (held is Some), held is Some ==> out->Some_0 == held->Some_0 + 1,
))]
pub(super) fn bump_present(held: Option<u32>) -> Option<u32> {
    match held { Some(value) => Some(value + 1), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit { Some((k, v)) => Some((*k, *v)), None => None }),
))]
pub(super) fn copy_hit(hit: Option<(&u32, &u32)>) -> Option<(u32, u32)> {
    match hit { Some((key, value)) => Some((*key, *value)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit { Some((time, _)) => Some(*time), None => None }),
))]
pub(super) fn hit_time(hit: Option<(&i64, &i32)>) -> Option<i64> {
    match hit { Some((time, _)) => Some(*time), None => None }
}

// Keep the snapshot decision tied to the same step as the edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 168,
    ensures out.0 == (step * 7) % 24, out.1 == (step % 16 == 0),
))]
pub(super) fn map_step(step: u32) -> (u32, bool) {
    (map_key(step), map_snapshot(step))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 60,
    ensures out.0 == (step * 5) % 11, out.1 == (step % 3 == 0), out.2 == (step % 10 == 0),
))]
pub(super) fn set_step(step: u32) -> (u32, bool, bool) {
    (set_item(step), set_removal(step), set_snapshot(step))
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(entries)@ == (if held is Some { old(entries)@ } else {
        other_entries(old(entries)@, old(entries)@.len(), key).push((key, step))
    }),
))]
pub(super) fn record_insert(entries: &mut Vec<(u32, u32)>, key: u32, held: Option<u32>, step: u32) {
    if let Some(value) = insert_if_absent(held, step) {
        *entries = put(entries, key, Some(value));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hit is Some ==> eligible(hit->Some_0, after, through, odd)),
))]
pub(super) fn valid_hit(hit: Option<(u32, u32)>, after: Option<u32>, through: Option<u32>, odd: bool) -> bool {
    match hit { Some(pair) => candidate(pair, after, through, odd), None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (model == actual && actual == (if probe == key { written } else { prior })),
))]
pub(super) fn agrees_at_key(
    probe: u32, key: u32, prior: Option<u32>, written: Option<u32>, model: Option<u32>, actual: Option<u32>,
) -> bool {
    let expected = value_after(probe, key, prior, written);
    model == expected && actual == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (model == actual && actual == (if probe == item { !removing } else { prior })),
))]
pub(super) fn agrees_at_item(
    probe: u32, item: u32, prior: bool, removing: bool, model: bool, actual: bool,
) -> bool {
    let expected = member_after(probe, item, prior, removing);
    actual == expected && model == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map.held(left), map.held(right)),
))]
pub(super) fn read_pair<M: Tables<u32, u32>>(map: &M, left: u32, right: u32) -> (Option<u32>, Option<u32>) {
    (read_value(map, left), read_value(map, right))
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures forall|key: u32| #[trigger] final(map).held(key) ==
        (if key == second.0 { Some(second.1) }
         else if key == first.0 { Some(first.1) } else { old(map).held(key) }),
))]
pub(super) fn write_pair<M: Edited<u32, u32>>(map: &mut M, first: (u32, u32), second: (u32, u32)) {
    map.set(first.0, first.1);
    map.set(second.0, second.1);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!old(set).has(item), true),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) && other != item),
))]
pub(super) fn enter_then_leave<T: Copy, S: Members<T>>(set: &mut S, item: T) -> (bool, bool) {
    let added = set.enter(item);
    (added, set.leave(&item))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(set).has(item), true),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) || other == item),
))]
pub(super) fn leave_then_enter<T, S: Members<T>>(set: &mut S, item: T) -> (bool, bool) {
    let removed = set.leave(&item);
    (removed, set.enter(item))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(set).has(*first), old(set).has(*second) && *first != *second),
        forall|other: T| #[trigger] final(set).has(other)
            == (old(set).has(other) && other != *first && other != *second),
))]
pub(super) fn leave_pair<T, S: Members<T>>(set: &mut S, first: &T, second: &T) -> (bool, bool) {
    let removed = set.leave(first);
    (removed, set.leave(second))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.1, forall|item: T| !#[trigger] out.0.has(item),
))]
pub(super) fn new_group<T, S: EmptyGroup<T>>() -> (S, bool) {
    let group = S::none();
    let empty = group.is_none();
    (group, empty)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == map.held(key),
        match out.1 {
            None => forall|i: int| 0 <= i < entries@.len() ==> (#[trigger] entries@[i]).0 != key,
            Some(v) => exists|i: int| 0 <= i < entries@.len() && entries@[i] == (key, v)
                && (forall|j: int| 0 <= j < i ==> (#[trigger] entries@[j]).0 != key),
        },
))]
pub(super) fn lookup_pair<M: Tables<u32, u32>>(
    map: &M, entries: &[(u32, u32)], key: u32,
) -> (Option<u32>, Option<u32>) {
    (read_value(map, key), get(entries, key))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found == expected && (found is Some ==> eligible(found->Some_0, after, through, odd))),
))]
pub(super) fn agrees_range(
    found: Option<(u32, u32)>, expected: Option<(u32, u32)>, after: Option<u32>, through: Option<u32>, odd: bool,
) -> bool {
    valid_hit(found, after, through, odd) && found == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (time is Some ==> (after is Some ==> after->Some_0 < time->Some_0)
        && time->Some_0 <= through),
))]
pub(super) fn valid_time(time: Option<i64>, after: Option<i64>, through: i64) -> bool {
    match time {
        None => true,
        Some(t) => t <= through && match after { Some(start) => start < t, None => true },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if lo < hi { 1usize } else { 0usize }),
))]
pub(super) fn range_opens(lo: i32, hi: i32) -> usize {
    if lo >= hi { 0 } else { 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match op {
        Edit::Replace => Some(step),
        Edit::Insert => if held is None { Some(step) } else { held },
        Edit::Increment => match held {
            None => Some(1u32),
            Some(v) => if v == u32::MAX { None } else { Some((v + 1) as u32) },
        },
        Edit::KeepEven => if held is Some && held->Some_0 % 2 == 0 { held } else { None },
        Edit::Remove => None,
    },
))]
pub(super) fn edited_value(op: Edit, held: Option<u32>, step: u32) -> Option<u32> {
    match op {
        Edit::Replace => Some(step),
        Edit::Insert => match held { Some(_) => held, None => Some(step) },
        Edit::Increment => increment(held),
        Edit::KeepEven => keep_even(held),
        Edit::Remove => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (actual == model && before as int + (if written is Some { 1int } else { 0int })
        == actual as int + (if held is Some { 1int } else { 0int })),
))]
pub(super) fn map_size(before: usize, actual: usize, model: usize, held: Option<u32>, written: Option<u32>) -> bool {
    actual == model && size_agrees(before, actual, held.is_some(), written.is_some())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before as int + (if removing { 0int } else { 1int })
        == after as int + (if present { 1int } else { 0int })),
))]
pub(super) fn set_size(before: usize, after: usize, present: bool, removing: bool) -> bool {
    size_agrees(before, after, present, !removing)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == snapshot@.contains(item)),
))]
pub(super) fn agrees_snapshot(snapshot: &[u32], item: u32, observed: bool) -> bool {
    observed == contains(snapshot, item)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (selected && !other),
))]
pub(super) fn only_selected(selected: bool, other: bool) -> bool {
    selected && !other
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!removed && same_suffix && same_prefix),
))]
pub(super) fn isolated_removal(removed: bool, same_suffix: bool, same_prefix: bool) -> bool {
    !removed && same_suffix && same_prefix
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map.held(*selected), map.held(*other)),
))]
pub(super) fn borrowed_pair<K, M: Tables<K, u32>>(map: &M, selected: &K, other: &K) -> (Option<u32>, Option<u32>) {
    let first = match map.get(selected) { Some(v) => Some(*v), None => None };
    let second = match map.get(other) { Some(v) => Some(*v), None => None };
    (first, second)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held is None,
    ensures out == Some(value),
))]
pub(super) fn fill_missing(held: Option<u32>, value: u32) -> Option<u32> {
    assert!(held.is_none());
    Some(value)
}

// The scan fixture has consecutive keys 1 through 4 and accepts keys from 3 onward.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= lo <= 4, 0 <= hi <= 4,
    ensures out == (if lo >= hi { 0int } else if lo < 3 && hi >= 3 { 3 - lo } else { hi - lo }),
))]
pub(super) fn visit_count(lo: i32, hi: i32) -> usize {
    if hi <= lo { return 0; }
    let last = if lo < 3 && hi > 3 { 3 } else { hi };
    (last - lo) as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= lo <= 4, 0 <= hi <= 4,
    ensures out == (if lo < 3 && hi >= 3 { Some((3i32, 30i32)) }
        else if lo == 3 && hi == 4 { Some((4i32, 40i32)) } else { None }),
))]
pub(super) fn threshold_hit(lo: i32, hi: i32) -> Option<(i32, i32)> {
    if hi < 3 || lo >= hi { None }
    else if lo < 3 { Some((3, 30)) }
    else { Some((4, 40)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= lo <= 4, visits@.len() <= 4,
    ensures out == (forall|i: int| 0 <= i < visits@.len() ==> #[trigger] visits@[i] == lo + i + 1),
))]
pub(super) fn consecutive_visits(lo: i32, visits: &[i32]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= lo <= 4, at <= visits@.len() <= 4,
            forall|i: int| 0 <= i < at ==> #[trigger] visits@[i] == lo + i + 1,
        decreases visits@.len() - at,
    ))]
    while at < visits.len() {
        if visits[at] != lo + at as i32 + 1 { return false; }
        at += 1;
    }
    true
}

// The timestamp fixture contains exactly the two extrema and zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if after is None { Some(i64::MIN) }
        else if after->Some_0 < 0 && through >= 0 { Some(0i64) }
        else if after->Some_0 < i64::MAX && through == i64::MAX { Some(i64::MAX) }
        else { None }),
))]
pub(super) fn first_time(after: Option<i64>, through: i64) -> Option<i64> {
    match after {
        None => Some(i64::MIN),
        Some(t) if t < 0 && through >= 0 => Some(0),
        Some(t) if t < through && through == i64::MAX => Some(i64::MAX),
        Some(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (displaced == prior && current == Some(value)),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.replacementAgrees
pub(super) fn agrees_replace(prior: Option<u32>, displaced: Option<u32>, current: Option<u32>, value: u32) -> bool {
    displaced == prior && current == Some(value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match prior {
        Some(v) => result == Err(v) && current == Some(v),
        None => result == Ok(()) && current == Some(value),
    },
))]
pub(super) fn agrees_insert(prior: Option<u32>, result: Result<(), u32>, current: Option<u32>, value: u32) -> bool {
    let expected = match prior { Some(v) => v, None => value };
    result == insert_result(prior) && current == Some(expected)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed.0 == prior && observed.1 is None),
))]
pub(super) fn agrees_take(prior: Option<u32>, observed: (Option<u32>, Option<u32>)) -> bool {
    observed.0 == prior && observed.1.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (after == before && before.0 == Some(value) && before.1 is None),
))]
pub(super) fn preserves_selected(
    before: (Option<u32>, Option<u32>), after: (Option<u32>, Option<u32>), value: u32,
) -> bool {
    before == after && after == (Some(value), None)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (current == !removing && changed == (prior != current)),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.transition
pub(super) fn agrees_membership(prior: bool, removing: bool, changed: bool, current: bool) -> bool {
    changed == membership_changes(prior, removing) && current != removing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!old(set).has(first), !old(set).has(second) && first != second),
        forall|other: T| #[trigger] final(set).has(other)
            == (old(set).has(other) || other == first || other == second),
))]
pub(super) fn enter_pair<T, S: Members<T>>(set: &mut S, first: T, second: T) -> (bool, bool) {
    let added = set.enter(first);
    (added, set.enter(second))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == old(set).has(*item),
        out.1 == (forall|other: T| other != *item ==> !#[trigger] old(set).has(other)),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) && other != *item),
))]
pub(super) fn leave_and_check_empty<T, S: Members<T> + EmptyGroup<T>>(set: &mut S, item: &T) -> (bool, bool) {
    let removed = set.leave(item);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((forall|other: T| !#[trigger] set.has(other))
            == (forall|other: T| other != *item ==> !#[trigger] old(set).has(other))) by {
            if forall|other: T| !#[trigger] set.has(other) {
                assert forall|other: T| other != *item implies !old(set).has(other) by {
                    assert(!set.has(other));
                };
            }
            if forall|other: T| other != *item ==> !#[trigger] old(set).has(other) {
                assert forall|other: T| !#[trigger] set.has(other) by {
                    if other != *item { assert(!old(set).has(other)); }
                };
            }
        };
    }
    (removed, set.is_none())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (model@.contains(item) && observed),
))]
pub(super) fn kept_sentinel(model: &[u32], item: u32, observed: bool) -> bool {
    observed && contains(model, item)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.2 == map.held(key), out.0 == (out.2 == out.1),
        match out.1 {
            None => forall|i: int| 0 <= i < entries@.len() ==> (#[trigger] entries@[i]).0 != key,
            Some(v) => exists|i: int| 0 <= i < entries@.len() && entries@[i] == (key, v)
                && (forall|j: int| 0 <= j < i ==> (#[trigger] entries@[j]).0 != key),
        },
))]
pub(super) fn check_lookup<M: Tables<u32, u32>>(
    map: &M, entries: &[(u32, u32)], key: u32,
) -> (bool, Option<u32>, Option<u32>) {
    let (actual, expected) = lookup_pair(map, entries, key);
    (actual == expected, expected, actual)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures minimum(entries@, entries@.len() as int, after, through, odd, out.1),
        out.0 == (found == out.1),
))]
pub(super) fn check_range(
    entries: &[(u32, u32)], found: Option<(u32, u32)>, after: Option<u32>, through: Option<u32>, odd: bool,
) -> (bool, Option<(u32, u32)>) {
    let best = first(entries, after, through, odd);
    (agrees_range(found, best, after, through, odd), best)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= lo <= 4, 0 <= hi <= 4,
    ensures out == (opened == (if lo < hi { 1int } else { 0int })
        && hit == (if lo < 3 && hi >= 3 { Some((3i32, 30i32)) }
            else if lo == 3 && hi == 4 { Some((4i32, 40i32)) } else { None })),
))]
pub(super) fn check_scan(lo: i32, hi: i32, opened: usize, hit: Option<(i32, i32)>) -> bool {
    opened == range_opens(lo, hi) && hit == threshold_hit(lo, hi)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= lo <= 4, 0 <= hi <= 4,
    ensures out == (visits@.len() == (if lo >= hi { 0int } else if lo < 3 && hi >= 3 { 3 - lo } else { hi - lo })
        && forall|i: int| 0 <= i < visits@.len() ==> #[trigger] visits@[i] == lo + i + 1),
))]
pub(super) fn check_visits(lo: i32, hi: i32, visits: &[i32]) -> bool {
    visits.len() == visit_count(lo, hi) && consecutive_visits(lo, visits)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (time == (if after is None { Some(i64::MIN) }
        else if after->Some_0 < 0 && through >= 0 { Some(0i64) }
        else if after->Some_0 < i64::MAX && through == i64::MAX { Some(i64::MAX) }
        else { None })),
))]
pub(super) fn check_time(time: Option<i64>, after: Option<i64>, through: i64) -> bool {
    valid_time(time, after, through) && time == first_time(after, through)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prior == displaced && map.held(key) == Some(value)),
))]
pub(super) fn check_replace<M: Tables<u32, u32>>(
    map: &M, key: u32, prior: Option<u32>, displaced: Option<u32>, value: u32,
) -> bool {
    agrees_replace(prior, displaced, read_value(map, key), value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match prior {
        Some(v) => result == Err(v) && map.held(key) == Some(v),
        None => result == Ok(()) && map.held(key) == Some(value),
    },
))]
pub(super) fn check_insert<M: Tables<u32, u32>>(
    map: &M, key: u32, prior: Option<u32>, result: Result<(), u32>, value: u32,
) -> bool {
    agrees_insert(prior, result, read_value(map, key), value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prior == old(map).held(key)), only(*old(map), *final(map), key, None::<u32>),
))]
pub(super) fn check_take<M: Rows<u32, u32>>(map: &mut M, key: u32, prior: Option<u32>) -> bool {
    agrees_take(prior, take_and_read(map, key))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == (Some(value), None::<u32>)
        && map.held(*selected) == Some(value) && map.held(*other) is None),
))]
pub(super) fn check_refusal<K, M: Tables<K, u32>>(
    map: &M, selected: &K, other: &K, before: (Option<u32>, Option<u32>), value: u32,
) -> bool {
    preserves_selected(before, borrowed_pair(map, selected, other), value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == model@.contains(probe)
        && observed == (if probe == item { !removing } else { prior@.contains(probe) })),
))]
pub(super) fn check_item(prior: &[u32], model: &[u32], probe: u32, item: u32, removing: bool, observed: bool) -> bool {
    agrees_at_item(probe, item, contains(prior, probe), removing, contains(model, probe), observed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (!old(set).has(item), false),
        out.1.0,
        out.1.1 == (forall|other: T| other != item ==> !#[trigger] old(set).has(other)),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) && other != item),
))]
pub(super) fn group_cycle<T: Copy, S: Members<T> + EmptyGroup<T>>(set: &mut S, item: T) -> ((bool, bool), (bool, bool)) {
    let entered = enter_and_check_empty(set, item);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((forall|other: T| other != item ==> !#[trigger] set.has(other))
            == (forall|other: T| other != item ==> !#[trigger] old(set).has(other))) by {
            if forall|other: T| other != item ==> !#[trigger] set.has(other) {
                assert forall|other: T| other != item implies !old(set).has(other) by {
                    assert(!set.has(other));
                };
            }
            if forall|other: T| other != item ==> !#[trigger] old(set).has(other) {
                assert forall|other: T| other != item implies !set.has(other) by {
                    assert(!old(set).has(other));
                };
            }
        };
    }
    (entered, leave_and_check_empty(set, &item))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Some(second), if probe == key { Some(second) } else { old(map).held(probe) }),
        only(*old(map), *final(map), key, Some(second)),
))]
pub(super) fn overwrite_twice<M: Edited<u32, u32>>(
    map: &mut M, key: u32, first: u32, second: u32, probe: u32,
) -> (Option<u32>, Option<u32>) {
    write_pair(map, (key, first), (key, second));
    read_pair(map, key, probe)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures minimum(entries@, entries@.len() as int, after, through, odd, out.2),
        out.1 == (match hit { Some((k, v)) => Some((*k, *v)), None => None }),
        out.0 == (out.1 == out.2),
))]
pub(super) fn check_search(
    entries: &[(u32, u32)], hit: Option<(&u32, &u32)>, after: Option<u32>, through: Option<u32>, odd: bool,
) -> (bool, Option<(u32, u32)>, Option<(u32, u32)>) {
    let found = copy_hit(hit);
    let (matches, expected) = check_range(entries, found, after, through, odd);
    (matches, found, expected)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= lo <= 4, 0 <= hi <= 4,
    ensures out == ({
        let found = match hit { Some((k, v)) => Some((*k, *v)), None => None };
        &&& opened == (if lo < hi { 1int } else { 0int })
        &&& found == (if lo < 3 && hi >= 3 { Some((3i32, 30i32)) }
            else if lo == 3 && hi == 4 { Some((4i32, 40i32)) } else { None })
        &&& visits@.len() == (if lo >= hi { 0int } else if lo < 3 && hi >= 3 { 3 - lo } else { hi - lo })
        &&& forall|i: int| 0 <= i < visits@.len() ==> #[trigger] visits@[i] == lo + i + 1
    }),
))]
pub(super) fn check_trace(lo: i32, hi: i32, opened: usize, hit: Option<(&i32, &i32)>, visits: &[i32]) -> bool {
    let found = match hit { Some((k, v)) => Some((*k, *v)), None => None };
    check_scan(lo, hi, opened, found) && check_visits(lo, hi, visits)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.1 == (match hit { Some((time, _)) => Some(*time), None => None }),
        out.0 == (out.1 == (if after is None { Some(i64::MIN) }
            else if after->Some_0 < 0 && through >= 0 { Some(0i64) }
            else if after->Some_0 < i64::MAX && through == i64::MAX { Some(i64::MAX) }
            else { None })),
))]
pub(super) fn check_timestamp(hit: Option<(&i64, &i32)>, after: Option<i64>, through: i64) -> (bool, Option<i64>) {
    let time = hit_time(hit);
    (check_time(time, after, through), time)
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn first_value(entries: Seq<(u32, u32)>, key: u32, value: Option<u32>) -> bool {
        match value {
            None => forall|i: int| 0 <= i < entries.len() ==> (#[trigger] entries[i]).0 != key,
            Some(v) => exists|i: int| 0 <= i < entries.len() && entries[i] == (key, v)
                && (forall|j: int| 0 <= j < i ==> (#[trigger] entries[j]).0 != key),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures first_value(prior@, probe, out.1), out.2 == map.held(probe),
        out.0 == (model == out.2 && out.2 == (if probe == key { written } else { out.1 })),
))]
pub(super) fn check_probe<M: Tables<u32, u32>>(
    map: &M, prior: &[(u32, u32)], probe: u32, key: u32, written: Option<u32>, model: Option<u32>,
) -> (bool, Option<u32>, Option<u32>) {
    let previous = get(prior, probe);
    let actual = read_value(map, probe);
    (agrees_at_key(probe, key, previous, written, model, actual), previous, actual)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures first_value(entries@, key, out.1),
        out.0 == (displaced == out.1 && map.held(key) == Some(value)),
))]
pub(super) fn check_displacement<M: Tables<u32, u32>>(
    map: &M, entries: &[(u32, u32)], key: u32, displaced: Option<u32>, value: u32,
) -> (bool, Option<u32>) {
    let prior = get(entries, key);
    (check_replace(map, key, prior, displaced, value), prior)
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn scheduled_write(step: u32, held: Option<u32>) -> Option<u32> {
        let op = (step + step / 24) % 6;
        if op == 1 && held is Some { held }
            else if op == 3 {
                match held {
                    None => Some(1u32),
                    Some(v) => if v == u32::MAX { None } else { Some((v + 1) as u32) },
                }
            } else if op == 4 {
                if held is Some && held->Some_0 % 2 == 0 { held } else { None }
            } else if op == 5 { None } else { Some(step) }
    }

    #[verifier::opaque]
    pub(super) open spec fn shared_before(end: nat, key: u32) -> Option<u32>
        decreases end,
    {
        if end == 0 { None } else {
            let previous = shared_before((end - 1) as nat, key);
            if ((end - 1) * 7) % 24 == key { scheduled_write((end - 1) as u32, previous) }
            else { previous }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 168,
    ensures out == scheduled_write(step, held),
))]
pub(super) fn scheduled_value(step: u32, held: Option<u32>) -> Option<u32> {
    edited_value(edit(step), held, step)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map.held(left) == expected.0 && map.held(right) == expected.1),
))]
pub(super) fn check_pair<M: Tables<u32, u32>>(
    map: &M, left: u32, right: u32, expected: (Option<u32>, Option<u32>),
) -> bool {
    read_pair(map, left, right) == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (refused && before == (Some(1u32), None::<u32>)
        && map.held(*selected) == Some(1u32) && map.held(*other) is None),
))]
pub(super) fn check_refused_insert<K, M: Tables<K, u32>>(
    map: &M, selected: &K, other: &K, before: (Option<u32>, Option<u32>), refused: bool,
) -> bool {
    refused && check_refusal(map, selected, other, before, 1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed && model@.contains(11u32)
        && before as int + (if removing { 0int } else { 1int })
            == model@.len() + (if present { 1int } else { 0int })),
))]
pub(super) fn check_set_state(before: usize, model: &[u32], present: bool, removing: bool, observed: bool) -> bool {
    kept_sentinel(model, 11, observed) && set_size(before, model.len(), present, removing)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !old(set).has(item),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) || other == item),
))]
pub(super) fn check_duplicate<T: Copy, S: Members<T>>(set: &mut S, item: T) -> bool {
    let (added, repeated) = enter_twice(set, item);
    added && !repeated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == old(set).has(*item),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) && other != *item),
))]
pub(super) fn check_removal<T, S: Members<T>>(set: &mut S, item: &T) -> bool {
    let (removed, repeated) = leave_twice(set, item);
    removed && !repeated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!old(set).has(item) && (forall|other: T| other != item ==> !#[trigger] old(set).has(other))),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) && other != item),
))]
pub(super) fn check_group<T: Copy, S: Members<T> + EmptyGroup<T>>(set: &mut S, item: T) -> bool {
    let ((added, empty), (removed, cleared)) = group_cycle(set, item);
    added && !empty && removed && cleared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures first_value(prior@, probe, out.1), first_value(current@, probe, out.2),
        out.3 == map.held(probe),
        out.0 == (out.2 == out.3 && out.3 == (if probe == key { written } else { out.1 })),
))]
pub(super) fn check_transition<M: Tables<u32, u32>>(
    map: &M, prior: &[(u32, u32)], current: &[(u32, u32)], probe: u32, key: u32, written: Option<u32>,
) -> (bool, Option<u32>, Option<u32>, Option<u32>) {
    let model = get(current, probe);
    let (matches, previous, actual) = check_probe(map, prior, probe, key, written, model);
    (matches, previous, model, actual)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (written == expected && actual == model
        && before as int + (if expected is Some { 1int } else { 0int })
            == actual as int + (if held is Some { 1int } else { 0int })),
))]
pub(super) fn check_map_state(
    before: usize, actual: usize, model: usize, held: Option<u32>, written: Option<u32>, expected: Option<u32>,
) -> bool {
    written == expected && map_size(before, actual, model, held, written)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.1 == prior@.contains(item), out.0 == (observed == !removing && changed == (out.1 != observed)),
))]
pub(super) fn check_set_edit(prior: &[u32], item: u32, removing: bool, changed: bool, observed: bool) -> (bool, bool) {
    let present = contains(prior, item);
    (agrees_membership(present, removing, changed, observed), present)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((match hit { Some((k, v)) => *k == 3 && *v == 30, None => false }) && visits@.len() == 2
        && visits@[0] == 2 && visits@[1] == 3),
))]
pub(super) fn stopped_at_three(hit: Option<(&i32, &i32)>, visits: &[i32]) -> bool {
    match hit {
        Some((key, value)) => *key == 3 && *value == 30 && visits.len() == 2 && visits[0] == 2 && visits[1] == 3,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (current.held(left) == live.0 && current.held(right) == live.1
        && snapshot.held(left) == saved.0 && snapshot.held(right) == saved.1),
))]
pub(super) fn check_fork<M: Tables<u32, u32>>(
    current: &M, snapshot: &M, left: u32, right: u32,
    live: (Option<u32>, Option<u32>), saved: (Option<u32>, Option<u32>),
) -> bool {
    check_pair(current, left, right, live) && check_pair(snapshot, left, right, saved)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key != probe && old(map).held(probe) is None),
        only(*old(map), *final(map), key, Some(second)),
))]
pub(super) fn check_overwrite<M: Edited<u32, u32>>(
    map: &mut M, key: u32, first: u32, second: u32, probe: u32,
) -> bool {
    let (written, other) = overwrite_twice(map, key, first, second, probe);
    written == Some(second) && other.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(set).has(first) && !old(set).has(second)),
        forall|other: T| #[trigger] final(set).has(other)
            == (old(set).has(other) || other == first || other == second),
))]
pub(super) fn extend_pair<T, S: Members<T>>(set: &mut S, first: T, second: T) -> bool {
    let (added, extended) = enter_pair(set, first, second);
    !added && extended
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !old(set).has(item),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) || other == item),
))]
pub(super) fn install_missing<T, S: Members<T>>(set: &mut S, item: T) -> bool {
    let (removed, installed) = leave_then_enter(set, item);
    !removed && installed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == old(set).has(item),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) && other != item),
))]
pub(super) fn remove_existing<T: Copy, S: Members<T>>(set: &mut S, item: T) -> bool {
    let (inserted, removed) = enter_then_leave(set, item);
    !inserted && removed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(set).has(*first) && (*first == *second || !old(set).has(*second))),
        forall|other: T| #[trigger] final(set).has(other)
            == (old(set).has(other) && other != *first && other != *second),
))]
pub(super) fn remove_once<T, S: Members<T>>(set: &mut S, first: &T, second: &T) -> bool {
    let (removed, again) = leave_pair(set, first, second);
    removed && !again
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!old(set).has(first) && (first == second || old(set).has(second))),
        forall|other: T| #[trigger] final(set).has(other)
            == (old(set).has(other) || other == first || other == second),
))]
pub(super) fn add_once<T, S: Members<T>>(set: &mut S, first: T, second: T) -> bool {
    let (added, again) = enter_pair(set, first, second);
    added && !again
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (*first != *second && old(set).has(*first) && old(set).has(*second)),
        forall|other: T| #[trigger] final(set).has(other)
            == (old(set).has(other) && other != *first && other != *second),
))]
pub(super) fn remove_both<T, S: Members<T>>(set: &mut S, first: &T, second: &T) -> bool {
    let (left, right) = leave_pair(set, first, second);
    left && right
}

// Enumerate the Cartesian products in the same order as the nested searches.
#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn edge_at(i: int) -> Option<u32> {
        if i == 0 { None } else if i == 1 { Some(0u32) } else if i == 2 { Some(1u32) }
        else if i == 3 { Some(7u32) } else if i == 4 { Some(12u32) }
        else if i == 5 { Some(23u32) } else { Some(40u32) }
    }

    pub(super) open spec fn instant_at(i: int) -> i64 {
        if i == 0 { i64::MIN } else if i == 1 { -1i64 } else if i == 2 { 0i64 }
        else if i == 3 { 1i64 } else { i64::MAX }
    }

    pub(super) open spec fn previous_at(i: int) -> Option<i64> {
        if i == 0 { None } else { Some(instant_at(i - 1)) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < 7,
    ensures out == edge_at(i as int),
))]
fn range_edge(i: u32) -> Option<u32> {
    match i {
        0 => None, 1 => Some(0), 2 => Some(1), 3 => Some(7),
        4 => Some(12), 5 => Some(23), _ => Some(40),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires case < 98,
    ensures out == (edge_at((case / 14) as int), edge_at(((case / 2) % 7) as int), case % 2 == 1),
))]
pub(super) fn range_case(case: u32) -> (Option<u32>, Option<u32>, bool) {
    (range_edge(case / 14), range_edge((case / 2) % 7), case % 2 != 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires case < 25,
    ensures 0 <= out.0 <= 4, 0 <= out.1 <= 4,
        out.0 == case / 5, out.1 == case % 5,
))]
pub(super) fn trace_case(case: u32) -> (i32, i32) {
    ((case / 5) as i32, (case % 5) as i32)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < 5,
    ensures out == instant_at(i as int),
))]
fn instant(i: u32) -> i64 {
    match i { 0 => i64::MIN, 1 => -1, 2 => 0, 3 => 1, _ => i64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < 6,
    ensures out == previous_at(i as int),
))]
fn previous_cut(i: u32) -> Option<i64> {
    if i == 0 { None } else { Some(instant(i - 1)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires case < 30,
    ensures out == (previous_at((case / 5) as int), instant_at((case % 5) as int)),
))]
pub(super) fn time_case(case: u32) -> (Option<i64>, i64) {
    (previous_cut(case / 5), instant(case % 5))
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(entries)@ == other_entries(old(entries)@, old(entries)@.len(), key).push((key, written)),
))]
pub(super) fn record_replace(entries: &mut Vec<(u32, u32)>, key: u32, written: u32) {
    *entries = put(entries, key, Some(written));
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(entries)@ == other_entries(old(entries)@, old(entries)@.len(), key),
))]
pub(super) fn record_remove(entries: &mut Vec<(u32, u32)>, key: u32) {
    *entries = put(entries, key, None);
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires held is Some ==> held->Some_0 < u32::MAX,
    ensures final(entries)@ == other_entries(old(entries)@, old(entries)@.len(), key).push(
        (key, match held { Some(v) => (v + 1) as u32, None => 1u32 })),
))]
pub(super) fn record_increment(entries: &mut Vec<(u32, u32)>, key: u32, held: Option<u32>) {
    record_replace(entries, key, increment(held).unwrap());
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures ({
        let kept = other_entries(old(entries)@, old(entries)@.len(), key);
        final(entries)@ == (if held is Some && held->Some_0 % 2 == 0 {
            kept.push((key, held->Some_0))
        } else { kept })
    }),
))]
pub(super) fn record_even(entries: &mut Vec<(u32, u32)>, key: u32, held: Option<u32>) {
    *entries = put(entries, key, keep_even(held));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !old(set).has(11u32),
        final(model)@ == old(model)@.push(11u32),
        forall|other: u32| #[trigger] final(set).has(other) == (old(set).has(other) || other == 11),
))]
pub(super) fn seed_sentinel<S: Members<u32>>(set: &mut S, model: &mut Vec<u32>) -> bool {
    let fresh = set.enter(11);
    model.push(11);
    fresh
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !old(set).has(*missing),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) && other != *missing),
))]
pub(super) fn check_absent_removal<T, S: Members<T>>(set: &mut S, missing: &T) -> bool {
    !set.leave(missing)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= 24,
        forall|k: u32| k < out ==> first_value(entries@, k, #[trigger] map.held(k)),
        out < 24 ==> exists|expected: Option<u32>| first_value(entries@, out, expected)
            && expected != map.held(out),
))]
pub(super) fn lookup_prefix<M: Tables<u32, u32>>(map: &M, entries: &[(u32, u32)]) -> u32 {
    let mut key = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant key <= 24,
            forall|k: u32| k < key ==> first_value(entries@, k, #[trigger] map.held(k)),
        decreases 24 - key,
    ))]
    while key < 24 {
        let (matches, _expected, _) = check_lookup(map, entries, key);
        #[cfg(verus_keep_ghost)]
        proof! { assert(first_value(entries@, key, _expected)); }
        if !matches { return key; }
        key += 1;
    }
    key
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn follows_edit(
        prior: Seq<(u32, u32)>, current: Seq<(u32, u32)>, probe: u32,
        key: u32, written: Option<u32>, actual: Option<u32>,
    ) -> bool {
        first_value(current, probe, actual)
            && (if probe == key { actual == written } else { first_value(prior, probe, actual) })
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= 24,
        forall|k: u32| k < out ==> follows_edit(prior@, current@, k, key, written, #[trigger] map.held(k)),
        out < 24 ==> exists|previous: Option<u32>, model: Option<u32>|
            first_value(prior@, out, previous) && first_value(current@, out, model)
            && (model != map.held(out) || map.held(out) != (if out == key { written } else { previous })),
))]
pub(super) fn transition_prefix<M: Tables<u32, u32>>(
    map: &M, prior: &[(u32, u32)], current: &[(u32, u32)], key: u32, written: Option<u32>,
) -> u32 {
    let mut probe = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant probe <= 24,
            forall|k: u32| k < probe ==> follows_edit(prior@, current@, k, key, written, #[trigger] map.held(k)),
        decreases 24 - probe,
    ))]
    while probe < 24 {
        let (matches, _, _, _) = check_transition(map, prior, current, probe, key, written);
        if !matches { return probe; }
        probe += 1;
    }
    probe
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 168,
    ensures out.0 == (step * 7) % 24, out.1 == (step % 16 == 0),
        first_value(entries@, out.0, out.2),
        ({
            let op = (step + step / 24) % 6;
            out.3 == if op == 1 { Edit::Insert } else if op == 3 { Edit::Increment }
                else if op == 4 { Edit::KeepEven } else if op == 5 { Edit::Remove } else { Edit::Replace }
        }),
))]
pub(super) fn plan_edit(entries: &[(u32, u32)], step: u32) -> (u32, bool, Option<u32>, Edit) {
    let (key, snapshot) = map_step(step);
    (key, snapshot, get(entries, key), edit(step))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 60,
    ensures out.1 == prior@.contains(((step * 5) % 11) as u32),
        out.0 == (observed == (step % 3 != 0) && changed == (out.1 != observed)),
))]
pub(super) fn check_membership_step(prior: &[u32], step: u32, changed: bool, observed: bool) -> (bool, bool) {
    let (item, removing, _) = set_step(step);
    check_set_edit(prior, item, removing, changed, observed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures first_value(old(entries)@, key, out.1),
        out.0 == (displaced == out.1 && map.held(key) == Some(value)),
        final(entries)@ == other_entries(old(entries)@, old(entries)@.len(), key).push((key, value)),
))]
pub(super) fn record_displacement<M: Tables<u32, u32>>(
    map: &M, entries: &mut Vec<(u32, u32)>, key: u32, displaced: Option<u32>, value: u32,
) -> (bool, Option<u32>) {
    let verdict = check_displacement(map, entries, key, displaced, value);
    record_replace(entries, key, value);
    verdict
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures final(items)@ == (if removing {
        other_items(old(items)@, old(items)@.len(), item)
    } else if old(items)@.contains(item) { old(items)@ } else { old(items)@.push(item) }),
        out == (sentinel && final(items)@.contains(11u32)
            && old(items)@.len() + (if removing { 0int } else { 1int })
                == final(items)@.len() + (if present { 1int } else { 0int })),
))]
pub(super) fn record_membership(
    items: &mut Vec<u32>, item: u32, removing: bool, present: bool, sentinel: bool,
) -> bool {
    let before = items.len();
    update_set(items, item, removing);
    check_set_state(before, items, present, removing, sentinel)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires case < 98,
    ensures minimum(entries@, entries@.len() as int, edge_at((case / 14) as int), edge_at(((case / 2) % 7) as int), case % 2 == 1, out.2),
        out.1 == (match hit { Some((k, v)) => Some((*k, *v)), None => None }),
        out.0 == (out.1 == out.2),
))]
pub(super) fn check_range_case(
    entries: &[(u32, u32)], hit: Option<(&u32, &u32)>, case: u32,
) -> (bool, Option<(u32, u32)>, Option<(u32, u32)>) {
    let (after, through, odd) = range_case(case);
    check_search(entries, hit, after, through, odd)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires case < 25,
    ensures out == ({
        let lo = case / 5;
        let hi = case % 5;
        let found = match hit { Some((k, v)) => Some((*k, *v)), None => None };
        &&& opened == (if lo < hi { 1int } else { 0int })
        &&& found == (if lo < 3 && hi >= 3 { Some((3i32, 30i32)) }
            else if lo == 3 && hi == 4 { Some((4i32, 40i32)) } else { None })
        &&& visits@.len() == (if lo >= hi { 0int } else if lo < 3 && hi >= 3 { 3 - lo } else { hi - lo })
        &&& forall|i: int| 0 <= i < visits@.len() ==> #[trigger] visits@[i] == lo + i + 1
    }),
))]
pub(super) fn check_trace_case(case: u32, opened: usize, hit: Option<(&i32, &i32)>, visits: &[i32]) -> bool {
    let (lo, hi) = trace_case(case);
    check_trace(lo, hi, opened, hit, visits)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        None => true,
        Some((t, v)) => (*t == i64::MIN && *v == 1) || (*t == 0 && *v == 2) || (*t == i64::MAX && *v == 3),
    }),
))]
pub(super) fn timestamp_payload(hit: Option<(&i64, &i32)>) -> bool {
    match hit {
        None => true,
        Some((time, value)) => matches!((*time, *value), (i64::MIN, 1) | (0, 2) | (i64::MAX, 3)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!old(set).has(*missing) && old(set).has(*selected)),
        forall|other: T| #[trigger] final(set).has(other)
            == (old(set).has(other) && other != *missing && other != *selected),
))]
pub(super) fn remove_selected<T, S: Members<T>>(set: &mut S, missing: &T, selected: &T) -> bool {
    let absent = check_absent_removal(set, missing);
    let removed = check_removal(set, selected);
    absent && removed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0, out.1,
))]
pub(super) fn fresh_group_cycle<T: Copy, S: Members<T> + EmptyGroup<T>>(item: T) -> (bool, bool) {
    let (mut group, empty) = new_group::<T, S>();
    (empty, check_group(&mut group, item))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures first_value(entries@, key, out.0),
        minimum(entries@, entries@.len() as int, after, Some(key), false, out.1),
        minimum(entries@, entries@.len() as int, after, Some(key), true, out.2),
))]
pub(super) fn lookup_and_minima(
    entries: &[(u32, u32)], key: u32, after: Option<u32>,
) -> (Option<u32>, Option<(u32, u32)>, Option<(u32, u32)>) {
    (get(entries, key), first(entries, after, Some(key), false), first(entries, after, Some(key), true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None ==> forall|k: u32| k < 24 ==> first_value(entries@, k, #[trigger] map.held(k)),
        out is Some ==> ({
            let (key, expected, actual) = out->Some_0;
            &&& key < 24
            &&& first_value(entries@, key, expected)
            &&& actual == map.held(key)
            &&& exists|v: Option<u32>| first_value(entries@, key, v) && v != actual
            &&& forall|k: u32| k < key ==> first_value(entries@, k, #[trigger] map.held(k))
        }),
))]
pub(super) fn lookup_failure<M: Tables<u32, u32>>(
    map: &M, entries: &[(u32, u32)],
) -> Option<(u32, Option<u32>, Option<u32>)> {
    let key = lookup_prefix(map, entries);
    if key == 24 { return None; }
    let (_, expected, actual) = check_lookup(map, entries, key);
    Some((key, expected, actual))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None ==> forall|k: u32| k < 24 ==>
            follows_edit(prior@, current@, k, key, written, #[trigger] map.held(k)),
        out is Some ==> ({
            let (probe, previous, model, actual) = out->Some_0;
            &&& probe < 24
            &&& first_value(prior@, probe, previous)
            &&& first_value(current@, probe, model)
            &&& actual == map.held(probe)
            &&& exists|prev: Option<u32>, next: Option<u32>|
                first_value(prior@, probe, prev) && first_value(current@, probe, next)
                && (next != actual || actual != (if probe == key { written } else { prev }))
            &&& forall|k: u32| k < probe ==> follows_edit(prior@, current@, k, key, written, #[trigger] map.held(k))
        }),
))]
pub(super) fn transition_failure<M: Tables<u32, u32>>(
    map: &M, prior: &[(u32, u32)], current: &[(u32, u32)], key: u32, written: Option<u32>,
) -> Option<(u32, Option<u32>, Option<u32>, Option<u32>)> {
    let probe = transition_prefix(map, prior, current, key, written);
    if probe == 24 { return None; }
    let (_, previous, model, actual) = check_transition(map, prior, current, probe, key, written);
    Some((probe, previous, model, actual))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.1 == (match hit { Some((t, _)) => Some(*t), None => None }),
        out.0 == (out.1 == (if after is None { Some(i64::MIN) }
            else if after->Some_0 < 0 && through >= 0 { Some(0i64) }
            else if after->Some_0 < i64::MAX && through == i64::MAX { Some(i64::MAX) }
            else { None }) && match hit {
                None => true,
                Some((t, v)) => (*t == i64::MIN && *v == 1) || (*t == 0 && *v == 2) || (*t == i64::MAX && *v == 3),
            }),
))]
pub(super) fn check_instant(hit: Option<(&i64, &i32)>, after: Option<i64>, through: i64) -> (bool, Option<i64>) {
    let (matches, time) = check_timestamp(hit, after, through);
    (matches && timestamp_payload(hit), time)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(replacement_value), only(*old(map), *final(map), key, Some(replacement_value)),
        final(entries)@ == other_entries(old(entries)@, old(entries)@.len(), key).push((key, replacement_value)),
))]
pub(super) fn replace_and_record<M: Edited<u32, u32>>(
    map: &mut M, entries: &mut Vec<(u32, u32)>, key: u32, replacement_value: u32,
) -> Option<u32> {
    let observed = write_and_read(map, key, replacement_value);
    record_replace(entries, key, replacement_value);
    observed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match held {
            Some(v) => result == Err(v) && map.held(key) == Some(v),
            None => result == Ok(()) && map.held(key) == Some(value),
        }),
        final(entries)@ == (if held is Some { old(entries)@ } else {
            other_entries(old(entries)@, old(entries)@.len(), key).push((key, value))
        }),
))]
pub(super) fn insert_and_record<M: Tables<u32, u32>>(
    map: &M, entries: &mut Vec<(u32, u32)>, key: u32, held: Option<u32>, result: Result<(), u32>, value: u32,
) -> bool {
    let matches = check_insert(map, key, held, result, value);
    record_insert(entries, key, held, value);
    matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held == old(map).held(key)), only(*old(map), *final(map), key, None::<u32>),
        final(entries)@ == other_entries(old(entries)@, old(entries)@.len(), key),
))]
pub(super) fn take_and_record<M: Rows<u32, u32>>(
    map: &mut M, entries: &mut Vec<(u32, u32)>, key: u32, held: Option<u32>,
) -> bool {
    let matches = check_take(map, key, held);
    record_remove(entries, key);
    matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures first_value(entries@, key, out.1),
        out.0 == (out.1 == expected && actual == entries@.len()
            && before as int + (if expected is Some { 1int } else { 0int })
                == actual as int + (if held is Some { 1int } else { 0int })),
))]
pub(super) fn check_written(
    entries: &[(u32, u32)], key: u32, before: usize, actual: usize, held: Option<u32>, expected: Option<u32>,
) -> (bool, Option<u32>) {
    let written = get(entries, key);
    (check_map_state(before, actual, entries.len(), held, written, expected), written)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 60,
    ensures out == (old(set).has(((step * 5) % 11) as u32) == (step % 3 == 0)),
        forall|other: u32| #[trigger] final(set).has(other)
            == (if other == (step * 5) % 11 { step % 3 != 0 } else { old(set).has(other) }),
))]
pub(super) fn apply_set_step<S: Members<u32>>(set: &mut S, step: u32) -> bool {
    let (item, removing, _) = set_step(step);
    apply_membership(set, item, removing)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 60,
    ensures out == (observed == model@.contains(probe)
        && observed == (if probe == (step * 5) % 11 { step % 3 != 0 } else { prior@.contains(probe) })),
))]
pub(super) fn check_step_probe(prior: &[u32], model: &[u32], probe: u32, step: u32, observed: bool) -> bool {
    let (item, removing, _) = set_step(step);
    check_item(prior, model, probe, item, removing, observed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first != second && !old(set).has(first) && !old(set).has(second)),
        forall|other: T| #[trigger] final(set).has(other)
            == (old(set).has(other) || other == first || other == second),
))]
pub(super) fn seed_pairs<T: Copy, S: Members<T>>(set: &mut S, first: T, second: T) -> bool {
    let fresh = check_duplicate(set, first);
    let extended = extend_pair(set, first, second);
    fresh && extended
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!old(set).has(missing) && old(set).has(retained)),
        forall|other: T| #[trigger] final(set).has(other)
            == (old(set).has(other) && other != missing && other != retained),
))]
pub(super) fn finish_pairs<T: Copy, S: Members<T>>(set: &mut S, missing: T, retained: T) -> bool {
    let added = add_once(set, missing, missing);
    let cleared = remove_both(set, &retained, &missing);
    added && cleared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures final(entries)@ == other_entries(old(entries)@, old(entries)@.len(), key),
        first_value(final(entries)@, key, out.0),
        minimum(final(entries)@, final(entries)@.len() as int, after, Some(key), true, out.1),
        minimum(final(entries)@, final(entries)@.len() as int, None, None, true, out.2),
))]
pub(super) fn erase_and_search(
    entries: &mut Vec<(u32, u32)>, key: u32, after: Option<u32>,
) -> (Option<u32>, Option<(u32, u32)>, Option<(u32, u32)>) {
    record_remove(entries, key);
    (get(entries, key), first(entries, after, Some(key), true), first(entries, None, None, true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.start == 0, out.end == 98))]
pub(super) fn range_cases() -> core::ops::Range<u32> {
    0..(7 * 7 * 2)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.start == 0, out.end == 25))]
pub(super) fn trace_cases() -> core::ops::Range<u32> {
    0..(5 * 5)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.start == 0, out.end == 30))]
pub(super) fn time_cases() -> core::ops::Range<u32> {
    0..(6 * 5)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.start == 0, out.end == 168))]
pub(super) fn shared_map_steps() -> core::ops::Range<u32> {
    0..(7 * 24)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.start == 0, out.end == 96))]
pub(super) fn standard_map_steps() -> core::ops::Range<u32> {
    0..(4 * 24)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.start == 0, out.end == 60))]
pub(super) fn set_steps() -> core::ops::Range<u32> {
    0..(6 * 10)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.start == 0, out.end == 12))]
pub(super) fn set_probes() -> core::ops::Range<u32> {
    0..(11 + 1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires selected ==> call_requires(capture, ()),
    ensures !selected ==> final(history)@ == old(history)@,
        selected ==> exists|saved: T| #[trigger] call_ensures(capture, (), saved)
            && final(history)@ == old(history)@.push(saved),
))]
pub(super) fn save_snapshot<T, F: FnOnce() -> T>(history: &mut Vec<T>, selected: bool, capture: F) {
    if selected {
        let saved = capture();
        #[cfg(verus_keep_ghost)]
        proof! { assert(call_ensures(capture, (), saved)); }
        history.push(saved);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures final(visits)@ == old(visits)@.push(*key), out == (*value >= 30),
))]
pub(super) fn trace_visit(visits: &mut Vec<i32>, key: &i32, value: &i32) -> bool {
    visits.push(*key);
    meets_threshold(value, 30)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 60,
    ensures ({
        let item = ((step * 5) % 11) as u32;
        let removing = step % 3 == 0;
        let present = old(items)@.contains(item);
        &&& final(items)@ == (if removing {
            other_items(old(items)@, old(items)@.len(), item)
        } else if present { old(items)@ } else { old(items)@.push(item) })
        &&& out == (observed == !removing && changed == (present != observed)
            && sentinel && final(items)@.contains(11u32)
            && old(items)@.len() + (if removing { 0int } else { 1int })
                == final(items)@.len() + (if present { 1int } else { 0int }))
    }),
))]
pub(super) fn record_set_step(
    items: &mut Vec<u32>, step: u32, changed: bool, observed: bool, sentinel: bool,
) -> bool {
    let (item, removing, _) = set_step(step);
    let (matches, present) = check_membership_step(items, step, changed, observed);
    let recorded = record_membership(items, item, removing, present, sentinel);
    matches && recorded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first != second && first != third && second != third
            && !old(set).has(first) && !old(set).has(second) && !old(set).has(third)),
        forall|other: T| #[trigger] final(set).has(other)
            == (old(set).has(other) || other == first || other == second || other == third),
))]
pub(super) fn seed_three<T: Copy, S: Members<T>>(set: &mut S, first: T, second: T, third: T) -> bool {
    let seeded = seed_pairs(set, first, second);
    let added = install_missing(set, third);
    seeded && added
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.1 == (true, true, false),
        forall|other: T| #[trigger] out.0.has(other) == (other == item),
))]
pub(super) fn start_group<T, S: Members<T> + EmptyGroup<T>>(item: T) -> (S, (bool, bool, bool)) {
    let (mut group, initially_empty) = new_group::<T, S>();
    let (added, still_empty) = enter_and_check_empty(&mut group, item);
    (group, (initially_empty, added, still_empty))
}

// Snapshots are taken before the edit at step zero and every stride thereafter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == step / 16 + 1),
))]
pub(super) fn map_history(step: u32, saved: usize) -> bool {
    saved == (step / 16) as usize + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == step / 10 + 1),
))]
pub(super) fn set_history(step: u32, saved: usize) -> bool {
    saved == (step / 10) as usize + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == entries@.len() && size <= 24),
))]
pub(super) fn map_cardinality(entries: &[(u32, u32)], size: usize) -> bool {
    size <= 24 && entries.len() == size
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == items@.len() && size <= 12 && items@.contains(11u32)),
))]
pub(super) fn set_cardinality(items: &[u32], size: usize) -> bool {
    size <= 12 && items.len() == size && contains(items, 11)
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn refines(first: Option<(u32, u32)>, odd: Option<(u32, u32)>) -> bool {
        match first {
            None => odd is None,
            Some(pair) => if pair.1 % 2 == 1 { odd == Some(pair) }
                else { odd is Some ==> precedes(pair, odd->Some_0) && odd->Some_0.1 % 2 == 1 },
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == refines(first, odd),
))]
pub(super) fn filter_refines(first: Option<(u32, u32)>, odd: Option<(u32, u32)>) -> bool {
    match first {
        None => odd.is_none(),
        Some(pair) if accepts_value(pair.1, true) => odd == Some(pair),
        Some(pair) => match odd {
            None => true,
            Some(hit) => accepts_value(hit.1, true) && earlier(Some(pair), hit) == pair,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        None => true,
        Some((k, v)) => *v >= 30 && visits@.len() > 0 && visits@[visits@.len() - 1] == *k,
    }),
))]
pub(super) fn hit_ends_trace(hit: Option<(&i32, &i32)>, visits: &[i32]) -> bool {
    match hit {
        None => true,
        Some((key, value)) => meets_threshold(value, 30) && !visits.is_empty() && visits[visits.len() - 1] == *key,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match previous {
        None => next is None,
        Some(t) => next is Some ==> t < next->Some_0 && next->Some_0 <= through,
    }),
))]
pub(super) fn time_advances(previous: Option<i64>, next: Option<i64>, through: i64) -> bool {
    match previous {
        None => next.is_none(),
        Some(t) => valid_time(next, Some(t), through),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match failure {
        None => false,
        Some((key, model, actual)) => key < 24 && model != actual,
    }),
))]
pub(super) fn lookup_witness(failure: Option<(u32, Option<u32>, Option<u32>)>) -> bool {
    match failure {
        None => false,
        Some((key, model, actual)) => key < 24 && actual != model,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match failure {
        None => false,
        Some((probe, prior, model, actual)) => probe < 24 &&
            (actual != model || actual != (if probe == key { written } else { prior })),
    }),
))]
pub(super) fn edit_witness(
    failure: Option<(u32, Option<u32>, Option<u32>, Option<u32>)>, key: u32, written: Option<u32>,
) -> bool {
    match failure {
        None => false,
        Some((probe, prior, model, actual)) =>
            probe < 24 && (actual != model || actual != value_after(probe, key, prior, written)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map.held(*selected) == Some(1u32) && map.held(*equal) == Some(1u32)
        && map.held(*other) is None),
))]
pub(super) fn borrowed_alias<K, M: Tables<K, u32>>(map: &M, selected: &K, equal: &K, other: &K) -> bool {
    let (left, right) = borrowed_pair(map, selected, equal);
    left == Some(1) && right == left && map.get(other).is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !old(set).has(item),
        forall|other: T| #[trigger] final(set).has(other) == (old(set).has(other) && other != item),
))]
pub(super) fn reinsert_removed<T: Copy, S: Members<T>>(set: &mut S, item: T) -> bool {
    let fresh = check_duplicate(set, item);
    let cleared = check_removal(set, &item);
    fresh && cleared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == old(group).has(item),
        forall|other: T| #[trigger] final(group).has(other) == (old(group).has(other) || other == item),
))]
pub(super) fn repeat_in_group<T, S: Members<T> + EmptyGroup<T>>(group: &mut S, item: T) -> bool {
    let (added, empty) = enter_and_check_empty(group, item);
    !added && !empty
}

// Reconstruct a snapshot from its exclusive edit count, independently of the saved list.
// Multiplication by 7 modulo 24 is its own inverse. The inverse of 5 modulo 11 is 9.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key < 24,
    ensures out < 24, (out * 7) % 24 == key, out == (key * 7) % 24,
))]
fn map_phase(key: u32) -> u32 {
    (7 * key) % 24
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires item < 11,
    ensures out < 11, (out * 5) % 11 == item, out == (item * 9) % 11,
))]
fn set_phase(item: u32) -> u32 {
    (9 * item) % 11
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn last_visit(end: int, phase: int, period: int) -> Option<u32> {
        if end <= phase { None } else {
            Some((end - 1 - (end - 1 - phase) % period) as u32)
        }
    }

    pub(super) open spec fn present_before(end: u32, item: u32) -> bool {
        item == 11 || match last_visit(end as int, (item * 9) % 11, 11) {
            None => false,
            Some(step) => step % 3 != 0,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key < 24,
    ensures out == last_visit(end as int, (key * 7) % 24, 24),
        out matches Some(step) ==> step < end && end <= step + 24 && (step * 7) % 24 == key,
))]
fn standard_value(end: u32, key: u32) -> Option<u32> {
    let phase = map_phase(key);
    if end <= phase { return None; }
    let last = end - 1;
    #[cfg(verus_keep_ghost)]
    proof! {
        let step = last - (last - phase) % 24;
        assert(step < end && end <= step + 24 && (step * 7) % 24 == key) by (nonlinear_arith)
            requires key < 24, phase == (key * 7) % 24, end > phase, last == end - 1,
                step == last - (last - phase) % 24;
    }
    Some(last - (last - phase) % 24)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires item < 11,
    ensures out == last_visit(end as int, (item * 9) % 11, 11),
        out matches Some(step) ==> step < end && end <= step + 11 && (step * 5) % 11 == item,
))]
fn last_set_edit(end: u32, item: u32) -> Option<u32> {
    let phase = set_phase(item);
    if end <= phase { return None; }
    let last = end - 1;
    #[cfg(verus_keep_ghost)]
    proof! {
        let step = last - (last - phase) % 11;
        assert(step < end && end <= step + 11 && (step * 5) % 11 == item) by (nonlinear_arith)
            requires item < 11, phase == (item * 9) % 11, end > phase, last == end - 1,
                step == last - (last - phase) % 11;
    }
    Some(last - (last - phase) % 11)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires item <= 11,
    ensures out == present_before(end, item),
))]
fn scheduled_member(end: u32, item: u32) -> bool {
    if item == 11 { return true; }
    match last_set_edit(end, item) {
        None => false,
        Some(step) => !set_removal(step),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key < 24,
    ensures out == (map.held(key) == last_visit(end as int, (key * 7) % 24, 24)),
))]
pub(super) fn standard_snapshot_key<M: Tables<u32, u32>>(map: &M, end: u32, key: u32) -> bool {
    read_value(map, key) == standard_value(end, key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires item <= 11,
    ensures out == (observed == present_before(end, item) && observed == saved@.contains(item)),
))]
pub(super) fn set_snapshot_item(saved: &[u32], end: u32, item: u32, observed: bool) -> bool {
    agrees_snapshot(saved, item, observed) && observed == scheduled_member(end, item)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 60,
    ensures out == (changed == (present_before(step, ((step * 5) % 11) as u32) == (step % 3 == 0))),
))]
pub(super) fn scheduled_change(step: u32, changed: bool) -> bool {
    let present = scheduled_member(step, set_item(step));
    changed == (present == set_removal(step))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match displaced {
        None => step < 24,
        Some(prior) => prior + 24 == step,
    }),
))]
pub(super) fn standard_displacement(step: u32, displaced: Option<u32>) -> bool {
    if step < 24 { displaced.is_none() } else { displaced == Some(step - 24) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == (if end < 24 { end } else { 24u32 })),
))]
pub(super) fn standard_size(end: u32, size: usize) -> bool {
    if end >= 24 { size == 24 } else { size == end as usize }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit { Some(_) => hit, None => after }),
))]
pub(super) fn resume_after(after: Option<i64>, hit: Option<i64>) -> Option<i64> {
    match hit { Some(time) => Some(time), None => after }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if odd { previous } else { found }),
        out.1 == (!odd || refines(previous, found)),
))]
pub(super) fn pair_searches(
    previous: Option<(u32, u32)>, found: Option<(u32, u32)>, odd: bool,
) -> (Option<(u32, u32)>, bool) {
    if odd { (previous, filter_refines(previous, found)) } else { (found, true) }
}

// Replay one key from the empty map without consulting either saved collection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires end <= 168, key < 24,
    ensures out == shared_before(end as nat, key),
))]
fn shared_value(end: u32, key: u32) -> Option<u32> {
    let mut held = None;
    let mut step = 0u32;
    #[cfg(verus_keep_ghost)]
    proof! { assert(shared_before(0, key) == None) by { reveal(shared_before); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            step <= end,
            end <= 168,
            held == shared_before(step as nat, key),
        decreases end - step,
    ))]
    while step < end {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(shared_before((step + 1) as nat, key)
                == (if (step * 7) % 24 == key { scheduled_write(step, held) } else { held })) by { reveal(shared_before); }
        }
        if map_key(step) == key {
            held = scheduled_value(step, held);
        }
        step += 1;
    }
    held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires end <= 168, key < 24,
    ensures out == (map.held(key) == shared_before(end as nat, key)),
))]
pub(super) fn shared_snapshot_key<M: Tables<u32, u32>>(map: &M, end: u32, key: u32) -> bool {
    read_value(map, key) == shared_value(end, key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.start == 0, out.end == 24))]
pub(super) fn map_probes() -> core::ops::Range<u32> {
    0..24
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 11,
    ensures out == index * 16, out < 168,
))]
pub(super) fn map_snapshot_end(index: usize) -> u32 {
    index as u32 * 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 6,
    ensures out == index * 10, out < 60,
))]
pub(super) fn set_snapshot_end(index: usize) -> u32 {
    index as u32 * 10
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if end == 0 { saved == 0 } else { saved == (end - 1) / 16 + 1 }),
))]
pub(super) fn complete_map_history(end: u32, saved: usize) -> bool {
    if end == 0 { saved == 0 } else { map_history(end - 1, saved) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if end == 0 { saved == 0 } else { saved == (end - 1) / 10 + 1 }),
))]
pub(super) fn complete_set_history(end: u32, saved: usize) -> bool {
    if end == 0 { saved == 0 } else { set_history(end - 1, saved) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if !changed { before == after } else if removing { before == after + 1 }
        else { after == before + 1 }),
))]
pub(super) fn set_delta(before: usize, after: usize, removing: bool, changed: bool) -> bool {
    if changed { set_size(before, after, removing, removing) } else { before == after }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next == match previous {
        None => None,
        Some(t) => if t < 0 && through >= 0 { Some(0i64) }
            else if t < i64::MAX && through == i64::MAX { Some(i64::MAX) }
            else { None },
    }),
))]
pub(super) fn next_time(previous: Option<i64>, next: Option<i64>, through: i64) -> bool {
    let expected = match previous {
        None => None,
        Some(t) => first_time(Some(t), through),
    };
    next == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hit is Some || (if lo >= hi { visits@.len() == 0 }
        else { visits@.len() > 0 && visits@[visits@.len() - 1] == hi })),
))]
pub(super) fn miss_exhausts_range(lo: i32, hi: i32, hit: Option<(&i32, &i32)>, visits: &[i32]) -> bool {
    if hit.is_some() { return true; }
    if lo >= hi { visits.is_empty() } else { !visits.is_empty() && visits[visits.len() - 1] == hi }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match found { None => true, Some((k, v)) => map.held(k) == Some(v) }),
))]
pub(super) fn hit_agrees_with_lookup<M: Tables<u32, u32>>(map: &M, found: Option<(u32, u32)>) -> bool {
    match found { None => true, Some((key, value)) => read_value(map, key) == Some(value) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!removed && !sibling && retained && !absent),
))]
pub(super) fn remaining_pair(removed: bool, sibling: bool, retained: bool, absent: bool) -> bool {
    !removed && !sibling && only_selected(retained, absent)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key < 24 && expected != reported && map.held(key) == reported),
))]
pub(super) fn replay_lookup<M: Tables<u32, u32>>(
    map: &M, key: u32, expected: Option<u32>, reported: Option<u32>,
) -> bool {
    lookup_witness(Some((key, expected, reported))) && read_value(map, key) == reported
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match found {
        None => true,
        Some(pair) => eligible(pair, after, through, odd) && map.held(pair.0) == Some(pair.1),
    }),
))]
pub(super) fn range_hit<M: Tables<u32, u32>>(
    map: &M, found: Option<(u32, u32)>, after: Option<u32>, through: Option<u32>, odd: bool,
) -> bool {
    valid_hit(found, after, through, odd) && hit_agrees_with_lookup(map, found)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (lookup_value, minimum_odd) {
        (Some(v), Some(pair)) => pair.0 == key && pair.1 < v && pair.1 % 2 == 1,
        _ => false,
    }),
))]
pub(super) fn smaller_duplicate(key: u32, lookup_value: Option<u32>, minimum_odd: Option<(u32, u32)>) -> bool {
    match (lookup_value, minimum_odd) {
        (Some(first), Some((k, v))) => k == key && v < first && passes_filter(v, true),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if lo >= hi { opened == 0 && visits@.len() == 0 }
        else { opened == 1 && visits@.len() > 0 && visits@[0] == lo + 1 }),
))]
pub(super) fn trace_start(lo: i32, hi: i32, opened: usize, visits: &[i32]) -> bool {
    if lo >= hi {
        opened == 0 && visits.is_empty()
    } else {
        opened == 1 && !visits.is_empty() && visits[0] == lo + 1
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 11, key < 24,
    ensures out == (map.held(key) == shared_before((index * 16) as nat, key)),
))]
pub(super) fn shared_history_key<M: Tables<u32, u32>>(map: &M, index: usize, key: u32) -> bool {
    shared_snapshot_key(map, map_snapshot_end(index), key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 6, key < 24,
    ensures out == (map.held(key) == last_visit(index * 16, (key * 7) % 24, 24)),
))]
pub(super) fn standard_history_key<M: Tables<u32, u32>>(map: &M, index: usize, key: u32) -> bool {
    standard_snapshot_key(map, map_snapshot_end(index), key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match first {
        None => next is None,
        Some(t) => (after is Some ==> after->Some_0 < t) && t <= through
            && (next is Some ==> t < next->Some_0 && next->Some_0 <= through),
    }),
))]
pub(super) fn time_window(after: Option<i64>, first: Option<i64>, next: Option<i64>, through: i64) -> bool {
    valid_time(first, after, through) && time_advances(first, next, through)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 96,
    ensures out == (if step < 24 { displaced is None && size == step + 1 }
        else { displaced is Some && displaced->Some_0 + 24 == step && size == 24 }),
))]
pub(super) fn standard_write(step: u32, displaced: Option<u32>, size: usize) -> bool {
    standard_displacement(step, displaced) && standard_size(step + 1, size)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (refused && before == (Some(1u32), None::<u32>)
        && map.held(*selected) == Some(1u32) && map.held(*equal) == Some(1u32)
        && map.held(*other) is None),
))]
pub(super) fn refused_alias<K, M: Tables<K, u32>>(
    map: &M, selected: &K, equal: &K, other: &K, before: (Option<u32>, Option<u32>), refused: bool,
) -> bool {
    borrowed_alias(map, selected, equal, other) && check_refused_insert(map, selected, other, before, refused)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 60,
    ensures out == (changed == (present_before(step, ((step * 5) % 11) as u32) == (step % 3 == 0))
        && (if !changed { before == after } else if step % 3 == 0 { before == after + 1 }
            else { after == before + 1 })),
))]
pub(super) fn set_write(step: u32, before: usize, after: usize, changed: bool) -> bool {
    scheduled_change(step, changed) && set_delta(before, after, set_removal(step), changed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 6, item <= 11,
    ensures out == (observed == present_before((index * 10) as u32, item) && observed == saved@.contains(item)),
))]
pub(super) fn set_history_item(saved: &[u32], index: usize, item: u32, observed: bool) -> bool {
    set_snapshot_item(saved, set_snapshot_end(index), item, observed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (states.0 && states.1 && !states.2 && present),
))]
pub(super) fn first_group_member(states: (bool, bool, bool), present: bool) -> bool {
    let (empty, added, still_empty) = states;
    empty && added && !still_empty && present
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!removed && same_suffix && same_prefix && !unseeded),
))]
pub(super) fn pair_after_removal(removed: bool, same_suffix: bool, same_prefix: bool, unseeded: bool) -> bool {
    isolated_removal(removed, same_suffix, same_prefix) && !unseeded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures first_value(entries@, key, out.1),
        out.0 == (key < 24 && expected == out.1 && reported != expected && map.held(key) == reported),
))]
pub(super) fn replay_table<M: Tables<u32, u32>>(
    map: &M, entries: &[(u32, u32)], key: u32, expected: Option<u32>, reported: Option<u32>,
) -> (bool, Option<u32>) {
    let model = get(entries, key);
    (model == expected && replay_lookup(map, key, expected, reported), model)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires case < 98,
    ensures out.0 == (if case % 2 == 1 { previous } else { found }),
        out.1 == ((case % 2 == 1 ==> refines(previous, found)) && match found {
            None => true,
            Some(pair) => eligible(pair, edge_at((case / 14) as int), edge_at(((case / 2) % 7) as int), case % 2 == 1)
                && map.held(pair.0) == Some(pair.1),
        }),
))]
pub(super) fn range_observation<M: Tables<u32, u32>>(
    map: &M, case: u32, previous: Option<(u32, u32)>, found: Option<(u32, u32)>,
) -> (Option<(u32, u32)>, bool) {
    let (after, through, odd) = range_case(case);
    let (baseline, refined) = pair_searches(previous, found, odd);
    (baseline, refined && range_hit(map, found, after, through, odd))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (value, least, odd) {
        (Some(v), Some(a), Some(b)) => b.0 == key && b.1 < v && b.1 % 2 == 1
            && a.0 < key && refines(least, odd),
        _ => false,
    }),
))]
pub(super) fn duplicate_minima(
    key: u32, value: Option<u32>, least: Option<(u32, u32)>, odd: Option<(u32, u32)>,
) -> bool {
    match least {
        Some((first, _)) => first < key && smaller_duplicate(key, value, odd) && filter_refines(least, odd),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        Some((k, v)) => lo < *k && *k <= hi && *v >= 30 && visits@.len() > 0
            && visits@[visits@.len() - 1] == *k,
        None => if lo >= hi { visits@.len() == 0 }
            else { visits@.len() > 0 && visits@[visits@.len() - 1] == hi },
    }),
))]
pub(super) fn trace_end(lo: i32, hi: i32, hit: Option<(&i32, &i32)>, visits: &[i32]) -> bool {
    match hit {
        Some((key, _)) => lo < *key && *key <= hi && hit_ends_trace(hit, visits),
        None => miss_exhausts_range(lo, hi, hit, visits),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 168,
    ensures out == (key == (step * 7) % 24 && prior == shared_before(step as nat, key)
        && map.held(key) == shared_before((step + 1) as nat, key)),
))]
pub(super) fn shared_edit<M: Tables<u32, u32>>(map: &M, step: u32, key: u32, prior: Option<u32>) -> bool {
    key == map_key(step) && prior == shared_value(step, key) && shared_snapshot_key(map, step + 1, key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match failure {
        None => false,
        Some((probe, prior, model, actual)) => probe < 24 && map.held(probe) == actual
            && (actual != model || actual != (if probe == key { written } else { prior })),
    }),
))]
pub(super) fn replay_edit<M: Tables<u32, u32>>(
    map: &M, failure: Option<(u32, Option<u32>, Option<u32>, Option<u32>)>, key: u32, written: Option<u32>,
) -> bool {
    match failure {
        None => false,
        Some((probe, _, _, actual)) => edit_witness(failure, key, written) && read_value(map, probe) == actual,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == (if after is None { Some(i64::MIN) }
            else if after->Some_0 < 0 && through >= 0 { Some(0i64) }
            else if after->Some_0 < i64::MAX && through == i64::MAX { Some(i64::MAX) }
            else { None })
        && next == (match first {
            None => None,
            Some(t) => if t < 0 && through >= 0 { Some(0i64) }
                else if t < i64::MAX && through == i64::MAX { Some(i64::MAX) }
                else { None },
        })),
))]
pub(super) fn consecutive_times(after: Option<i64>, first: Option<i64>, next: Option<i64>, through: i64) -> bool {
    check_time(first, after, through) && next_time(first, next, through)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 96,
    ensures out == (key == (step * 7) % 24 && map.held(key) == Some(step)
        && (if step < 24 { displaced is None && size == step + 1 }
            else { displaced is Some && displaced->Some_0 + 24 == step && size == 24 })),
))]
pub(super) fn standard_edit<M: Tables<u32, u32>>(
    map: &M, step: u32, key: u32, displaced: Option<u32>, size: usize,
) -> bool {
    key == map_key(step) && standard_write(step, displaced, size) && read_value(map, key) == Some(step)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.1 == (map.held(*selected), map.held(*other)),
        out.0 == (out.1 == (Some(1u32), None::<u32>) && map.held(*equal) == Some(1u32)),
))]
pub(super) fn alias_snapshot<K, M: Tables<K, u32>>(
    map: &M, selected: &K, equal: &K, other: &K,
) -> (bool, (Option<u32>, Option<u32>)) {
    let snapshot = borrowed_pair(map, selected, other);
    (borrowed_alias(map, selected, equal, other), snapshot)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 60, probe <= 11,
    ensures out == (observed == present_before((step + 1) as u32, probe)
        && observed == model@.contains(probe)
        && observed == (if probe == (step * 5) % 11 { step % 3 != 0 } else { prior@.contains(probe) })),
))]
pub(super) fn scheduled_probe(prior: &[u32], model: &[u32], probe: u32, step: u32, observed: bool) -> bool {
    check_step_probe(prior, model, probe, step, observed) && scheduled_member(step + 1, probe) == observed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!selected && !other),
))]
pub(super) fn cleared_selection(selected: bool, other: bool) -> bool {
    !selected && !other
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (repeated && present && !empty),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.repeated
pub(super) fn repeated_member(repeated: bool, present: bool, empty: bool) -> bool {
    repeated && present && !empty
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn map_slot(entries: Seq<(u32, u32)>, at: int) -> bool {
        entries[at].0 < 24 && forall|i: int| 0 <= i < at ==> (#[trigger] entries[i]).0 != entries[at].0
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < entries@.len(),
    ensures out == map_slot(entries@, at as int),
))]
fn fresh_map_key(entries: &[(u32, u32)], at: usize) -> bool {
    let key = entries[at].0;
    if key >= 24 { return false; }
    let mut prior = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant prior <= at, at < entries@.len(), key == entries@[at as int].0, key < 24,
            forall|i: int| 0 <= i < prior ==> (#[trigger] entries@[i]).0 != key,
        decreases at - prior,
    ))]
    while prior < at {
        if entries[prior].0 == key { return false; }
        prior += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None ==> forall|i: int| 0 <= i < entries@.len() ==> #[trigger] map_slot(entries@, i),
        out matches Some(at) ==> at < entries@.len() && !map_slot(entries@, at as int)
            && (forall|i: int| 0 <= i < at ==> #[trigger] map_slot(entries@, i)),
))]
pub(super) fn invalid_map_slot(entries: &[(u32, u32)]) -> Option<usize> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= entries@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] map_slot(entries@, i),
        decreases entries@.len() - at,
    ))]
    while at < entries.len() {
        if !fresh_map_key(entries, at) { return Some(at); }
        at += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == entries@.len() && size <= 24
        && (forall|i: int| 0 <= i < entries@.len() ==> #[trigger] map_slot(entries@, i))),
))]
pub(super) fn map_model(entries: &[(u32, u32)], size: usize) -> bool {
    map_cardinality(entries, size) && invalid_map_slot(entries).is_none()
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn set_slot(items: Seq<u32>, at: int) -> bool {
        items[at] < 12 && forall|i: int| 0 <= i < at ==> (#[trigger] items[i]) != items[at]
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < items@.len(),
    ensures out == set_slot(items@, at as int),
))]
fn fresh_set_item(items: &[u32], at: usize) -> bool {
    let item = items[at];
    if item >= 12 { return false; }
    let mut prior = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant prior <= at, at < items@.len(), item == items@[at as int], item < 12,
            forall|i: int| 0 <= i < prior ==> (#[trigger] items@[i]) != item,
        decreases at - prior,
    ))]
    while prior < at {
        if items[prior] == item { return false; }
        prior += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None ==> forall|i: int| 0 <= i < items@.len() ==> #[trigger] set_slot(items@, i),
        out matches Some(at) ==> at < items@.len() && !set_slot(items@, at as int)
            && (forall|i: int| 0 <= i < at ==> #[trigger] set_slot(items@, i)),
))]
pub(super) fn invalid_set_slot(items: &[u32]) -> Option<usize> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= items@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] set_slot(items@, i),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        if !fresh_set_item(items, at) { return Some(at); }
        at += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == items@.len() && size <= 12 && items@.contains(11u32)
        && (forall|i: int| 0 <= i < items@.len() ==> #[trigger] set_slot(items@, i))),
))]
pub(super) fn set_model(items: &[u32], size: usize) -> bool {
    set_cardinality(items, size) && invalid_set_slot(items).is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 11,
    ensures out is None ==> forall|k: u32| k < 24 ==> #[trigger] map.held(k) == shared_before((index * 16) as nat, k),
        out matches Some(key) ==> key < 24 && map.held(key) != shared_before((index * 16) as nat, key)
            && (forall|k: u32| k < key ==> #[trigger] map.held(k) == shared_before((index * 16) as nat, k)),
))]
pub(super) fn shared_history_failure<M: Tables<u32, u32>>(map: &M, index: usize) -> Option<u32> {
    let probes = map_probes();
    let mut key = probes.start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant index < 11, key <= probes.end, probes.end == 24,
            forall|k: u32| k < key ==> #[trigger] map.held(k) == shared_before((index * 16) as nat, k),
        decreases 24 - key,
    ))]
    while key < probes.end {
        if !shared_history_key(map, index, key) { return Some(key); }
        key += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 6,
    ensures out is None ==> forall|k: u32| k < 24 ==> #[trigger] map.held(k) == last_visit(index * 16, (k * 7) % 24, 24),
        out matches Some(key) ==> key < 24 && map.held(key) != last_visit(index * 16, (key * 7) % 24, 24)
            && (forall|k: u32| k < key ==> #[trigger] map.held(k) == last_visit(index * 16, (k * 7) % 24, 24)),
))]
pub(super) fn standard_history_failure<M: Tables<u32, u32>>(map: &M, index: usize) -> Option<u32> {
    let probes = map_probes();
    let mut key = probes.start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant index < 6, key <= probes.end, probes.end == 24,
            forall|k: u32| k < key ==> #[trigger] map.held(k) == last_visit(index * 16, (k * 7) % 24, 24),
        decreases 24 - key,
    ))]
    while key < probes.end {
        if !standard_history_key(map, index, key) { return Some(key); }
        key += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 1 && selected && !other),
))]
pub(super) fn borrowed_singleton(size: usize, selected: bool, other: bool) -> bool {
    size == 1 && only_selected(selected, other)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 0 && !selected && !other),
))]
pub(super) fn borrowed_empty(size: usize, selected: bool, other: bool) -> bool {
    size == 0 && cleared_selection(selected, other)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 2 && !removed && sibling && retained && !absent),
))]
pub(super) fn borrowed_pair_fork(size: usize, removed: bool, sibling: bool, retained: bool, absent: bool) -> bool {
    size == 2 && pair_after_removal(removed, sibling, retained, absent)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 1 && !removed && !sibling && retained && !absent),
))]
pub(super) fn borrowed_last_pair(size: usize, removed: bool, sibling: bool, retained: bool, absent: bool) -> bool {
    size == 1 && remaining_pair(removed, sibling, retained, absent)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == model@.contains(entry),
))]
fn contains_entry(model: &[(u32, u32)], entry: (u32, u32)) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= model@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] model@[j] != entry,
        decreases model@.len() - i,
    ))]
    while i < model.len() {
        if model[i] == entry { return true; }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (front == expected && back == expected),
))]
fn walk_lengths(expected: usize, front: usize, back: usize) -> bool {
    front == expected && front == back
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn ordered_map_slot(front: Seq<(u32, u32)>, model: Seq<(u32, u32)>, i: int) -> bool {
        (i == 0 || front[i - 1].0 < front[i].0) && model.contains(front[i])
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < front@.len(),
    ensures out == ordered_map_slot(front@, model@, i as int),
))]
fn ordered_map_at(front: &[(u32, u32)], model: &[(u32, u32)], i: usize) -> bool {
    (i == 0 || front[i - 1].0 < front[i].0) && contains_entry(model, front[i])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None ==> forall|j: int| 0 <= j < front@.len() ==> #[trigger] ordered_map_slot(front@, model@, j),
        out matches Some(i) ==> i < front@.len() && !ordered_map_slot(front@, model@, i as int)
            && (forall|j: int| 0 <= j < i ==> #[trigger] ordered_map_slot(front@, model@, j)),
))]
fn ordered_map_failure(front: &[(u32, u32)], model: &[(u32, u32)]) -> Option<usize> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= front@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] ordered_map_slot(front@, model@, j),
        decreases front@.len() - i,
    ))]
    while i < front.len() {
        if !ordered_map_at(front, model, i) { return Some(i); }
        i += 1;
    }
    None
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn reverse_map_slot(front: Seq<(u32, u32)>, back: Seq<(u32, u32)>, i: int) -> bool {
        front[i] == back[back.len() - 1 - i]
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires front@.len() == back@.len(), i < front@.len(),
    ensures out == reverse_map_slot(front@, back@, i as int),
))]
fn reverse_map_at(front: &[(u32, u32)], back: &[(u32, u32)], i: usize) -> bool {
    front[i] == back[back.len() - 1 - i]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires front@.len() == back@.len(),
    ensures out is None ==> forall|j: int| 0 <= j < front@.len() ==> #[trigger] reverse_map_slot(front@, back@, j),
        out matches Some(i) ==> i < front@.len() && !reverse_map_slot(front@, back@, i as int)
            && (forall|j: int| 0 <= j < i ==> #[trigger] reverse_map_slot(front@, back@, j)),
))]
fn reverse_map_failure(front: &[(u32, u32)], back: &[(u32, u32)]) -> Option<usize> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant front@.len() == back@.len(), i <= front@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] reverse_map_slot(front@, back@, j),
        decreases front@.len() - i,
    ))]
    while i < front.len() {
        if !reverse_map_at(front, back, i) { return Some(i); }
        i += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (front@.len() == model@.len() && back@.len() == model@.len()
        && (forall|j: int| 0 <= j < front@.len() ==> #[trigger] ordered_map_slot(front@, model@, j))
        && (forall|j: int| 0 <= j < front@.len() ==> #[trigger] reverse_map_slot(front@, back@, j))),
))]
pub(super) fn map_walk(model: &[(u32, u32)], front: &[(u32, u32)], back: &[(u32, u32)]) -> bool {
    walk_lengths(model.len(), front.len(), back.len())
        && ordered_map_failure(front, model).is_none()
        && reverse_map_failure(front, back).is_none()
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn ordered_set_slot(front: Seq<u32>, model: Seq<u32>, i: int) -> bool {
        (i == 0 || front[i - 1] < front[i]) && model.contains(front[i])
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < front@.len(),
    ensures out == ordered_set_slot(front@, model@, i as int),
))]
fn ordered_set_at(front: &[u32], model: &[u32], i: usize) -> bool {
    (i == 0 || front[i - 1] < front[i]) && contains(model, front[i])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None ==> forall|j: int| 0 <= j < front@.len() ==> #[trigger] ordered_set_slot(front@, model@, j),
        out matches Some(i) ==> i < front@.len() && !ordered_set_slot(front@, model@, i as int)
            && (forall|j: int| 0 <= j < i ==> #[trigger] ordered_set_slot(front@, model@, j)),
))]
fn ordered_set_failure(front: &[u32], model: &[u32]) -> Option<usize> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= front@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] ordered_set_slot(front@, model@, j),
        decreases front@.len() - i,
    ))]
    while i < front.len() {
        if !ordered_set_at(front, model, i) { return Some(i); }
        i += 1;
    }
    None
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn reverse_set_slot(front: Seq<u32>, back: Seq<u32>, i: int) -> bool {
        front[i] == back[back.len() - 1 - i]
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires front@.len() == back@.len(), i < front@.len(),
    ensures out == reverse_set_slot(front@, back@, i as int),
))]
fn reverse_set_at(front: &[u32], back: &[u32], i: usize) -> bool {
    front[i] == back[back.len() - 1 - i]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires front@.len() == back@.len(),
    ensures out is None ==> forall|j: int| 0 <= j < front@.len() ==> #[trigger] reverse_set_slot(front@, back@, j),
        out matches Some(i) ==> i < front@.len() && !reverse_set_slot(front@, back@, i as int)
            && (forall|j: int| 0 <= j < i ==> #[trigger] reverse_set_slot(front@, back@, j)),
))]
fn reverse_set_failure(front: &[u32], back: &[u32]) -> Option<usize> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant front@.len() == back@.len(), i <= front@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] reverse_set_slot(front@, back@, j),
        decreases front@.len() - i,
    ))]
    while i < front.len() {
        if !reverse_set_at(front, back, i) { return Some(i); }
        i += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (front@.len() == model@.len() && back@.len() == model@.len()
        && (forall|j: int| 0 <= j < front@.len() ==> #[trigger] ordered_set_slot(front@, model@, j))
        && (forall|j: int| 0 <= j < front@.len() ==> #[trigger] reverse_set_slot(front@, back@, j))),
))]
pub(super) fn set_walk(model: &[u32], front: &[u32], back: &[u32]) -> bool {
    walk_lengths(model.len(), front.len(), back.len())
        && ordered_set_failure(front, model).is_none()
        && reverse_set_failure(front, back).is_none()
}

// Probe the first excluded key and the far end of the key space.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map.held(24u32) is None && map.held(u32::MAX) is None),
))]
pub(super) fn outside_map<M: Tables<u32, u32>>(map: &M) -> bool {
    read_value(map, 24).is_none() && read_value(map, u32::MAX).is_none()
}

// A map has only one value per key, unlike the duplicate-bearing list fixture.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!odd_only || match (first, filtered) {
        (None, _) => filtered is None,
        (Some(a), _) => if a.1 % 2 == 1 { filtered == first }
            else { filtered is Some ==> a.0 < filtered->Some_0.0 && filtered->Some_0.1 % 2 == 1 },
    }),
))]
pub(super) fn filtered_map_hit(
    odd_only: bool, first: Option<(u32, u32)>, filtered: Option<(u32, u32)>,
) -> bool {
    if !odd_only { return true; }
    match (first, filtered) {
        (None, hit) => hit.is_none(),
        (Some((_, value)), _) if value % 2 == 1 => first == filtered,
        (Some((key, _)), Some((next, value))) => key < next && value % 2 == 1,
        (Some(_), None) => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before != after && old_min is Some && old_min == new_min),
))]
pub(super) fn reordered_duplicates(
    before: Option<u32>, after: Option<u32>, old_min: Option<(u32, u32)>, new_min: Option<(u32, u32)>,
) -> bool {
    before != after && old_min.is_some() && old_min == new_min
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (1 <= key <= 4 && value == 10 * key),
))]
pub(super) fn trace_payload(key: i32, value: i32) -> bool {
    key >= 1 && key <= 4 && value == key * 10
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 168,
    ensures out == (key == (step * 7) % 24 && prior == shared_before(step as nat, key)
        && map.held(key) == prior),
))]
pub(super) fn shared_before_edit<M: Tables<u32, u32>>(map: &M, step: u32, key: u32, prior: Option<u32>) -> bool {
    key == map_key(step) && prior == shared_value(step, key) && read_value(map, key) == prior
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 96,
    ensures out == (key == (step * 7) % 24 && map.held(key) == last_visit(step as int, (key * 7) % 24, 24)),
))]
pub(super) fn standard_before_edit<M: Tables<u32, u32>>(map: &M, step: u32, key: u32) -> bool {
    key == map_key(step) && standard_snapshot_key(map, step, key)
}

// Only the unbounded start and inclusive maximum can yield all three instants.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (third == (if after is None && through == i64::MAX { Some(i64::MAX) } else { None })
        && fourth is None),
))]
pub(super) fn time_tail(after: Option<i64>, through: i64, third: Option<i64>, fourth: Option<i64>) -> bool {
    let full = after.is_none() && through == i64::MAX;
    fourth.is_none() && third == (if full { Some(i64::MAX) } else { None })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match result { Ok(_) => false, Err(v) => held == Some(v) }),
))]
pub(super) fn alias_refusal(held: Option<u32>, result: Result<(), u32>) -> bool {
    match result { Ok(()) => false, Err(value) => held == Some(value) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 60,
    ensures out == (item == (step * 5) % 11 && observed == present_before(step, item)
        && observed == prior@.contains(item)),
))]
pub(super) fn set_before_edit(prior: &[u32], step: u32, item: u32, observed: bool) -> bool {
    item == set_item(step) && set_snapshot_item(prior, step, item, observed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (sentinel && !past_end && !maximum),
))]
pub(super) fn set_boundary(sentinel: bool, past_end: bool, maximum: bool) -> bool {
    sentinel && !past_end && !maximum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 0 && !first && !sibling && !retained && !last),
))]
pub(super) fn cleared_pairs(size: usize, first: bool, sibling: bool, retained: bool, last: bool) -> bool {
    size == 0 && cleared_selection(first, sibling) && cleared_selection(retained, last)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed && !present && empty),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.lastRemoval
pub(super) fn last_member_removed(removed: bool, present: bool, empty: bool) -> bool {
    removed && !present && empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (turn % 2 == 1),
))]
pub(super) fn from_back(turn: usize) -> bool {
    turn % 2 != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires turn < len,
    ensures out == (if turn % 2 == 0 { (turn / 2) as int } else { len - 1 - turn / 2 }), out < len,
))]
pub(super) fn walk_index(len: usize, turn: usize) -> usize {
    if from_back(turn) { len - 1 - turn / 2 } else { turn / 2 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires turn < front@.len(),
    ensures out == (Some(front@[if turn % 2 == 0 { (turn / 2) as int } else { front@.len() - 1 - turn / 2 }]) == observed),
))]
pub(super) fn map_turn(front: &[(u32, u32)], turn: usize, observed: Option<(u32, u32)>) -> bool {
    observed == Some(front[walk_index(front.len(), turn)])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires turn < front@.len(),
    ensures out == (Some(front@[if turn % 2 == 0 { (turn / 2) as int } else { front@.len() - 1 - turn / 2 }]) == observed),
))]
pub(super) fn set_turn(front: &[u32], turn: usize, observed: Option<u32>) -> bool {
    observed == Some(front[walk_index(front.len(), turn)])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((if through is Some && through->Some_0 < pivot { through } else { Some(pivot) },
        if after is Some && after->Some_0 > pivot { after } else { Some(pivot) })),
))]
pub(super) fn split_range(after: Option<u32>, through: Option<u32>, pivot: u32) -> (Option<u32>, Option<u32>) {
    let end = match through { Some(hi) if hi < pivot => through, _ => Some(pivot) };
    let start = match after { Some(lo) if lo > pivot => after, _ => Some(pivot) };
    (end, start)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (whole == (if left is Some { left } else { right })),
))]
pub(super) fn joined_hit(
    whole: Option<(u32, u32)>, left: Option<(u32, u32)>, right: Option<(u32, u32)>,
) -> bool {
    whole == match left { Some(_) => left, None => right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (remaining == 2 && lookup is None && bounded is None && first == Some((1u32, 3u32))),
))]
pub(super) fn erased_duplicates(
    remaining: usize, lookup: Option<u32>, bounded: Option<(u32, u32)>, first: Option<(u32, u32)>,
) -> bool {
    remaining == 2 && lookup.is_none() && bounded.is_none() && first == Some((1, 3))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (visits@.len() == 0 || visits@[visits@.len() - 1] < 3),
))]
pub(super) fn can_visit(visits: &[i32]) -> bool {
    visits.is_empty() || visits[visits.len() - 1] < 3
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hits == (if after is None { 1int } else { 0int })
        + (if (after is None || after->Some_0 < 0) && through >= 0 { 1int } else { 0int })
        + (if after != Some(i64::MAX) && through == i64::MAX { 1int } else { 0int })),
))]
pub(super) fn time_coverage(after: Option<i64>, through: i64, hits: usize) -> bool {
    let minimum = if after.is_none() { 1usize } else { 0usize };
    let zero = (match after { None => true, Some(t) => t < 0 }) && through >= 0;
    let maximum = after != Some(i64::MAX) && through == i64::MAX;
    hits == minimum + (if zero { 1 } else { 0 }) + (if maximum { 1 } else { 0 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if selected { after == before + 1 } else { after == before }),
))]
pub(super) fn snapshot_slot(selected: bool, before: usize, after: usize) -> bool {
    if selected { after > before && after - before == 1 } else { after == before }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (refused && before == 1 && after == before),
))]
pub(super) fn alias_size(before: usize, after: usize, refused: bool) -> bool {
    refused && before == 1 && before == after
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 3 && first && sibling && retained && !missing),
))]
pub(super) fn seeded_pairs(size: usize, first: bool, sibling: bool, retained: bool, missing: bool) -> bool {
    size == 3 && first && sibling && retained && !missing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (front is None && back is None),
))]
pub(super) fn walk_exhausted<T>(front: Option<T>, back: Option<T>) -> bool {
    front.is_none() && back.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((left is Some ==> left->Some_0.0 <= pivot)
        && (right is Some ==> pivot < right->Some_0.0)),
))]
pub(super) fn partition_hits(left: Option<(u32, u32)>, right: Option<(u32, u32)>, pivot: u32) -> bool {
    let lower = match left { None => true, Some((key, _)) => key <= pivot };
    let upper = match right { None => true, Some((key, _)) => key > pivot };
    lower && upper
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lo < key <= hi && key as int == lo as int + visited + 1),
))]
pub(super) fn trace_position(lo: i32, hi: i32, visited: usize, key: i32) -> bool {
    lo < key && key <= hi && key as i128 - lo as i128 - 1 == visited as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if first is Some { 1int } else { 0int })
        + (if second is Some { 1int } else { 0int })
        + (if third is Some { 1int } else { 0int })
        + (if fourth is Some { 1int } else { 0int }),
))]
pub(super) fn time_count(first: Option<i64>, second: Option<i64>, third: Option<i64>, fourth: Option<i64>) -> usize {
    let head = (if first.is_some() { 1usize } else { 0 }) + (if second.is_some() { 1 } else { 0 });
    let tail = (if third.is_some() { 1usize } else { 0 }) + (if fourth.is_some() { 1 } else { 0 });
    head + tail
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved.held(key) == prior && live.held(key) == written),
))]
pub(super) fn map_fork<M: Tables<u32, u32>>(
    saved: &M, live: &M, key: u32, prior: Option<u32>, written: Option<u32>,
) -> bool {
    read_value(saved, key) == prior && read_value(live, key) == written
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == prior@.contains(item) && live == current@.contains(item)),
))]
pub(super) fn set_fork(prior: &[u32], current: &[u32], item: u32, saved: bool, live: bool) -> bool {
    agrees_snapshot(prior, item, saved) && agrees_snapshot(current, item, live)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == after + 1 && !original && !alias),
))]
pub(super) fn removed_alias(before: usize, after: usize, original: bool, alias: bool) -> bool {
    size_agrees(before, after, true, false) && !original && !alias
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (entries@.len() == 2 && entries@[0] == (3u32, 8u32) && entries@[1] == (1u32, 3u32)),
))]
pub(super) fn retained_rows(entries: &[(u32, u32)]) -> bool {
    entries.len() == 2 && entries[0] == (3, 8) && entries[1] == (1, 3)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (consumed <= total && hint.0 <= total - consumed
        && (hint.1 is Some ==> total - consumed <= hint.1->Some_0)),
))]
pub(super) fn walk_hint(total: usize, consumed: usize, hint: (usize, Option<usize>)) -> bool {
    if consumed > total { return false; }
    let remaining = total - consumed;
    hint.0 <= remaining && match hint.1 { Some(limit) => remaining <= limit, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit { Some(pair) => Some(pair.0), None => after }),
))]
pub(super) fn resume_key(after: Option<u32>, hit: Option<(u32, u32)>) -> Option<u32> {
    match hit { Some((key, _)) => Some(key), None => after }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (second is Some ==> first is Some && first->Some_0.0 < second->Some_0.0),
))]
pub(super) fn range_progress(first: Option<(u32, u32)>, second: Option<(u32, u32)>) -> bool {
    match (first, second) {
        (_, None) => true,
        (Some((key, _)), Some((next, _))) => key < next,
        (None, Some(_)) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if hi <= lo { visits == 0 } else if lo < 3 && hi >= 3 { visits == 3 - lo }
        else if lo >= 3 { visits == 1 } else { visits == hi - lo }),
))]
pub(super) fn trace_length(lo: i32, hi: i32, visits: usize) -> bool {
    if hi <= lo { return visits == 0; }
    let stop = if lo >= 3 { lo + 1 } else if hi >= 3 { 3 } else { hi };
    visits as i128 == stop as i128 - lo as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lookup == Some(9u32) && least == Some((3u32, 8u32)) && odd == Some((7u32, 5u32))),
))]
pub(super) fn exact_duplicates(lookup: Option<u32>, least: Option<(u32, u32)>, odd: Option<(u32, u32)>) -> bool {
    lookup == Some(9) && least == Some((3, 8)) && odd == Some((7, 5))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows@.len() == 3 && rows@[0] == (3u32, 8u32)
        && rows@[1] == (1u32, 3u32) && rows@[2] == (7u32, 4u32)),
))]
pub(super) fn replacement_rows(rows: &[(u32, u32)]) -> bool {
    rows.len() == 3 && rows[0] == (3, 8) && rows[1] == (1, 3) && rows[2] == (7, 4)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (captured == (step % 16 == 0) && (captured ==> saved * 16 == step)),
))]
pub(super) fn map_capture(step: u32, saved: usize, captured: bool) -> bool {
    captured == (step % 16 == 0) && (!captured || saved == (step / 16) as usize)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (captured == (step % 10 == 0) && (captured ==> saved * 10 == step)),
))]
pub(super) fn set_capture(step: u32, saved: usize, captured: bool) -> bool {
    captured == (step % 10 == 0) && (!captured || saved == (step / 10) as usize)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (failure == Some((3u32, Some(8u32), None))),
))]
pub(super) fn stale_lookup(failure: Option<(u32, Option<u32>, Option<u32>)>) -> bool {
    failure == Some((3, Some(8), None))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (failure == Some((7u32, Some(9u32), None, None))),
))]
pub(super) fn stale_transition(failure: Option<(u32, Option<u32>, Option<u32>, Option<u32>)>) -> bool {
    failure == Some((7, Some(9), None, None))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (failure == Some((0u32, None, None, None))),
))]
pub(super) fn missing_write(failure: Option<(u32, Option<u32>, Option<u32>, Option<u32>)>) -> bool {
    failure == Some((0, None, None, None))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (minimum == Some(i64::MIN) && middle == Some(0i64) && maximum == Some(i64::MAX)),
))]
pub(super) fn instant_edges(minimum: Option<i64>, middle: Option<i64>, maximum: Option<i64>) -> bool {
    minimum == Some(i64::MIN) && middle == Some(0) && maximum == Some(i64::MAX)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (equal is None && reversed is None),
))]
pub(super) fn empty_cuts(equal: Option<i64>, reversed: Option<i64>) -> bool {
    equal.is_none() && reversed.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (front@.len() > 0 && back@.len() > 0
        && front@[front@.len() - 1] == 11 && back@[0] == 11),
))]
pub(super) fn sentinel_order(front: &[u32], back: &[u32]) -> bool {
    !front.is_empty() && !back.is_empty()
        && front[front.len() - 1] == 11 && back[0] == 11
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before.0 == Some(1u32) && before.1 is None && size == 1),
))]
pub(super) fn alias_state(before: (Option<u32>, Option<u32>), size: usize) -> bool {
    size == 1 && before.0 == Some(1) && before.1.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (was_empty && !displaced && size == 1 && !empty),
))]
// lean-link: keyed_edits = RTDB.Core.KeyedEdits.firstInsertion
pub(super) fn group_insert(was_empty: bool, displaced: bool, size: usize, empty: bool) -> bool {
    was_empty && !displaced && size == 1 && !empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (states.0 && states.1),
))]
pub(super) fn complete_cycle(states: (bool, bool)) -> bool {
    let (initially_empty, restored) = states;
    initially_empty && restored
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (original && equal && sibling && equal_sibling),
))]
pub(super) fn alias_pairs(original: bool, equal: bool, sibling: bool, equal_sibling: bool) -> bool {
    original && sibling && equal == original && equal_sibling == sibling
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!removed && sibling && retained && !missing),
))]
pub(super) fn alias_partition(removed: bool, sibling: bool, retained: bool, missing: bool) -> bool {
    sibling && retained && !removed && !missing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == 1 && repeated == 1 && cleared == 0),
))]
pub(super) fn group_sizes(first: usize, repeated: usize, cleared: usize) -> bool {
    first == 1 && repeated == first && cleared == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires turn < len,
    ensures out < len, out == (if turn % 2 == 0 { len - 1 - turn / 2 } else { (turn / 2) as int }),
))]
pub(super) fn mirror_index(len: usize, turn: usize) -> usize {
    len - 1 - walk_index(len, turn)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires turn < front@.len(),
    ensures out == (item == Some(front@[if turn % 2 == 0 { front@.len() - 1 - turn / 2 } else { (turn / 2) as int }])),
))]
pub(super) fn mirror_map_turn(front: &[(u32, u32)], turn: usize, item: Option<(u32, u32)>) -> bool {
    item == Some(front[mirror_index(front.len(), turn)])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires turn < front@.len(),
    ensures out == (member == Some(front@[if turn % 2 == 0 { front@.len() - 1 - turn / 2 } else { (turn / 2) as int }])),
))]
pub(super) fn mirror_set_turn(front: &[u32], turn: usize, member: Option<u32>) -> bool {
    member == Some(front[mirror_index(front.len(), turn)])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires turn < len,
    ensures out == (same == (len % 2 == 1 && turn == len - 1)),
))]
pub(super) fn meet_in_middle(len: usize, turn: usize, same: bool) -> bool {
    same == (turn + 1 == len && len % 2 != 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((first is Some ==> eligible(first->Some_0, after, through, odd))
        && (second is Some ==> first is Some && first->Some_0.0 < second->Some_0.0
            && eligible(second->Some_0, after, through, odd))),
))]
pub(super) fn range_page(
    first: Option<(u32, u32)>, second: Option<(u32, u32)>,
    after: Option<u32>, through: Option<u32>, odd: bool,
) -> bool {
    valid_hit(first, after, through, odd) && range_progress(first, second)
        && valid_hit(second, after, through, odd)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((first is Some ==> map.held(first->Some_0.0) == Some(first->Some_0.1))
        && (second is Some ==> map.held(second->Some_0.0) == Some(second->Some_0.1))),
))]
pub(super) fn page_lookup<M: Tables<u32, u32>>(map: &M, first: Option<(u32, u32)>, second: Option<(u32, u32)>) -> bool {
    hit_agrees_with_lookup(map, first) && hit_agrees_with_lookup(map, second)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (second == (if left is None { right_next }
        else if left_next is Some { left_next } else { right })),
))]
pub(super) fn joined_second(
    second: Option<(u32, u32)>, left: Option<(u32, u32)>, left_next: Option<(u32, u32)>,
    right: Option<(u32, u32)>, right_next: Option<(u32, u32)>,
) -> bool {
    if left.is_none() { second == right_next } else { joined_hit(second, left_next, right) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((left is Some ==> left->Some_0.0 <= pivot)
        && (left_next is Some ==> left_next->Some_0.0 <= pivot)
        && (right is Some ==> pivot < right->Some_0.0)
        && (right_next is Some ==> pivot < right_next->Some_0.0)),
))]
pub(super) fn page_partition(
    left: Option<(u32, u32)>, left_next: Option<(u32, u32)>,
    right: Option<(u32, u32)>, right_next: Option<(u32, u32)>, pivot: u32,
) -> bool {
    partition_hits(left, right, pivot) && partition_hits(left_next, right_next, pivot)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if hi <= lo { count == 0 } else { count == hi - lo }),
))]
pub(super) fn full_scan_count(lo: i32, hi: i32, count: usize) -> bool {
    if lo < hi { count as i128 == hi as i128 - lo as i128 } else { count == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count == (if lo < hi { 1int } else { 0int })),
))]
pub(super) fn first_scan_count(lo: i32, hi: i32, count: usize) -> bool {
    count == range_opens(lo, hi)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= lo <= 4, 0 <= hi <= 4,
    ensures out == (match hit {
        None => hi <= lo,
        Some((k, v)) => lo < hi && *k == lo + 1 && *v == 10 * *k,
    }),
))]
pub(super) fn first_scan_hit(lo: i32, hi: i32, hit: Option<(&i32, &i32)>) -> bool {
    match hit {
        None => lo >= hi,
        Some((k, v)) => lo < hi && *k == lo + 1 && trace_payload(*k, *v),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hit is None && (if lo < hi { count == hi - lo } else { count == 0 })),
))]
pub(super) fn reject_all_scan(lo: i32, hi: i32, hit: Option<(&i32, &i32)>, count: usize) -> bool {
    hit.is_none() && full_scan_count(lo, hi, count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires turn < len,
    ensures out == (match (forward, reverse) {
        (Some(a), Some(b)) => if len % 2 == 1 && turn == len - 1 { a == b }
            else if turn % 2 == 0 { a < b } else { b < a },
        _ => false,
    }),
))]
pub(super) fn opposed_keys(len: usize, turn: usize, forward: Option<u32>, reverse: Option<u32>) -> bool {
    match (forward, reverse) {
        (Some(a), Some(b)) => {
            if a == b { meet_in_middle(len, turn, true) }
            else { meet_in_middle(len, turn, false) && (a > b) == from_back(turn) }
        }
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (used <= len && left.0 <= len - used && right.0 <= len - used
        && (left.1 is Some ==> len - used <= left.1->Some_0)
        && (right.1 is Some ==> len - used <= right.1->Some_0)),
))]
pub(super) fn walk_hints(
    len: usize, used: usize, left: (usize, Option<usize>), right: (usize, Option<usize>),
) -> bool {
    walk_hint(len, used, left) && walk_hint(len, used, right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (clipped == first && resumed is None),
))]
pub(super) fn clipped_page(
    first: Option<(u32, u32)>, clipped: Option<(u32, u32)>, resumed: Option<(u32, u32)>,
) -> bool {
    clipped == first && resumed.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (plain == Some((3u32, 8u32)) && filtered == Some((7u32, 5u32))),
))]
pub(super) fn swapped_minima(plain: Option<(u32, u32)>, filtered: Option<(u32, u32)>) -> bool {
    plain == Some((3, 8)) && filtered == Some((7, 5))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if lo < target <= hi { count == target - lo }
        else if lo < hi { count == hi - lo } else { count == 0 }),
))]
pub(super) fn target_visits(lo: i32, hi: i32, target: i32, count: usize) -> bool {
    let end = if target > lo && target <= hi { target } else { hi };
    full_scan_count(lo, end, count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= lo <= 4, 0 <= hi <= 4,
    ensures out == (match hit {
        None => target <= lo || hi < target,
        Some((k, v)) => lo < target <= hi && *k == target && *v == 10 * target,
    }),
))]
pub(super) fn target_hit(lo: i32, hi: i32, target: i32, hit: Option<(&i32, &i32)>) -> bool {
    let inside = lo < target && target <= hi;
    match hit {
        None => !inside,
        Some((key, value)) => inside && *key == target && trace_payload(*key, *value),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved.held(key) == live.held(key) && saved_size == live_size),
))]
pub(super) fn captured_map<M: Tables<u32, u32>>(
    saved: &M, live: &M, key: u32, saved_size: usize, live_size: usize,
) -> bool {
    saved_size == live_size && read_value(saved, key) == read_value(live, key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved_size == live_size && saved == live && sentinel),
))]
pub(super) fn captured_set(saved_size: usize, live_size: usize, saved: bool, live: bool, sentinel: bool) -> bool {
    sentinel && saved == live && saved_size == live_size
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == clipped && resumed is None),
))]
pub(super) fn clipped_time(first: Option<i64>, clipped: Option<i64>, resumed: Option<i64>) -> bool {
    resumed.is_none() && first == clipped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 1 && map.held(*selected) == Some(value)
        && map.held(*equal) == Some(value) && map.held(*other) is None),
))]
pub(super) fn overwritten_alias<K, M: Tables<K, u32>>(
    map: &M, selected: &K, equal: &K, other: &K, size: usize, value: u32,
) -> bool {
    let (original, alias) = borrowed_pair(map, selected, equal);
    size == 1 && original == Some(value) && alias == original && map.get(other).is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 1 && original && alias && !sibling && !other),
))]
pub(super) fn restored_pair(size: usize, original: bool, alias: bool, sibling: bool, other: bool) -> bool {
    size == 1 && original && alias && !sibling && !other
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (added && !empty && size == 1 && present && !previous),
))]
pub(super) fn reused_group(added: bool, empty: bool, size: usize, present: bool, previous: bool) -> bool {
    added && size == 1 && present && !previous && !empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip < entries@.len() {
        front == Some(entries@[skip as int]) && back == Some(entries@[entries@.len() - 1 - skip])
    } else { front is None && back is None }),
))]
pub(super) fn map_skip(entries: &[(u32, u32)], skip: usize, front: Option<(u32, u32)>, back: Option<(u32, u32)>) -> bool {
    if skip >= entries.len() { return walk_exhausted(front, back); }
    front == Some(entries[skip]) && back == Some(entries[entries.len() - 1 - skip])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip < items@.len() {
        front == Some(items@[skip as int]) && back == Some(items@[items@.len() - 1 - skip])
    } else { front is None && back is None }),
))]
pub(super) fn set_skip(items: &[u32], skip: usize, front: Option<u32>, back: Option<u32>) -> bool {
    if skip >= items.len() { return walk_exhausted(front, back); }
    front == Some(items[skip]) && back == Some(items[items.len() - 1 - skip])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 168, probe < 24,
    ensures out == (saved.held(probe) == shared_before(step as nat, probe)
        && live.held(probe) == shared_before((step + 1) as nat, probe)),
))]
pub(super) fn shared_fork_probe<M: Tables<u32, u32>>(saved: &M, live: &M, step: u32, probe: u32) -> bool {
    shared_snapshot_key(saved, step, probe) && shared_snapshot_key(live, step + 1, probe)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 96, probe < 24,
    ensures out == (saved.held(probe) == last_visit(step as int, (probe * 7) % 24, 24)
        && live.held(probe) == last_visit(step + 1, (probe * 7) % 24, 24)),
))]
pub(super) fn standard_fork_probe<M: Tables<u32, u32>>(saved: &M, live: &M, step: u32, probe: u32) -> bool {
    standard_snapshot_key(saved, step, probe) && standard_snapshot_key(live, step + 1, probe)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 60, probe <= 11,
    ensures out == (saved == present_before(step, probe) && live == present_before((step + 1) as u32, probe)),
))]
pub(super) fn set_fork_probe(step: u32, probe: u32, saved: bool, live: bool) -> bool {
    saved == scheduled_member(step, probe) && live == scheduled_member(step + 1, probe)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit { Some(t) => t, None => through }),
))]
pub(super) fn time_clip(hit: Option<i64>, through: i64) -> i64 {
    match hit { Some(time) => time, None => through }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (head == first && next == second && tail is None),
))]
pub(super) fn clipped_second(
    first: Option<(u32, u32)>, second: Option<(u32, u32)>,
    head: Option<(u32, u32)>, next: Option<(u32, u32)>, tail: Option<(u32, u32)>,
) -> bool {
    head == first && clipped_page(second, next, tail)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key == target),
))]
pub(super) fn scan_target(key: i32, target: i32) -> bool {
    target == key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 2 && map.held(*selected) == Some(2u32)
        && map.held(*equal) == Some(2u32) && map.held(*other) == Some(3u32)),
))]
pub(super) fn split_alias<K, M: Tables<K, u32>>(
    map: &M, selected: &K, equal: &K, other: &K, size: usize,
) -> bool {
    let (original, alias) = borrowed_pair(map, selected, equal);
    let sibling = match map.get(other) { Some(v) => Some(*v), None => None };
    size == 2 && original == Some(2) && alias == original && sibling == Some(3)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 2 && first && !sibling && !other && diagonal),
))]
pub(super) fn diagonal_pairs(size: usize, first: bool, sibling: bool, other: bool, diagonal: bool) -> bool {
    size == 2 && first && diagonal && !sibling && !other
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 1 && original && !replacement && !empty),
))]
pub(super) fn group_fork(size: usize, original: bool, replacement: bool, empty: bool) -> bool {
    !empty && original && !replacement && size == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lookup == Some(9u32) && least == Some((7u32, 4u32)) && odd == Some((7u32, 5u32))),
))]
pub(super) fn duplicate_cut(
    lookup: Option<u32>, least: Option<(u32, u32)>, odd: Option<(u32, u32)>,
) -> bool {
    lookup == Some(9) && least == Some((7, 4)) && odd == Some((7, 5))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip < len { skip + 1 } else { len as int }),
))]
pub(super) fn skip_used(len: usize, skip: usize) -> usize {
    if skip < len { skip + 1 } else { len }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + 1 < rows@.len() {
        last == Some(rows@[rows@.len() - 1]) && first == Some(rows@[0])
    } else { last is None && first is None }),
))]
pub(super) fn map_after_skip(
    rows: &[(u32, u32)], skip: usize,
    last: Option<(u32, u32)>, first: Option<(u32, u32)>,
) -> bool {
    if skip_used(rows.len(), skip) == rows.len() { return walk_exhausted(last, first); }
    last == Some(rows[rows.len() - 1]) && first == Some(rows[0])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + 1 < members@.len() {
        last == Some(members@[members@.len() - 1]) && first == Some(members@[0])
    } else { last is None && first is None }),
))]
pub(super) fn set_after_skip(
    members: &[u32], skip: usize,
    last: Option<u32>, first: Option<u32>,
) -> bool {
    if skip_used(members.len(), skip) == members.len() { return walk_exhausted(last, first); }
    last == Some(members[members.len() - 1]) && first == Some(members[0])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (head == first && next == second && tail is None),
))]
pub(super) fn second_time_clip(
    first: Option<i64>, second: Option<i64>,
    head: Option<i64>, next: Option<i64>, tail: Option<i64>,
) -> bool {
    head == first && clipped_time(second, next, tail)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if lo >= hi { last is None } else if lo < target <= hi {
        last == Some(target)
    } else { last == Some(hi) }),
))]
pub(super) fn target_last(lo: i32, hi: i32, target: i32, last: Option<i32>) -> bool {
    if hi <= lo { return last.is_none(); }
    let stop = if target > lo && target <= hi { target } else { hi };
    last == Some(stop)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == prior && saved as int + (if written is Some { 1int } else { 0int })
        == live as int + (if held is Some { 1int } else { 0int })),
))]
pub(super) fn shared_fork_size(
    saved: usize, prior: usize, live: usize, held: Option<u32>, written: Option<u32>,
) -> bool {
    saved == prior && size_agrees(saved, live, held.is_some(), written.is_some())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 96,
    ensures out == (if step < 24 { saved == step && live == step + 1 }
        else { saved == 24 && live == 24 }),
))]
pub(super) fn standard_fork_size(step: u32, saved: usize, live: usize) -> bool {
    standard_size(step, saved) && standard_size(step + 1, live)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == prior && saved as int + (if removing { 0int } else { 1int })
        == live as int + (if present { 1int } else { 0int })),
))]
pub(super) fn set_fork_size(saved: usize, prior: usize, live: usize, present: bool, removing: bool) -> bool {
    saved == prior && set_size(saved, live, present, removing)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == Some((3u32, 8u32)) && second == Some((7u32, 5u32)) && tail is None),
))]
pub(super) fn duplicate_page(
    first: Option<(u32, u32)>, second: Option<(u32, u32)>, tail: Option<(u32, u32)>,
) -> bool {
    first == Some((3, 8)) && second == Some((7, 5)) && tail.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 1 && !original && !alias && !removed && diagonal),
))]
pub(super) fn pair_survivor(
    size: usize, original: bool, alias: bool, removed: bool, diagonal: bool,
) -> bool {
    size == 1 && diagonal && !original && !alias && !removed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed && empty && size == 0 && !original && !replacement),
))]
pub(super) fn group_restored(
    removed: bool, empty: bool, size: usize, original: bool, replacement: bool,
) -> bool {
    removed && empty && !original && !replacement && size == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 2 && map.held(*selected) == Some(1u32)
        && map.held(*equal) == Some(1u32) && map.held(*other) == Some(3u32)),
))]
pub(super) fn alias_restored<K, M: Tables<K, u32>>(map: &M, selected: &K, equal: &K, other: &K, size: usize) -> bool {
    let (left, right) = borrowed_pair(map, selected, equal);
    let distinct = match map.get(other) { Some(v) => Some(*v), None => None };
    size == 2 && left == Some(1) && right == left && distinct == Some(3)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((second is Some ==> first is Some && first->Some_0.0 < second->Some_0.0)
        && (third is Some ==> second is Some && second->Some_0.0 < third->Some_0.0)),
))]
pub(super) fn third_hit(
    first: Option<(u32, u32)>, second: Option<(u32, u32)>, third: Option<(u32, u32)>,
) -> bool {
    range_progress(first, second) && range_progress(second, third)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + 2 < rows@.len() {
        left == Some(rows@[skip + 1]) && right == Some(rows@[rows@.len() - skip - 2])
    } else { left is None && right is None }),
))]
pub(super) fn map_inner_skip(rows: &[(u32, u32)], skip: usize, left: Option<(u32, u32)>, right: Option<(u32, u32)>) -> bool {
    let used = skip_used(rows.len(), skip);
    if rows.len() - used < 2 { return walk_exhausted(left, right); }
    left == Some(rows[used]) && right == Some(rows[rows.len() - used - 1])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + 2 < members@.len() {
        left == Some(members@[skip + 1]) && right == Some(members@[members@.len() - skip - 2])
    } else { left is None && right is None }),
))]
pub(super) fn set_inner_skip(members: &[u32], skip: usize, left: Option<u32>, right: Option<u32>) -> bool {
    let used = skip_used(members.len(), skip);
    if members.len() - used < 2 { return walk_exhausted(left, right); }
    left == Some(members[used]) && right == Some(members[members.len() - used - 1])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if used + 2 < len { used + 2 } else { len as int }),
))]
pub(super) fn after_endpoints(len: usize, used: usize) -> usize {
    skip_used(len, skip_used(len, used))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (third == (if left[0] is None { right[2] } else if left[1] is None { right[1] }
        else if left[2] is None { right[0] } else { left[2] })),
))]
pub(super) fn joined_third(
    third: Option<(u32, u32)>, left: [Option<(u32, u32)>; 3], right: [Option<(u32, u32)>; 3],
) -> bool {
    if left[0].is_none() { return third == right[2]; }
    if left[1].is_none() { return third == right[1]; }
    if left[2].is_none() { return third == right[0]; }
    third == left[2]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (clipped == third && beyond is None && (third is Some ==> second is Some && second->Some_0.0 < third->Some_0.0)),
))]
pub(super) fn third_page_clip(
    second: Option<(u32, u32)>, third: Option<(u32, u32)>, clipped: Option<(u32, u32)>, beyond: Option<(u32, u32)>,
) -> bool {
    range_progress(second, clipped) && third == clipped && beyond.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (third == clipped && beyond is None
        && (third is Some ==> second is Some && second->Some_0 < third->Some_0)),
))]
pub(super) fn third_instant_clip(second: Option<i64>, third: Option<i64>, clipped: Option<i64>, beyond: Option<i64>) -> bool {
    let ordered = match (second, third) {
        (_, None) => true,
        (Some(a), Some(b)) => a < b,
        (None, Some(_)) => false,
    };
    ordered && beyond.is_none() && clipped == third
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (((count == 0) == (last is None))
        && (hit is Some ==> last == Some(*(hit->Some_0.0)))),
))]
pub(super) fn scan_stop(count: usize, last: Option<i32>, hit: Option<(&i32, &i32)>) -> bool {
    if (count == 0) != last.is_none() { return false; }
    match hit { Some((k, _)) => last == Some(*k), None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (probe != key ==> live == prior),
))]
pub(super) fn map_frame(key: u32, probe: u32, prior: Option<u32>, live: Option<u32>) -> bool {
    probe == key || prior == live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (probe != item ==> live == prior),
))]
pub(super) fn set_frame(item: u32, probe: u32, prior: bool, live: bool) -> bool {
    probe == item || live == prior
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (taken == Some(1u32) && size == 1 && !original && !equal && other == Some(3u32)),
))]
pub(super) fn alias_removed(taken: Option<u32>, size: usize, original: bool, equal: bool, other: Option<u32>) -> bool {
    taken == Some(1) && !original && !equal && size == 1 && other == Some(3)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed && size == 0 && !original && !alias && !other),
))]
pub(super) fn pair_drained(removed: bool, size: usize, original: bool, alias: bool, other: bool) -> bool {
    removed && size == 0 && !(original || alias || other)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (added && !empty && size == 1 && original && !replacement),
))]
pub(super) fn group_reentered(added: bool, empty: bool, size: usize, original: bool, replacement: bool) -> bool {
    added && original && !replacement && size == 1 && !empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (consumed + forward == total && consumed + reverse == total),
))]
pub(super) fn walk_balance(total: usize, consumed: usize, forward: usize, reverse: usize) -> bool {
    consumed <= total && forward == total - consumed && reverse == forward
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip < front@.len() {
        high == Some(front@[front@.len() - 1]) && low == Some(front@[0])
    } else { high is None && low is None }),
))]
pub(super) fn map_tail(front: &[(u32, u32)], skip: usize, high: Option<(u32, u32)>, low: Option<(u32, u32)>) -> bool {
    if skip >= front.len() { return high.is_none() && low.is_none(); }
    high == Some(front[front.len() - 1]) && low == Some(front[0])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip < front@.len() {
        high == Some(front@[front@.len() - 1]) && low == Some(front@[0])
    } else { high is None && low is None }),
))]
pub(super) fn set_tail(front: &[u32], skip: usize, high: Option<u32>, low: Option<u32>) -> bool {
    if skip >= front.len() { return high.is_none() && low.is_none(); }
    high == Some(front[front.len() - 1]) && low == Some(front[0])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found == (match held { Some(v) => Some((key, v)), None => None })),
))]
pub(super) fn singleton_range(key: u32, held: Option<u32>, found: Option<(u32, u32)>) -> bool {
    match held { Some(v) => found == Some((key, v)), None => found.is_none() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lookup == Some(4u32) && any == Some((7u32, 4u32)) && odd is None),
))]
pub(super) fn replacement_search(lookup: Option<u32>, any: Option<(u32, u32)>, odd: Option<(u32, u32)>) -> bool {
    odd.is_none() && lookup == Some(4) && any == Some((7, 4))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if hit { 0 < probes <= total } else { probes == total }),
))]
pub(super) fn target_budget(total: usize, probes: usize, hit: bool) -> bool {
    if hit { probes != 0 && probes <= total } else { probes == total }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hits <= 3 && (first is Some) == (hits >= 1)
        && (second is Some) == (hits >= 2) && (third is Some) == (hits == 3)),
))]
pub(super) fn time_prefix(hits: usize, first: Option<i64>, second: Option<i64>, third: Option<i64>) -> bool {
    hits < 4 && first.is_some() == (hits > 0)
        && second.is_some() == (hits > 1) && third.is_some() == (hits > 2)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live == (Some(13u32), None) && saved == (Some(10u32), Some(20u32))),
))]
pub(super) fn overwrite_fork(live: (Option<u32>, Option<u32>), saved: (Option<u32>, Option<u32>)) -> bool {
    saved == (Some(10), Some(20)) && live == (Some(13), None)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (value is Some && 72 <= value->Some_0 < 96 && (value->Some_0 * 7) % 24 == key),
))]
pub(super) fn final_standard_value(key: u32, value: Option<u32>) -> bool {
    match value {
        Some(step) => step >= 72 && step < 96 && step * 7 % 24 == key,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (taken is None && size == 1 && other == Some(3u32)),
))]
pub(super) fn repeated_take(taken: Option<u32>, size: usize, other: Option<u32>) -> bool {
    other == Some(3) && taken.is_none() && size == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!removed && size == 3 && first && second),
))]
pub(super) fn absent_tag(removed: bool, size: usize, first: bool, second: bool) -> bool {
    first && second && !removed && size == 3
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved && !live && !saved_other && live_other),
))]
pub(super) fn group_isolation(saved: bool, live: bool, saved_other: bool, live_other: bool) -> bool {
    saved && live_other && !(live || saved_other)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if key == 0 { None } else { Some((key - 1) as u32) }),
))]
pub(super) fn singleton_start(key: u32) -> Option<u32> {
    if key == 0 { None } else { Some(key - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found == (match held {
        Some(v) => if v % 2 == 1 { Some((key, v)) } else { None },
        None => None,
    })),
))]
pub(super) fn odd_singleton(key: u32, held: Option<u32>, found: Option<(u32, u32)>) -> bool {
    match held {
        Some(v) if passes_filter(v, true) => found == Some((key, v)),
        _ => found.is_none(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + 3 < rows@.len() {
        low == Some(rows@[skip + 2]) && high == Some(rows@[rows@.len() - skip - 3])
    } else { low is None && high is None }),
))]
pub(super) fn map_remainder(
    rows: &[(u32, u32)], skip: usize, low: Option<(u32, u32)>, high: Option<(u32, u32)>,
) -> bool {
    let used = skip_used(rows.len(), skip);
    if rows.len() - used <= 2 { return walk_exhausted(low, high); }
    low == Some(rows[used + 1]) && high == Some(rows[rows.len() - used - 2])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + 3 < items@.len() {
        low == Some(items@[skip + 2]) && high == Some(items@[items@.len() - skip - 3])
    } else { low is None && high is None }),
))]
pub(super) fn set_remainder(items: &[u32], skip: usize, low: Option<u32>, high: Option<u32>) -> bool {
    let used = skip_used(items.len(), skip);
    if items.len() - used <= 2 { return walk_exhausted(low, high); }
    low == Some(items[used + 1]) && high == Some(items[items.len() - used - 2])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == Some(9u32) && least is None && odd is None),
))]
pub(super) fn excluded_duplicates(first: Option<u32>, least: Option<(u32, u32)>, odd: Option<(u32, u32)>) -> bool {
    first == Some(9) && least.is_none() && odd.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (visited <= total && remaining == total - visited && (!hit ==> remaining == 0)),
))]
pub(super) fn scan_partition(total: usize, visited: usize, hit: bool, remaining: usize) -> bool {
    visited <= total && total - visited == remaining && (hit || remaining == 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if through < 0 { through } else { 0i64 }),
        out.1 == (match after { Some(t) => if t > 0 { after } else { Some(0i64) }, None => Some(0i64) }),
))]
pub(super) fn split_time(after: Option<i64>, through: i64) -> (i64, Option<i64>) {
    let end = if through < 0 { through } else { 0 };
    let start = match after { Some(t) if t > 0 => after, _ => Some(0) };
    (end, start)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (whole == (if left is Some { left } else { right })
        && (left is Some ==> left->Some_0 <= 0) && (right is Some ==> right->Some_0 > 0)),
))]
pub(super) fn time_partition(whole: Option<i64>, left: Option<i64>, right: Option<i64>) -> bool {
    let positive = match right { Some(t) => t > 0, None => true };
    positive && match left { Some(t) => t <= 0 && whole == left, None => whole == right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key < 24,
    ensures out == (if key == 23 { hit is None } else {
        hit is Some && hit->Some_0.0 == key + 1 && 72 <= hit->Some_0.1 < 96
            && (hit->Some_0.1 * 7) % 24 == key + 1
    }),
))]
pub(super) fn standard_successor(key: u32, hit: Option<(u32, u32)>) -> bool {
    match hit {
        Some((next, value)) => key < 23 && next == key + 1 && final_standard_value(next, Some(value)),
        None => key == 23,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (taken == Some(3u32) && size == 0 && original is None && alias is None),
))]
pub(super) fn alias_drained(taken: Option<u32>, size: usize, original: Option<u32>, alias: Option<u32>) -> bool {
    size == 0 && taken == Some(3) && original.is_none() && alias.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (after == !removing && changed == (before != after)),
))]
pub(super) fn membership_transition(before: bool, removing: bool, changed: bool, after: bool) -> bool {
    after != removing && changed == membership_changes(before, removing)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!added && size == 3 && first && second && other && !crossed),
))]
pub(super) fn repeated_pair(added: bool, size: usize, first: bool, second: bool, other: bool, crossed: bool) -> bool {
    !added && first && second && other && !crossed && size == 3
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (displaced && size == 1 && original && !other),
))]
pub(super) fn group_displacement(displaced: bool, size: usize, original: bool, other: bool) -> bool {
    displaced && size == 1 && original && !other
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (taken == Some(13u32) && repeated is None && live is None && saved == Some(10u32)),
))]
pub(super) fn overwrite_removed(
    taken: Option<u32>, repeated: Option<u32>, live: Option<u32>, saved: Option<u32>,
) -> bool {
    taken == Some(13) && repeated.is_none() && live.is_none() && saved == Some(10)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + skip + 1 < rows@.len() {
        high == Some(rows@[rows@.len() - 1 - skip]) && low == Some(rows@[skip as int])
    } else { high is None && low is None }),
))]
pub(super) fn map_cross(
    rows: &[(u32, u32)], skip: usize, high: Option<(u32, u32)>, low: Option<(u32, u32)>,
) -> bool {
    if rows.len() - skip_used(rows.len(), skip) <= skip { return walk_exhausted(high, low); }
    map_skip(rows, skip, low, high)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + skip + 1 < items@.len() {
        high == Some(items@[items@.len() - 1 - skip]) && low == Some(items@[skip as int])
    } else { high is None && low is None }),
))]
pub(super) fn set_cross(items: &[u32], skip: usize, high: Option<u32>, low: Option<u32>) -> bool {
    if items.len() - skip_used(items.len(), skip) <= skip { return walk_exhausted(high, low); }
    set_skip(items, skip, low, high)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == right && left == (if len > 2 * (skip + 1) {
        len - 2 * (skip + 1)
    } else { 0int })),
))]
pub(super) fn cross_count(len: usize, skip: usize, left: usize, right: usize) -> bool {
    let residual = len - skip_used(len, skip);
    left == right && left == residual - skip_used(residual, skip)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.start == 0, out.end == 6))]
pub(super) fn scan_targets() -> core::ops::Range<i32> {
    0..6
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match last { Some(k) => k, None => lo }),
))]
pub(super) fn scan_cut(lo: i32, last: Option<i32>) -> i32 {
    match last { Some(key) => key, None => lo }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tail is None && (if cut < hi { remaining == hi - cut } else { remaining == 0 })),
))]
pub(super) fn scan_tail(cut: i32, hi: i32, tail: Option<(&i32, &i32)>, remaining: usize) -> bool {
    tail.is_none() && if cut < hi { remaining as i128 == hi as i128 - cut as i128 } else { remaining == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (second == (if left is None { None } else if left_next is Some { left_next } else { right })),
))]
pub(super) fn time_second(
    second: Option<i64>, left: Option<i64>, left_next: Option<i64>, right: Option<i64>,
) -> bool {
    if left.is_none() { return second.is_none(); }
    second == if left_next.is_some() { left_next } else { right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (third == (if left_next is Some { right } else { None })
        && (left_next is Some ==> left_next == Some(0i64))),
))]
pub(super) fn time_third(third: Option<i64>, left_next: Option<i64>, right: Option<i64>) -> bool {
    match left_next { Some(t) => t == 0 && third == right, None => third.is_none() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if key == 0 { hit is None } else {
        hit is Some && hit->Some_0.0 == key - 1 && 72 <= hit->Some_0.1 < 96
            && (hit->Some_0.1 * 7) % 24 == key - 1
    }),
))]
pub(super) fn standard_predecessor(key: u32, hit: Option<(u32, u32)>) -> bool {
    match hit {
        Some((prev, value)) => key > 0 && prev == key - 1 && final_standard_value(prev, Some(value)),
        None => key == 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (inserted && size == 1 && original == Some(4u32) && alias == original && saved == Some(1u32)),
))]
pub(super) fn alias_reinserted(
    inserted: bool, size: usize, original: Option<u32>, alias: Option<u32>, saved: Option<u32>,
) -> bool {
    inserted && size == 1 && original == Some(4) && alias == Some(4) && saved == Some(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (added && size == 1 && original && alias && !other_tag && !other_name),
))]
pub(super) fn pair_reinserted(
    added: bool, size: usize, original: bool, alias: bool, other_tag: bool, other_name: bool,
) -> bool {
    added && size == 1 && original && alias && !other_tag && !other_name
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed && saved_size == 0 && live_size == 1 && !saved && live),
))]
pub(super) fn group_detached(removed: bool, saved_size: usize, live_size: usize, saved: bool, live: bool) -> bool {
    removed && saved_size == 0 && live_size == 1 && !saved && live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ({
        let rest = if len > 2 * (skip + 1) { len - 2 * (skip + 1) } else { 0int };
        left.0 <= rest && right.0 <= rest
            && (left.1 is Some ==> rest <= left.1->Some_0)
            && (right.1 is Some ==> rest <= right.1->Some_0)
    }),
))]
pub(super) fn cross_hints(
    len: usize, skip: usize, left: (usize, Option<usize>), right: (usize, Option<usize>),
) -> bool {
    let middle = len - skip_used(len, skip);
    walk_hints(middle, skip_used(middle, skip), left, right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= rows@.len(),
    ensures out == (if count == 0 { low is None && high is None } else {
        low == Some(rows@[count - 1]) && high == Some(rows@[rows@.len() - count])
    }),
))]
pub(super) fn map_prefix(
    rows: &[(u32, u32)], count: usize, low: Option<(u32, u32)>, high: Option<(u32, u32)>,
) -> bool {
    if count == 0 { return walk_exhausted(low, high); }
    map_skip(rows, count - 1, low, high)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= rows@.len(),
    ensures out == (if count == 0 { low is None && high is None } else {
        low == Some(rows@[count - 1]) && high == Some(rows@[rows@.len() - count])
    }),
))]
pub(super) fn set_prefix(
    rows: &[u32], count: usize, low: Option<u32>, high: Option<u32>,
) -> bool {
    if count == 0 { return walk_exhausted(low, high); }
    set_skip(rows, count - 1, low, high)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (even == (match hit {
        Some(pair) => if pair.1 % 2 == 0 { hit } else { None },
        None => None,
    })),
))]
pub(super) fn even_singleton(hit: Option<(u32, u32)>, even: Option<(u32, u32)>) -> bool {
    match hit {
        Some((_, value)) if value % 2 == 0 => even == hit,
        _ => even.is_none(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (all == Some((1u32, 3u32)) && odd == all),
))]
pub(super) fn duplicate_floor(all: Option<(u32, u32)>, odd: Option<(u32, u32)>) -> bool {
    all == Some((1, 3)) && odd == Some((1, 3))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match next {
        None => hi <= cut,
        Some((k, v)) => found && cut < *k <= hi && *k == cut + 1 && *v == 10 * *k,
    }),
))]
pub(super) fn scan_resume(cut: i32, hi: i32, found: bool, next: Option<(&i32, &i32)>) -> bool {
    match next {
        Some((key, value)) => found && cut < hi && *key == cut + 1 && *value as i64 == 10 * (*key as i64),
        None => cut >= hi,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (taken == Some(20u32) && saved is None && live is None && sibling == Some(10u32)),
))]
pub(super) fn fork_take(taken: Option<u32>, saved: Option<u32>, live: Option<u32>, sibling: Option<u32>) -> bool {
    taken == Some(20) && saved.is_none() && live.is_none() && sibling == Some(10)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (last == (if third is Some { third } else if second is Some { second } else { first })),
))]
pub(super) fn time_last(first: Option<i64>, second: Option<i64>, third: Option<i64>, last: Option<i64>) -> bool {
    match third {
        Some(_) => last == third,
        None => last == if second.is_some() { second } else { first },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hit is Some && hit->Some_0.0 == key && held == Some(hit->Some_0.1)),
))]
pub(super) fn standard_ceiling(key: u32, held: Option<u32>, hit: Option<(u32, u32)>) -> bool {
    match held { Some(value) => hit == Some((key, value)), None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (taken == Some(1u32) && saved_size == 0 && live == Some(4u32) && alias == live),
))]
pub(super) fn alias_fork(taken: Option<u32>, saved_size: usize, live: Option<u32>, alias: Option<u32>) -> bool {
    taken == Some(1) && saved_size == 0 && live == Some(4) && alias == Some(4)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (added && removed && size == 1 && first && !second),
))]
pub(super) fn pair_retag(added: bool, removed: bool, size: usize, first: bool, second: bool) -> bool {
    added && removed && size == 1 && first && !second
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (added && !empty && saved && live && !leaked),
))]
pub(super) fn group_refilled(added: bool, empty: bool, saved: bool, live: bool, leaked: bool) -> bool {
    added && !empty && saved && live && !leaked
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires turn < len,
    ensures out == (left is Some && right is Some
        && ((left == right) == (len % 2 == 1 && turn == len - 1))),
))]
pub(super) fn map_meeting(
    len: usize, turn: usize, left: Option<(u32, u32)>, right: Option<(u32, u32)>,
) -> bool {
    left.is_some() && right.is_some() && meet_in_middle(len, turn, left == right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires turn < len,
    ensures out == (left is Some && right is Some
        && ((left == right) == (len % 2 == 1 && turn == len - 1))),
))]
pub(super) fn set_meeting(len: usize, turn: usize, left: Option<u32>, right: Option<u32>) -> bool {
    left.is_some() && right.is_some() && meet_in_middle(len, turn, left == right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (value % 2 == 0),
))]
pub(super) fn accepts_even(value: u32) -> bool {
    !accepts_value(value, true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((odd is None || even is None)
        && all == (if odd is Some { odd } else { even })),
))]
pub(super) fn singleton_partition(
    all: Option<(u32, u32)>, odd: Option<(u32, u32)>, even: Option<(u32, u32)>,
) -> bool {
    match odd {
        Some(_) => even.is_none() && all == odd,
        None => all == even,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first is Some && least is Some && minimum is Some
        && minimum->Some_0.0 == least->Some_0.0 && updated == Some(minimum->Some_0.1)
        && minimum->Some_0.1 < least->Some_0.1 < first->Some_0),
))]
pub(super) fn duplicate_update(
    first: Option<u32>, least: Option<(u32, u32)>, updated: Option<u32>, minimum: Option<(u32, u32)>,
) -> bool {
    match (first, least, minimum) {
        (Some(prior), Some((key, low)), Some((new_key, value))) => {
            key == new_key && updated == Some(value) && value < low && low < prior
        }
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == (count < 4),
        out is Some ==> out->Some_0 == count + 1,
))]
pub(super) fn next_trace_count(count: usize) -> Option<usize> {
    if count < 4 { Some(count + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed == Some(10u32) && repeated is None && live is None && saved is None),
))]
pub(super) fn fork_sibling_removed(
    removed: Option<u32>, repeated: Option<u32>, live: Option<u32>, saved: Option<u32>,
) -> bool {
    removed == Some(10) && repeated.is_none() && live.is_none() && saved.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (previous == (if third is Some { second } else if second is Some { first } else { None })),
))]
pub(super) fn time_penultimate(
    first: Option<i64>, second: Option<i64>, third: Option<i64>, previous: Option<i64>,
) -> bool {
    match third {
        Some(_) => previous == second,
        None => previous == if second.is_some() { first } else { None },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (floor is Some && floor->Some_0.0 == key && floor == ceiling),
))]
pub(super) fn standard_bracket(
    key: u32, floor: Option<(u32, u32)>, ceiling: Option<(u32, u32)>,
) -> bool {
    match floor {
        Some((k, _)) => k == key && ceiling == floor,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed == Some(4u32) && size == 0 && alias is None && saved is None),
))]
pub(super) fn alias_final_take(removed: Option<u32>, size: usize, alias: Option<u32>, saved: Option<u32>) -> bool {
    removed == Some(4) && size == 0 && alias.is_none() && saved.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!removed && size == 1 && original && alias && !other),
))]
pub(super) fn retired_tag(removed: bool, size: usize, original: bool, alias: bool, other: bool) -> bool {
    !removed && size == 1 && original && alias && !other
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!removed && saved_size == 1 && live_size == 1 && saved && live),
))]
pub(super) fn group_missed_removal(
    removed: bool, saved_size: usize, live_size: usize, saved: bool, live: bool,
) -> bool {
    !removed && saved_size == 1 && live_size == 1 && saved && live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + skip < items@.len() {
        front == Some(items@[skip + skip]) && back == Some(items@[items@.len() - 1 - skip - skip])
    } else { front is None && back is None }),
))]
pub(super) fn map_double_skip(
    items: &[(u32, u32)], skip: usize, front: Option<(u32, u32)>, back: Option<(u32, u32)>,
) -> bool {
    if skip >= items.len() || items.len() - skip <= skip { return walk_exhausted(front, back); }
    map_skip(items, skip + skip, front, back)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + skip < items@.len() {
        front == Some(items@[skip + skip]) && back == Some(items@[items@.len() - 1 - skip - skip])
    } else { front is None && back is None }),
))]
pub(super) fn set_double_skip(
    items: &[u32], skip: usize, front: Option<u32>, back: Option<u32>,
) -> bool {
    if skip >= items.len() || items.len() - skip <= skip { return walk_exhausted(front, back); }
    set_skip(items, skip + skip, front, back)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (odd, even) {
        (Some(a), Some(b)) => a.0 != b.0 && all == (if a.0 < b.0 { odd } else { even }),
        (Some(_), None) => all == odd,
        (None, _) => all == even,
    }),
))]
pub(super) fn parity_minimum(
    all: Option<(u32, u32)>, odd: Option<(u32, u32)>, even: Option<(u32, u32)>,
) -> bool {
    match (odd, even) {
        (Some((a, _)), Some((b, _))) => (a < b && all == odd) || (b < a && all == even),
        (Some(_), None) => all == odd,
        (None, _) => all == even,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held == Some(8u32) && least == Some((7u32, 2u32)) && odd == Some((7u32, 5u32))),
))]
pub(super) fn duplicate_parity(
    held: Option<u32>, least: Option<(u32, u32)>, odd: Option<(u32, u32)>,
) -> bool {
    held == Some(8) && least == Some((7, 2)) && odd == Some((7, 5))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key >= target),
))]
pub(super) fn at_threshold(key: i32, target: i32) -> bool {
    key >= target
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hit == (if lo >= hi || target > hi { None }
        else if target > lo { Some(target) } else { Some((lo + 1) as i32) })),
))]
pub(super) fn lower_bound_hit(lo: i32, hi: i32, target: i32, hit: Option<i32>) -> bool {
    if lo >= hi || target > hi { return hit.is_none(); }
    hit == Some(if target > lo { target } else { lo + 1 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reverse == (if third is Some { first } else { None })),
))]
pub(super) fn time_third_from_end(first: Option<i64>, third: Option<i64>, reverse: Option<i64>) -> bool {
    if third.is_some() { reverse == first } else { reverse.is_none() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (below == key && above + key == 23),
))]
pub(super) fn standard_rank(key: u32, below: usize, above: usize) -> bool {
    key < 24 && below == key as usize && above == (23 - key) as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live.0 == Some(14u32) && live.1 is None && saved.0 is None && saved.1 == Some(22u32)),
))]
pub(super) fn fork_refilled(
    live: (Option<u32>, Option<u32>), saved: (Option<u32>, Option<u32>),
) -> bool {
    live.0 == Some(14) && live.1.is_none() && saved.0.is_none() && saved.1 == Some(22)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live == Some(5u32) && saved == Some(6u32) && live_size == 1 && saved_size == 1),
))]
pub(super) fn alias_diverged(live: Option<u32>, saved: Option<u32>, live_size: usize, saved_size: usize) -> bool {
    live == Some(5) && saved == Some(6) && live_size == 1 && saved_size == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed && !removed_again && size == 0 && !original && !alias),
))]
pub(super) fn last_tag_removed(removed: bool, removed_again: bool, size: usize, original: bool, alias: bool) -> bool {
    removed && !removed_again && size == 0 && !original && !alias
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live_added && saved_added && live_size == 2 && saved_size == 2 && live_has_other && saved_has_one),
))]
pub(super) fn group_converged(
    live_added: bool, saved_added: bool, live_size: usize, saved_size: usize, live_has_other: bool, saved_has_one: bool,
) -> bool {
    live_added && saved_added && live_size == 2 && saved_size == 2 && live_has_other && saved_has_one
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip >= len { left is None && right is None } else {
        left is Some && right is Some
            && (left->Some_0 < right->Some_0) == (2 * skip + 1 < len)
            && (left->Some_0 == right->Some_0) == (2 * skip + 1 == len)
    }),
))]
pub(super) fn skip_order(len: usize, skip: usize, left: Option<u32>, right: Option<u32>) -> bool {
    if skip >= len { return left.is_none() && right.is_none(); }
    let opposite = len - 1 - skip;
    match (left, right) {
        (Some(a), Some(b)) => (a < b) == (skip < opposite) && (a == b) == (skip == opposite),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found == (if odd { filtered } else { all })),
))]
pub(super) fn selected_parity(
    odd: bool, found: Option<(u32, u32)>, all: Option<(u32, u32)>, filtered: Option<(u32, u32)>,
) -> bool {
    if odd { found == filtered } else { found == all }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (outside == Some(1usize) && repeated == Some(2usize)),
))]
pub(super) fn duplicate_slots(outside: Option<usize>, repeated: Option<usize>) -> bool {
    outside == Some(1) && repeated == Some(2)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (exact == (if threshold == Some(target) { Some(target) } else { None })),
))]
pub(super) fn exact_from_threshold(target: i32, threshold: Option<i32>, exact: Option<i32>) -> bool {
    match threshold {
        Some(key) if key == target => exact == Some(key),
        _ => exact.is_none(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == Some(step) && recorded == Some(step)),
))]
pub(super) fn replacement_visible(step: u32, observed: Option<u32>, recorded: Option<u32>) -> bool {
    observed == Some(step) && recorded == observed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hits <= 3 && (last is Some) == (hits >= 1)
        && (previous is Some) == (hits >= 2) && (earliest is Some) == (hits == 3)),
))]
pub(super) fn reverse_time_count(hits: usize, last: Option<i64>, previous: Option<i64>, earliest: Option<i64>) -> bool {
    match hits {
        0 => last.is_none() && previous.is_none() && earliest.is_none(),
        1 => last.is_some() && previous.is_none() && earliest.is_none(),
        2 => last.is_some() && previous.is_some() && earliest.is_none(),
        3 => last.is_some() && previous.is_some() && earliest.is_some(),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key < 24 && below == (if key == 0 { None } else { Some((key - 1) as u32) })
        && above == (if key == 23 { None } else { Some((key + 1) as u32) })),
))]
pub(super) fn neighbor_span(key: u32, below: Option<u32>, above: Option<u32>) -> bool {
    if key >= 24 { return false; }
    let left = if key == 0 { None } else { Some(key - 1) };
    let right = if key == 23 { None } else { Some(key + 1) };
    below == left && above == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (taken == Some(5u32) && saved == Some(6u32) && live is None),
))]
pub(super) fn alias_take_after_split(taken: Option<u32>, saved: Option<u32>, live: Option<u32>) -> bool {
    taken == Some(5) && saved == Some(6) && live.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (added && !duplicate && size == 1 && current && !retired),
))]
pub(super) fn tag_reuse(added: bool, duplicate: bool, size: usize, current: bool, retired: bool) -> bool {
    added && !duplicate && size == 1 && current && !retired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed && !live && saved && live_size == 1 && saved_size == 2),
))]
pub(super) fn group_split(removed: bool, live: bool, saved: bool, live_size: usize, saved_size: usize) -> bool {
    removed && !live && saved && live_size == 1 && saved_size == 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first is None && again == Some(0u32) && removed == Some(0u32) && size == 0),
))]
pub(super) fn shared_displacement(first: Option<u32>, again: Option<u32>, removed: Option<u32>, size: usize) -> bool {
    first.is_none() && again == Some(0) && removed == again && size == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (low == Some(0u32) && high == Some(u32::MAX) && middle == Some(11u32) && size == 1),
))]
pub(super) fn standard_extremes(low: Option<u32>, high: Option<u32>, middle: Option<u32>, size: usize) -> bool {
    low == Some(0) && high == Some(u32::MAX) && middle == Some(11) && size == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + 1 < rows@.len() {
        left == Some(rows@[skip + 1]) && right == Some(rows@[rows@.len() - skip - 2])
    } else { left is None && right is None }),
))]
pub(super) fn map_successors(
    rows: &[(u32, u32)], skip: usize, left: Option<(u32, u32)>, right: Option<(u32, u32)>,
) -> bool {
    let used = skip_used(rows.len(), skip);
    if used == rows.len() { return walk_exhausted(left, right); }
    left == Some(rows[used]) && right == Some(rows[rows.len() - used - 1])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + 1 < rows@.len() {
        left == Some(rows@[skip + 1]) && right == Some(rows@[rows@.len() - skip - 2])
    } else { left is None && right is None }),
))]
pub(super) fn set_successors(rows: &[u32], skip: usize, left: Option<u32>, right: Option<u32>) -> bool {
    let used = skip_used(rows.len(), skip);
    if used == rows.len() { return walk_exhausted(left, right); }
    left == Some(rows[used]) && right == Some(rows[rows.len() - used - 1])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((odd is Some ==> odd->Some_0 % 2 == 1)
        && (even is Some ==> even->Some_0 % 2 == 0)),
))]
pub(super) fn parity_values(odd: Option<u32>, even: Option<u32>) -> bool {
    let odd_ok = match odd { Some(v) => v % 2 == 1, None => true };
    let even_ok = match even { Some(v) => v % 2 == 0, None => true };
    odd_ok && even_ok
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held == Some(2u32) && least == Some((7u32, 2u32)) && odd == Some((7u32, 5u32))),
))]
pub(super) fn duplicate_rotation(held: Option<u32>, least: Option<(u32, u32)>, odd: Option<(u32, u32)>) -> bool {
    held == Some(2) && least == Some((7, 2)) && odd == Some((7, 5))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (threshold <= total && exact == (if matched { threshold } else { total })
        && (matched ==> threshold > 0)),
))]
pub(super) fn threshold_visits(total: usize, threshold: usize, exact: usize, matched: bool) -> bool {
    if threshold > total { return false; }
    if matched { threshold != 0 && threshold == exact } else { exact == total }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed == held && remaining is None && live == held),
))]
pub(super) fn detached_entry(
    held: Option<u32>, removed: Option<u32>, remaining: Option<u32>, live: Option<u32>,
) -> bool {
    removed == held && remaining.is_none() && live == removed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (first, last) {
        (None, None) => hits == 0,
        (Some(a), Some(b)) => (hits == 1 && a == b) || (hits > 1 && a < b),
        _ => false,
    }),
))]
pub(super) fn time_endpoints(hits: usize, first: Option<i64>, last: Option<i64>) -> bool {
    match (first, last) {
        (Some(a), Some(b)) => if hits == 1 { a == b } else { hits > 1 && a < b },
        (None, None) => hits == 0,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (low == Some((key, step)) && high == Some((key, step))),
))]
pub(super) fn replacement_bounds(key: u32, step: u32, low: Option<(u32, u32)>, high: Option<(u32, u32)>) -> bool {
    low == Some((key, step)) && high == low
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed == Some(6u32) && repeated is None && live == 0 && saved == 0),
))]
pub(super) fn alias_fork_drained(removed: Option<u32>, repeated: Option<u32>, live: usize, saved: usize) -> bool {
    removed == Some(6) && repeated.is_none() && live == 0 && saved == live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed && size == 0 && !repeated && !alias),
))]
pub(super) fn tag_drained(removed: bool, repeated: bool, size: usize, alias: bool) -> bool {
    size == 0 && removed && !alias && !repeated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed && live == 1 && saved == 1 && original && !other),
))]
pub(super) fn group_rejoined(removed: bool, live: usize, saved: usize, original: bool, other: bool) -> bool {
    removed && live == saved && saved == 1 && original && !other
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed == Some(0u32) && saved && !live && size == 1),
))]
pub(super) fn shared_set_fork(removed: Option<u32>, saved: bool, live: bool, size: usize) -> bool {
    saved && !live && size == 1 && removed == Some(0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (last == Some(11u32) && low is None && high is None && size == 0),
))]
pub(super) fn last_extreme(last: Option<u32>, low: Option<u32>, high: Option<u32>, size: usize) -> bool {
    size == 0 && low.is_none() && high.is_none() && last == Some(11)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + 1 < rows@.len() {
        low == Some(rows@[skip as int]) && high == Some(rows@[rows@.len() - 1 - skip])
    } else { low is None && high is None }),
))]
pub(super) fn map_trimmed(
    rows: &[(u32, u32)], skip: usize, low: Option<(u32, u32)>, high: Option<(u32, u32)>,
) -> bool {
    if skip_used(rows.len(), skip) == rows.len() { return walk_exhausted(low, high); }
    map_skip(rows, skip, low, high)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip + 1 < rows@.len() {
        low == Some(rows@[skip as int]) && high == Some(rows@[rows@.len() - 1 - skip])
    } else { low is None && high is None }),
))]
pub(super) fn set_trimmed(
    rows: &[u32], skip: usize, low: Option<u32>, high: Option<u32>,
) -> bool {
    if skip_used(rows.len(), skip) == rows.len() { return walk_exhausted(low, high); }
    set_skip(rows, skip, low, high)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match fourth {
        None => true,
        Some(row) => third is Some && third->Some_0.0 < row.0,
    }),
))]
pub(super) fn page_fourth(third: Option<(u32, u32)>, fourth: Option<(u32, u32)>) -> bool {
    match (third, fourth) {
        (_, None) => true,
        (Some(a), Some(b)) => b.0 > a.0,
        (None, Some(_)) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (original == Some(9u32) && reversed == Some(5u32)
        && least == Some((3u32, 8u32)) && odd == Some((7u32, 5u32))),
))]
pub(super) fn duplicate_reversal(
    original: Option<u32>, reversed: Option<u32>, least: Option<(u32, u32)>, odd: Option<(u32, u32)>,
) -> bool {
    least == Some((3, 8)) && odd == Some((7, 5)) && reversed == Some(5) && original == Some(9)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match found {
        Some(key) => lo < key && key <= hi && visits == key - lo,
        None => visits == (if lo < hi { hi - lo } else { 0int }),
    }),
))]
pub(super) fn threshold_prefix(lo: i32, hi: i32, found: Option<i32>, visits: usize) -> bool {
    match found {
        Some(key) => key > lo && key <= hi && key as i128 - lo as i128 == visits as i128,
        None if hi > lo => hi as i128 - lo as i128 == visits as i128,
        None => visits == 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live == fork + (if held is Some { 1int } else { 0int })),
))]
pub(super) fn detached_size(live: usize, fork: usize, held: Option<u32>) -> bool {
    if held.is_some() { live > 0 && live - 1 == fork } else { fork == live }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hits == (if left is Some { 1int } else { 0int })
        + (if left_next is Some { 1int } else { 0int }) + (if right is Some { 1int } else { 0int })),
))]
pub(super) fn time_split_count(hits: usize, left: Option<i64>, left_next: Option<i64>, right: Option<i64>) -> bool {
    time_count(left, left_next, right, None) == hits
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held is Some && selected == Some((key, held->Some_0))),
))]
pub(super) fn rank_selection(key: u32, held: Option<u32>, selected: Option<(u32, u32)>) -> bool {
    match held { Some(value) => selected == Some((key, value)), None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old == Some(6u32) && updated == Some(7u32) && saved == Some(6u32) && size == 1),
))]
pub(super) fn alias_exchange(old: Option<u32>, updated: Option<u32>, saved: Option<u32>, size: usize) -> bool {
    size == 1 && saved == Some(6) && old == Some(6) && updated == Some(7)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (inserted && !removed && highest && !lowest && size == 1),
))]
pub(super) fn tag_boundary(inserted: bool, removed: bool, highest: bool, lowest: bool, size: usize) -> bool {
    size == 1 && highest && !lowest && !removed && inserted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!same && live_only == 0 && saved_only == 1),
))]
pub(super) fn group_difference(same: bool, live_only: usize, saved_only: usize) -> bool {
    saved_only == 1 && live_only == 0 && !same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (displaced is None && live && saved && size == 1),
))]
pub(super) fn shared_reentry(displaced: Option<u32>, live: bool, saved: bool, size: usize) -> bool {
    live && saved && size == 1 && displaced.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (low == Some(0u32) && high == Some(11u32) && left == 1 && right == 2),
))]
pub(super) fn extreme_split(low: Option<u32>, high: Option<u32>, left: usize, right: usize) -> bool {
    left == 1 && right == 2 && high == Some(11) && low == Some(0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit { Some((k, _)) => Some(*k), None => None }),
))]
pub(super) fn hit_key<K: Copy, V>(hit: Option<(&K, &V)>) -> Option<K> {
    match hit { Some((key, _)) => Some(*key), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit { Some((_, v)) => Some(*v), None => None }),
))]
pub(super) fn hit_value(hit: Option<(&u32, &u32)>) -> Option<u32> {
    match hit { Some((_, value)) => Some(*value), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (match hit { Some(row) => Some(row.0), None => after }),
        out.1 == (match hit { Some(row) => Some(row.0), None => through }),
))]
pub(super) fn page_cuts(
    after: Option<u32>, through: Option<u32>, hit: Option<(u32, u32)>,
) -> (Option<u32>, Option<u32>) {
    (resume_key(after, hit), resume_key(through, hit))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if hit is Some { hit } else { after }),
        out.1 == (match hit { Some(t) => t, None => through }),
))]
pub(super) fn instant_cuts(after: Option<i64>, through: i64, hit: Option<i64>) -> (Option<i64>, i64) {
    (resume_after(after, hit), time_clip(hit, through))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        Some((t, _)) => if *t <= through && (after is None || after->Some_0 < *t) { Some(*t) } else { None },
        None => None,
    }),
))]
pub(super) fn reverse_time(hit: Option<(&i64, &i32)>, after: Option<i64>, through: i64) -> Option<i64> {
    let time = hit_time(hit);
    if valid_time(time, after, through) { time } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lo < key <= hi && key as int == lo as int + visited + 1
        && 1 <= key <= 4 && value == 10 * key),
))]
pub(super) fn trace_row(lo: i32, hi: i32, visited: usize, key: i32, value: i32) -> bool {
    trace_position(lo, hi, visited, key) && trace_payload(key, value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == (visited < 4 && lo < key <= hi && key as int == lo as int + visited + 1
        && 1 <= key <= 4 && value == 10 * key),
        out is Some ==> out->Some_0 == visited + 1,
))]
pub(super) fn checked_visit(lo: i32, hi: i32, visited: usize, key: i32, value: i32) -> Option<usize> {
    if trace_row(lo, hi, visited, key, value) { next_trace_count(visited) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hit == (if lo >= hi || target > hi { None }
        else if target > lo { Some(target) } else { Some((lo + 1) as i32) })
        && match hit {
            Some(key) => lo < key <= hi && visits == key - lo,
            None => visits == (if lo < hi { hi - lo } else { 0int }),
        }),
))]
pub(super) fn threshold_observation(lo: i32, hi: i32, target: i32, hit: Option<i32>, visits: usize) -> bool {
    lower_bound_hit(lo, hi, target, hit) && threshold_prefix(lo, hi, hit, visits)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if skip + 1 < len { skip + 1 } else { len as int }),
        out.1 == (if skip + 3 < len { skip + 3 } else { len as int }),
        out.2 == (if skip + 4 < len { skip + 4 } else { len as int }),
))]
pub(super) fn walk_consumption(len: usize, skip: usize) -> (usize, usize, usize) {
    let used = skip_used(len, skip);
    let endpoints = after_endpoints(len, used);
    (used, endpoints, skip_used(len, endpoints))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (selected == (step % 16 == 0) && captured == selected
        && (captured ==> before * 16 == step)
        && after == step / 16 + 1 && after == before + (if selected { 1int } else { 0int })),
))]
pub(super) fn map_snapshot_check(step: u32, selected: bool, before: usize, after: usize, captured: bool) -> bool {
    selected == captured && snapshot_slot(selected, before, after)
        && map_history(step, after) && map_capture(step, before, captured)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (selected == (step % 10 == 0) && captured == selected
        && (captured ==> before * 10 == step)
        && after == step / 10 + 1 && after == before + (if selected { 1int } else { 0int })),
))]
pub(super) fn set_snapshot_check(step: u32, selected: bool, before: usize, after: usize, captured: bool) -> bool {
    selected == captured && snapshot_slot(selected, before, after)
        && set_history(step, after) && set_capture(step, before, captured)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (fourth == (if left[0] is None { right[3] } else if left[1] is None { right[2] }
        else if left[2] is None { right[1] } else if left[3] is None { right[0] } else { left[3] })),
))]
pub(super) fn joined_fourth(
    fourth: Option<(u32, u32)>, left: [Option<(u32, u32)>; 4], right: [Option<(u32, u32)>; 4],
) -> bool {
    if left[0].is_none() { return fourth == right[3]; }
    if left[1].is_none() { return fourth == right[2]; }
    if left[2].is_none() { return fourth == right[1]; }
    if left[3].is_none() { return fourth == right[0]; }
    fourth == left[3]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prefix == (if cut < len { cut as int } else { len as int }) && prefix + suffix == len),
))]
pub(super) fn split_count(len: usize, cut: usize, prefix: usize, suffix: usize) -> bool {
    let taken = if cut < len { cut } else { len };
    prefix == taken && suffix == len - taken
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((second is Some ==> first is Some && first->Some_0.0 < second->Some_0.0)
        && (third is Some ==> second is Some && second->Some_0.0 < third->Some_0.0)
        && (fourth is Some ==> third is Some && third->Some_0.0 < fourth->Some_0.0)),
))]
pub(super) fn page_window(
    first: Option<(u32, u32)>, second: Option<(u32, u32)>,
    third: Option<(u32, u32)>, fourth: Option<(u32, u32)>,
) -> bool {
    range_progress(first, second) && range_progress(second, third) && range_progress(third, fourth)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        Some((k, v)) => target <= *k && 1 <= *k <= 4 && *v == 10 * *k,
        None => true,
    }),
))]
pub(super) fn threshold_payload(hit: Option<(&i32, &i32)>, target: i32) -> bool {
    match hit {
        Some((key, value)) => *key >= target && trace_payload(*key, *value),
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live_old == Some(14) && saved_old == Some(22) && live == saved_old && saved == live_old),
))]
pub(super) fn fork_exchange(
    live_old: Option<u32>, saved_old: Option<u32>, live: Option<u32>, saved: Option<u32>,
) -> bool {
    live == saved_old && saved == live_old && live_old == Some(14) && saved_old == Some(22)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        None => true,
        Some((t, v)) => *t <= through
            && ((*t == i64::MIN && *v == 1) || (*t == 0 && *v == 2) || (*t == i64::MAX && *v == 3)),
    }),
))]
pub(super) fn reverse_instant(hit: Option<(&i64, &i32)>, through: i64) -> bool {
    timestamp_payload(hit) && match hit {
        Some((time, _)) => *time <= through,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (selected == ranged && (selected is Some ==> key < selected->Some_0.0)),
))]
pub(super) fn successor_agreement(key: u32, selected: Option<(u32, u32)>, ranged: Option<(u32, u32)>) -> bool {
    match selected {
        Some(row) => row.0 > key && ranged == Some(row),
        None => ranged.is_none(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (original == Some(7) && alias == original && taken == original && size == 0),
))]
pub(super) fn alias_survivor(original: Option<u32>, alias: Option<u32>, taken: Option<u32>, size: usize) -> bool {
    size == 0 && taken == Some(7) && original == taken && alias == taken
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (added && low && high && size == 2),
))]
pub(super) fn tag_coexist(added: bool, low: bool, high: bool, size: usize) -> bool {
    size == 2 && added && high && low
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed && low && !high && size == 1),
))]
pub(super) fn tag_unlink(removed: bool, low: bool, high: bool, size: usize) -> bool {
    size == 1 && removed && !high && low
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (equal && live_only == 0 && saved_only == 0 && common == 1),
))]
pub(super) fn group_reunion(equal: bool, live_only: usize, saved_only: usize, common: usize) -> bool {
    common == 1 && live_only == 0 && saved_only == 0 && equal
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed == Some(0) && displaced is None && live && !saved),
))]
pub(super) fn shared_set_independent(removed: Option<u32>, displaced: Option<u32>, live: bool, saved: bool) -> bool {
    live && !saved && displaced.is_none() && removed == Some(0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (equal && remaining == 0 && smallest == Some(0) && largest == Some(u32::MAX)),
))]
pub(super) fn extreme_rejoin(equal: bool, remaining: usize, smallest: Option<u32>, largest: Option<u32>) -> bool {
    remaining == 0 && equal && largest == Some(u32::MAX) && smallest == Some(0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cut <= len && (lower is Some) == (cut > 0) && (upper is Some) == (cut < len)
        && (lower is Some && upper is Some ==> lower->Some_0 < upper->Some_0)),
))]
pub(super) fn ordered_cut(len: usize, cut: usize, lower: Option<u32>, upper: Option<u32>) -> bool {
    if cut > len { return false; }
    match (lower, upper) {
        (Some(a), Some(b)) => cut > 0 && cut < len && a < b,
        (Some(_), None) => cut == len && len > 0,
        (None, Some(_)) => cut == 0 && len > 0,
        (None, None) => len == 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (second == (if odd || first_even is None { first_odd } else if first_odd is None {
        first_even
    } else if first_odd->Some_0.0 < first_even->Some_0.0 { first_odd } else { first_even })),
))]
pub(super) fn resumed_parity(
    odd: bool, second: Option<(u32, u32)>, first_odd: Option<(u32, u32)>, first_even: Option<(u32, u32)>,
) -> bool {
    if odd { return second == first_odd; }
    match (first_odd, first_even) {
        (Some(a), Some(b)) => second == Some(if a.0 < b.0 { a } else { b }),
        (Some(_), None) => second == first_odd,
        (None, _) => second == first_even,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == after + 2 && repeated == after && unchanged),
))]
pub(super) fn duplicate_erasure(before: usize, after: usize, repeated: usize, unchanged: bool) -> bool {
    before >= 2 && before - 2 == after && unchanged && repeated == after
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((next is Some) == (remaining > 0) && (next is Some ==> cut < next->Some_0)),
))]
pub(super) fn scan_remainder(next: Option<i32>, remaining: usize, cut: i32) -> bool {
    match next {
        Some(key) => remaining > 0 && key > cut,
        None => remaining == 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (displaced is None && equal),
))]
pub(super) fn detached_restore(displaced: Option<u32>, equal: bool) -> bool {
    displaced.is_none() && equal
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hits <= 3 && (second is Some) == (hits >= 2) && (previous is Some) == (hits >= 2)
        && (hits == 2 ==> previous->Some_0 < second->Some_0) && (hits == 3 ==> previous == second)),
))]
pub(super) fn time_middle(hits: usize, second: Option<i64>, previous: Option<i64>) -> bool {
    match (second, previous) {
        (Some(a), Some(b)) => (hits == 2 && b < a) || (hits == 3 && a == b),
        (None, None) => hits < 2,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key as int + reverse == 23 && selected is Some && selected->Some_0.0 == key
        && held == Some(selected->Some_0.1)),
))]
pub(super) fn reverse_rank(key: u32, reverse: usize, selected: Option<(u32, u32)>, held: Option<u32>) -> bool {
    if key >= 24 || reverse != (23 - key) as usize { return false; }
    match selected {
        Some((k, v)) => k == key && held == Some(v),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old is None && alias == Some(8u32) && !live && !saved),
))]
pub(super) fn alias_reuse(old: Option<u32>, alias: Option<u32>, live: bool, saved: bool) -> bool {
    !live && !saved && old.is_none() && alias == Some(8)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed && added && !low && high && size == 1),
))]
pub(super) fn tag_swap(removed: bool, added: bool, low: bool, high: bool, size: usize) -> bool {
    size == 1 && removed && added && high && !low
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed && live == 0 && saved == 1 && retained),
))]
pub(super) fn group_redetached(removed: bool, live: usize, saved: usize, retained: bool) -> bool {
    live == 0 && saved == 1 && removed && retained
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (inserted is None && removed == Some(1u32) && equal && size == 1),
))]
pub(super) fn shared_set_exchange(
    inserted: Option<u32>, removed: Option<u32>, equal: bool, size: usize,
) -> bool {
    size == 1 && equal && inserted.is_none() && removed == Some(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lower == Some(11u32) && upper == Some(u32::MAX) && below == 2 && above == 1),
))]
pub(super) fn maximum_split(lower: Option<u32>, upper: Option<u32>, below: usize, above: usize) -> bool {
    below == 2 && above == 1 && lower == Some(11) && upper == Some(u32::MAX)
}

// Compare adapter observations with an independent collection after each edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left.held(key) == expected && right.held(key) == expected),
))]
pub(super) fn same_lookup<L: Tables<u32, u32>, R: Tables<u32, u32>>(
    left: &L, right: &R, key: u32, expected: Option<u32>,
) -> bool {
    read_value(left, key) == expected && read_value(right, key) == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures only(*old(map), *final(map), key, Some(value)),
        out == (old(map).held(key) == displaced && final(map).held(probe) == expected),
))]
pub(super) fn compare_write<M: Edited<u32, u32>>(
    map: &mut M, key: u32, value: u32, displaced: Option<u32>, probe: u32, expected: Option<u32>,
) -> bool {
    let prior = read_value(map, key);
    map.set(key, value);
    prior == displaced && read_value(map, probe) == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures only(*old(map), *final(map), key, None),
        out == (old(map).held(key) == removed && final(map).held(probe) == expected),
))]
pub(super) fn compare_take<M: Rows<u32, u32>>(
    map: &mut M, key: u32, removed: Option<u32>, probe: u32, expected: Option<u32>,
) -> bool {
    let taken = map.take(&key);
    taken == removed && read_value(map, key).is_none() && read_value(map, probe) == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found == expected && (found matches Some((k, _)) ==> low < k && k <= high)),
))]
pub(super) fn same_interval(
    low: u32, high: u32, found: Option<(u32, u32)>, expected: Option<(u32, u32)>,
) -> bool {
    match found {
        Some((k, v)) => match expected {
            Some((other, value)) => low < k && k <= high && other == k && value == v,
            None => false,
        },
        None => expected.is_none(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (set.has(item) == present && set.has(probe) == retained),
))]
pub(super) fn same_members<S: super::Asked<u32>>(
    set: &S, item: u32, probe: u32, present: bool, retained: bool,
) -> bool {
    set.holds(&item) == present && set.holds(&probe) == retained
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (added == !old(set).has(item)),
        forall|other: u32| #[trigger] final(set).has(other) == (old(set).has(other) || other == item),
))]
pub(super) fn compare_enter<S: Members<u32> + super::Asked<u32>>(set: &mut S, item: u32, added: bool) -> bool {
    let changed = set.enter(item);
    changed == added && set.holds(&item)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed == old(set).has(item)),
        forall|other: u32| #[trigger] final(set).has(other) == (old(set).has(other) && other != item),
))]
pub(super) fn compare_leave<S: Members<u32> + super::Asked<u32>>(set: &mut S, item: u32, removed: bool) -> bool {
    let changed = set.leave(&item);
    changed == removed && !set.holds(&item)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((displaced is None) == !old(set).has(item) && (displaced is Some ==> displaced == Some(item))),
        forall|other: u32| #[trigger] final(set).has(other) == (old(set).has(other) || other == item),
))]
pub(super) fn compare_displaced<S: Members<u32>>(set: &mut S, item: u32, displaced: Option<u32>) -> bool {
    let added = set.enter(item);
    if added { displaced.is_none() } else { displaced == Some(item) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed == (if old(set).has(item) { Some(item) } else { None })),
        forall|other: u32| #[trigger] final(set).has(other) == (old(set).has(other) && other != item),
))]
pub(super) fn compare_removed<S: Members<u32>>(set: &mut S, item: u32, removed: Option<u32>) -> bool {
    if set.leave(&item) { removed == Some(item) } else { removed.is_none() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (initial && size == 0 && first is None && last is None),
))]
pub(super) fn vacant_group(initial: bool, size: usize, first: Option<u32>, last: Option<u32>) -> bool {
    initial && first.is_none() && last.is_none() && size == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((size == 0) == (forall|item: u32| !#[trigger] set.has(item))),
))]
pub(super) fn compare_empty<S: EmptyGroup<u32>>(set: &S, size: usize) -> bool {
    set.is_none() == (size == 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == saved && live == expected && saved_size == prior_size),
))]
pub(super) fn isolated_member(
    before: bool, saved: bool, live: bool, expected: bool, prior_size: usize, saved_size: usize,
) -> bool {
    saved_size == prior_size && saved == before && live == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if cut < len { len - cut } else { 0int }),
))]
pub(super) fn suffix_length(len: usize, cut: usize) -> usize {
    if cut >= len { 0 } else { len - cut }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cut <= len && (forward is Some) == (cut < len) && forward == reversed),
))]
pub(super) fn reflected_cut(len: usize, cut: usize, forward: Option<u32>, reversed: Option<u32>) -> bool {
    if cut > len { return false; }
    forward == reversed && forward.is_some() == (cut != len)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (below + above + (if present { 1int } else { 0int }) == total),
))]
pub(super) fn rank_partition(total: usize, below: usize, above: usize, present: bool) -> bool {
    if below > total { return false; }
    let rest = total - below;
    if present { rest > 0 && above == rest - 1 } else { above == rest }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (value != 8),
))]
pub(super) fn endpoint_filter(value: u32) -> bool {
    value != 8
}

// In the endpoint fixture, zero is below the scan and the row at one fails the filter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found == (if high == u32::MAX && low < high && largest is Some {
        Some((u32::MAX, largest->Some_0))
    } else { None })),
))]
pub(super) fn filtered_endpoint(low: u32, high: u32, largest: Option<u32>, found: Option<(u32, u32)>) -> bool {
    if low >= high || high != u32::MAX { return found.is_none(); }
    found == replacement(u32::MAX, largest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if hit is Some { last == hit && hit->Some_0 >= target }
        else { last is None || last->Some_0 < target }),
))]
pub(super) fn threshold_stop(target: i32, hit: Option<i32>, last: Option<i32>) -> bool {
    match last {
        None => hit.is_none(),
        Some(key) if key < target => hit.is_none(),
        Some(_) => hit == last,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hits == (if through_count > excluded { through_count - excluded } else { 0int })),
))]
pub(super) fn time_rank_distance(through_count: usize, excluded: usize, hits: usize) -> bool {
    if excluded >= through_count { hits == 0 } else { hits == through_count - excluded }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == Some(8u32) && second is None && remaining == 0),
))]
pub(super) fn reused_alias_take(first: Option<u32>, second: Option<u32>, remaining: usize) -> bool {
    remaining == 0 && first == Some(8) && second.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed && !repeated && !highest && size == 0),
))]
pub(super) fn final_tag_take(removed: bool, repeated: bool, highest: bool, size: usize) -> bool {
    size == 0 && removed && !highest && !repeated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (common + live_only == live && common + saved_only == saved),
))]
pub(super) fn fork_overlap(live: usize, saved: usize, live_only: usize, saved_only: usize, common: usize) -> bool {
    common <= live && common <= saved && live_only == live - common && saved_only == saved - common
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == other_first && last == other_last && (first is Some) == (last is Some)
        && (first is Some && last is Some ==> first->Some_0 <= last->Some_0)),
))]
pub(super) fn same_extremes(
    first: Option<u32>, last: Option<u32>, other_first: Option<u32>, other_last: Option<u32>,
) -> bool {
    if first != other_first || last != other_last { return false; }
    match (first, last) {
        (Some(low), Some(high)) => low <= high,
        (None, None) => true,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if first is Some && first->Some_0.1 % 2 == 1 { odd == first }
        else if second is Some && second->Some_0.1 % 2 == 1 { first is Some && odd == second }
        else if second is None { odd is None }
        else { first is Some && (odd is None || second->Some_0.0 < odd->Some_0.0) }),
))]
pub(super) fn odd_prefix(
    first: Option<(u32, u32)>, second: Option<(u32, u32)>, odd: Option<(u32, u32)>,
) -> bool {
    let value = match first {
        Some((_, v)) => v,
        None => return second.is_none() && odd.is_none(),
    };
    if value % 2 == 1 { return odd == first; }
    let (key, next) = match second {
        Some(row) => row,
        None => return odd.is_none(),
    };
    if next % 2 == 1 { return odd == second; }
    match odd { Some((later, _)) => key < later, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cut <= len && (first is Some) == (cut > 0) && (last is Some) == (cut > 0)
        && (cut == 1 ==> first == last) && (cut > 1 ==> first->Some_0 < last->Some_0)),
))]
pub(super) fn prefix_ends(len: usize, cut: usize, first: Option<u32>, last: Option<u32>) -> bool {
    if cut > len { return false; }
    match (first, last) {
        (None, None) => cut == 0,
        (Some(a), Some(b)) => (cut == 1 && a == b) || (cut > 1 && a < b),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((odd is Some && even is Some) ==> (second is Some
        && (second->Some_0 <= odd->Some_0 || second->Some_0 <= even->Some_0)
        && odd != even)),
))]
pub(super) fn parity_separation(odd: Option<u32>, even: Option<u32>, second: Option<u32>) -> bool {
    match (odd, even, second) {
        (Some(a), Some(b), Some(k)) => a != b && (k <= a || k <= b),
        (Some(_), Some(_), None) => false,
        _ => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (visited <= total && (last is Some) == (visited > 0)
        && (last is Some ==> last->Some_0 <= high && (last->Some_0 == high ==> visited == total))),
))]
pub(super) fn threshold_exhaustion(total: usize, visited: usize, last: Option<i32>, high: i32) -> bool {
    match last {
        None => visited == 0,
        Some(key) => visited > 0 && visited <= total && (key < high || (key == high && visited == total)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (after == before + (if displaced is Some { 0int } else { 1int })
        && (displaced is Some ==> before > 0)),
))]
pub(super) fn write_size(before: usize, after: usize, displaced: Option<u32>) -> bool {
    match displaced {
        Some(_) => before != 0 && after == before,
        None => after > 0 && after - 1 == before,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live == restored && (first is Some) == (live > 0) && (last is Some) == (live > 0)
        && (live == 1 ==> first == last) && (live > 1 ==> first->Some_0 < last->Some_0)),
))]
pub(super) fn fork_extents(live: usize, restored: usize, first: Option<u32>, last: Option<u32>) -> bool {
    live == restored && prefix_ends(live, restored, first, last)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count == (if through < 0 { 1int } else if through < i64::MAX { 2int } else { 3int })),
))]
pub(super) fn instant_rank(through: i64, count: usize) -> bool {
    if through == i64::MAX { count == 3 } else if through >= 0 { count == 2 } else { count == 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lower == rank && lower + upper == total && upper > 0 && first == Some(key)),
))]
pub(super) fn split_at_rank(
    total: usize, rank: usize, lower: usize, upper: usize, first: Option<u32>, key: u32,
) -> bool {
    lower == rank && lower < total && upper == total - lower && first == Some(key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (previous == Some(8u32) && current == Some(9u32) && saved == previous && count == 1),
))]
pub(super) fn alias_overwrite(
    previous: Option<u32>, current: Option<u32>, saved: Option<u32>, count: usize,
) -> bool {
    count == 1 && saved == Some(8) && previous == saved && current == Some(9)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (added && removed && !original && sibling && count == 1),
))]
pub(super) fn tag_siblings(added: bool, removed: bool, original: bool, sibling: bool, count: usize) -> bool {
    count == 1 && sibling && !original && added && removed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed && saved_empty && live_empty && saved == 0 && live == 0),
))]
pub(super) fn group_last_fork(
    removed: bool, saved_empty: bool, live_empty: bool, saved: usize, live: usize,
) -> bool {
    saved == 0 && live == 0 && removed && live_empty && saved_empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == after + (if removed is Some { 1int } else { 0int })
        && (removed is Some ==> removed == Some(item))),
))]
pub(super) fn removal_size(before: usize, after: usize, removed: Option<u32>, item: u32) -> bool {
    match removed {
        Some(value) => value == item && before > 0 && before - 1 == after,
        None => before == after,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (low == Some(0u32) && high == Some(u32::MAX) && size == 3 && remainder == 0),
))]
pub(super) fn rejoined_extremes(low: Option<u32>, high: Option<u32>, size: usize, remainder: usize) -> bool {
    remainder == 0 && size == 3 && high == Some(u32::MAX) && low == Some(0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == (0u32, 7u32, 0u32),
        out@[1] == (u32::MAX, 9u32, 0u32),
        out@[2] == (1u32, 8u32, u32::MAX),
        out@[3] == (0u32, 10u32, 1u32),
))]
pub(super) fn endpoint_writes() -> [(u32, u32, u32); 4] {
    [(0, 7, 0), (u32::MAX, 9, 0), (1, 8, u32::MAX), (0, 10, 1)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == (0u32, 1u32),
        out@[1] == (1u32, u32::MAX),
        out@[2] == (0u32, u32::MAX),
))]
pub(super) fn endpoint_intervals() -> [(u32, u32); 3] {
    [(0, 1), (1, u32::MAX), (0, u32::MAX)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == u32::MAX,
        out@[1] == u32::MAX,
        out@[2] == 0u32,
        out@[3] == 1u32,
))]
pub(super) fn endpoint_takes() -> [u32; 4] {
    [u32::MAX, u32::MAX, 0, 1]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == 0u32,
        out@[1] == u32::MAX,
        out@[2] == 0u32,
        out@[3] == 1u32,
        out@[4] == u32::MAX,
))]
pub(super) fn endpoint_entries() -> [u32; 5] {
    [0, u32::MAX, 0, 1, u32::MAX]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == 0u32,
        out@[1] == 0u32,
        out@[2] == u32::MAX,
        out@[3] == 1u32,
        out@[4] == 1u32,
))]
pub(super) fn endpoint_removals() -> [u32; 5] {
    [0, 0, u32::MAX, 1, 1]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((step == 0 && prior == None && size == 1)
        || (step == 1 && prior == None && size == 2)
        || (step == 2 && prior == None && size == 3)
        || (step == 3 && prior == Some(7u32) && size == 3)),
))]
pub(super) fn endpoint_write_result(step: usize, prior: Option<u32>, size: usize) -> bool {
    match step {
        0 => size == 1 && prior.is_none(),
        1 => size == 2 && prior.is_none(),
        2 => size == 3 && prior.is_none(),
        3 => size == 3 && prior == Some(7),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((step == 0 && prior == Some(9u32) && size == 2)
        || (step == 1 && prior == None && size == 2)
        || (step == 2 && prior == Some(10u32) && size == 1)
        || (step == 3 && prior == Some(8u32) && size == 0)),
))]
pub(super) fn endpoint_take_result(step: usize, prior: Option<u32>, size: usize) -> bool {
    match step {
        0 => size == 2 && prior == Some(9),
        1 => size == 2 && prior.is_none(),
        2 => size == 1 && prior == Some(10),
        3 => size == 0 && prior == Some(8),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((step == 0 && prior == None && size == 1)
        || (step == 1 && prior == None && size == 2)
        || (step == 2 && prior == Some(0u32) && size == 2)
        || (step == 3 && prior == None && size == 3)
        || (step == 4 && prior == Some(u32::MAX) && size == 3)),
))]
pub(super) fn endpoint_entry_result(step: usize, prior: Option<u32>, size: usize) -> bool {
    match step {
        0 => size == 1 && prior.is_none(),
        1 => size == 2 && prior.is_none(),
        2 => size == 2 && prior == Some(0),
        3 => size == 3 && prior.is_none(),
        4 => size == 3 && prior == Some(u32::MAX),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((step == 0 && prior == Some(0u32) && size == 2)
        || (step == 1 && prior == None && size == 2)
        || (step == 2 && prior == Some(u32::MAX) && size == 1)
        || (step == 3 && prior == Some(1u32) && size == 0)
        || (step == 4 && prior == None && size == 0)),
))]
pub(super) fn endpoint_removal_result(step: usize, prior: Option<u32>, size: usize) -> bool {
    match step {
        0 => size == 2 && prior == Some(0),
        1 => size == 2 && prior.is_none(),
        2 => size == 1 && prior == Some(u32::MAX),
        3 => size == 0 && prior == Some(1),
        4 => size == 0 && prior.is_none(),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (zero == Some(10u32) && middle == Some(8u32) && top == Some(9u32) && size == 3),
))]
pub(super) fn endpoint_snapshot(zero: Option<u32>, middle: Option<u32>, top: Option<u32>, size: usize) -> bool {
    size == 3 && top == Some(9) && middle == Some(8) && zero == Some(10)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (step < 4 && low < high && count ==
        (if step >= 1 && high == u32::MAX { 1int } else { 0int })
        + (if step >= 2 && low == 0 && high >= 1 { 1int } else { 0int })),
))]
pub(super) fn endpoint_interval_count(step: usize, low: u32, high: u32, count: usize) -> bool {
    let top: usize = if step > 0 && high == u32::MAX { 1 } else { 0 };
    let middle: usize = if step > 1 && low == 0 && high > 0 { 1 } else { 0 };
    step < 4 && low < high && count == top + middle
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (step < 5 && !zero && middle == (step <= 2) && top == (step <= 1)),
))]
pub(super) fn endpoint_survivors(step: usize, zero: bool, middle: bool, top: bool) -> bool {
    !zero && top == (step < 2) && middle == (step < 3) && step < 5
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == (1i32, 10i32),
        out@[1] == (2i32, 20i32),
        out@[2] == (3i32, 30i32),
        out@[3] == (4i32, 40i32),
))]
pub(super) fn scan_rows() -> [(i32, i32); 4] {
    [(1, 10), (2, 20), (3, 30), (4, 40)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == (i64::MIN, 1i32),
        out@[1] == (0i64, 2i32),
        out@[2] == (i64::MAX, 3i32),
))]
pub(super) fn instant_rows() -> [(i64, i32); 3] {
    [(i64::MIN, 1), (0, 2), (i64::MAX, 3)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == 11u32,
        out@[1] == u32::MAX,
        out@[2] == 0u32,
))]
pub(super) fn extreme_items() -> [u32; 3] {
    [11, u32::MAX, 0]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == (7u32, 9u32),
        out@[1] == (3u32, 8u32),
        out@[2] == (7u32, 5u32),
        out@[3] == (1u32, 3u32),
))]
pub(super) fn duplicate_rows() -> [(u32, u32); 4] {
    [(7, 9), (3, 8), (7, 5), (1, 3)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == (7u32, 9u32),
        out@[1] == (3u32, 8u32),
))]
pub(super) fn stale_rows() -> [(u32, u32); 2] {
    [(7, 9), (3, 8)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == (7u32, 10u32),
        out@[1] == (3u32, 8u32),
))]
pub(super) fn edited_rows() -> [(u32, u32); 2] {
    [(7, 10), (3, 8)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (current, following) {
        (_, None) => true,
        (None, Some(_)) => false,
        (Some(a), Some(b)) => if ascending { a < b } else { a > b },
    }),
))]
pub(super) fn neighbor_keys(current: Option<u32>, following: Option<u32>, ascending: bool) -> bool {
    match (current, following) {
        (_, None) => true,
        (Some(a), Some(b)) => if ascending { b > a } else { b < a },
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == (if total == 0 { 0int } else { 1int })
        && first <= threshold && threshold <= exact && exact <= total),
))]
pub(super) fn scan_prefix(first: usize, threshold: usize, exact: usize, total: usize) -> bool {
    first == (if total == 0 { 0 } else { 1 }) && first <= threshold && threshold <= exact && exact <= total
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (step < 4 && zero == Some(if step == 3 { 10u32 } else { 7u32 })
        && middle == (if step >= 2 { Some(8u32) } else { None })
        && top == (if step >= 1 { Some(9u32) } else { None })),
))]
pub(super) fn endpoint_values(step: usize, zero: Option<u32>, middle: Option<u32>, top: Option<u32>) -> bool {
    step <= 3 && zero == Some(if step < 3 { 7 } else { 10 })
        && middle == (if step < 2 { None } else { Some(8) })
        && top == (if step == 0 { None } else { Some(9) })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (step < 4 && top == None && zero == (if step < 2 { Some(10u32) } else { None })
        && middle == (if step < 3 { Some(8u32) } else { None })),
))]
pub(super) fn remaining_values(step: usize, zero: Option<u32>, middle: Option<u32>, top: Option<u32>) -> bool {
    step <= 3 && top.is_none() && middle == (if step == 3 { None } else { Some(8) })
        && zero == (if step >= 2 { None } else { Some(10) })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before + (if written is Some { 1int } else { 0int })
        == after + (if held is Some { 1int } else { 0int })),
))]
pub(super) fn edit_extent(before: usize, after: usize, held: Option<u32>, written: Option<u32>) -> bool {
    match (held, written) {
        (None, Some(_)) => after > 0 && after - 1 == before,
        (Some(_), None) => before > 0 && before - 1 == after,
        _ => before == after,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (excluded == (match after {
        None => 0int,
        Some(t) => if t < 0 { 1int } else if t == i64::MAX { 3int } else { 2int },
    })),
))]
pub(super) fn excluded_instants(after: Option<i64>, excluded: usize) -> bool {
    match after {
        None => excluded == 0,
        Some(t) => instant_rank(t, excluded),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (right == Some(key) && (if key == 0 { left == None }
        else { left is Some && left->Some_0 + 1 == key })),
))]
pub(super) fn split_neighbors(key: u32, left: Option<u32>, right: Option<u32>) -> bool {
    right == Some(key) && (if key == 0 { left.is_none() } else { left == Some(key - 1) })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live == Some(7u32) && saved == Some(6u32)
        && original == Some(5u32) && sibling == None),
))]
pub(super) fn alias_versions(live: Option<u32>, saved: Option<u32>, original: Option<u32>, sibling: Option<u32>) -> bool {
    original == Some(5) && saved == Some(6) && live == Some(7) && sibling.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == (if first { 1int } else { 0int }) + (if second { 1int } else { 0int })
        + (if other { 1int } else { 0int })),
))]
pub(super) fn tag_extent(size: usize, first: bool, second: bool, other: bool) -> bool {
    let aliases: usize = if first && second { 2 } else if first || second { 1 } else { 0 };
    size == aliases + (if other { 1 } else { 0 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (common <= live && common <= saved
        && live + saved == union + common),
))]
pub(super) fn union_extent(live: usize, saved: usize, common: usize, union: usize) -> bool {
    common <= live && common <= saved && union >= saved && union - saved == live - common
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (step < 5 && zero && middle == (step >= 3) && top == (step >= 1)),
))]
pub(super) fn entered_items(step: usize, zero: bool, middle: bool, top: bool) -> bool {
    zero && top == (step != 0) && middle == (step > 2) && step <= 4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live == 1 && saved == 1 && !live_zero && saved_zero && live_one && !saved_one),
))]
pub(super) fn disjoint_singletons(live: usize, saved: usize, live_zero: bool, saved_zero: bool, live_one: bool, saved_one: bool) -> bool {
    live_one && saved_zero && !saved_one && !live_zero && live == 1 && saved == live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed == Some(0u32) && remaining == 2 && next == Some(11u32) && last == Some(u32::MAX)),
))]
pub(super) fn popped_minimum(removed: Option<u32>, next: Option<u32>, last: Option<u32>, remaining: usize) -> bool {
    remaining == 2 && last == Some(u32::MAX) && next == Some(11) && removed == Some(0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (through == lower + (if present { 1int } else { 0int })),
))]
pub(super) fn singleton_ranks(present: bool, lower: usize, through: usize) -> bool {
    through >= lower && through - lower == (if present { 1 } else { 0 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key < pivot || (inclusive && key == pivot)),
))]
pub(super) fn rank_prefix(key: u32, pivot: u32, inclusive: bool) -> bool {
    if inclusive { key <= pivot } else { key < pivot }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if present { floor == Some(pivot) && ceiling == Some(pivot) } else {
        (floor is Some ==> floor->Some_0 < pivot) && (ceiling is Some ==> pivot < ceiling->Some_0)
    }),
))]
pub(super) fn rank_window(pivot: u32, floor: Option<u32>, ceiling: Option<u32>, present: bool) -> bool {
    if present { return floor == Some(pivot) && ceiling == Some(pivot); }
    let lower = match floor { Some(k) => k < pivot, None => true };
    let upper = match ceiling { Some(k) => pivot < k, None => true };
    lower && upper
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((key is Some) == (skip < len) && (next is Some) == (skip + 1 < len)
        && (next is Some ==> key is Some && key->Some_0 < next->Some_0)),
))]
pub(super) fn skip_gap(len: usize, skip: usize, key: Option<u32>, next: Option<u32>) -> bool {
    if skip >= len { return key.is_none() && next.is_none(); }
    match (key, next) {
        (Some(k), Some(n)) => len - skip > 1 && k < n,
        (Some(_), None) => len - skip == 1,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lo < key && key <= hi && key < target),
))]
pub(super) fn before_threshold(lo: i32, hi: i32, key: i32, target: i32) -> bool {
    key < target && lo < key && key <= hi
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (visits == below + (if hit is Some { 1int } else { 0int })),
))]
pub(super) fn threshold_rank(below: usize, visits: usize, hit: Option<i32>) -> bool {
    if hit.is_some() { visits > 0 && visits - 1 == below } else { visits == below }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (high == low + count),
))]
pub(super) fn interval_ranks(low: usize, high: usize, count: usize) -> bool {
    high >= low && high - low == count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (detached == below && through == detached + (if held is Some { 1int } else { 0int })),
))]
pub(super) fn detached_ranks(below: usize, through: usize, detached: usize, held: Option<u32>) -> bool {
    below == detached && singleton_ranks(held.is_some(), detached, through)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if excluded < through { selected is Some && first == selected } else { first == None }),
))]
pub(super) fn instant_at_rank(excluded: usize, through: usize, selected: Option<i64>, first: Option<i64>) -> bool {
    if through <= excluded { first.is_none() } else { first.is_some() && selected == first }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == below && right == above + (if present { 1int } else { 0int })),
))]
pub(super) fn split_ranks(below: usize, above: usize, left: usize, right: usize, present: bool) -> bool {
    left == below && singleton_ranks(present, above, right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == live && saved_value == Some(1u32) && live_value == Some(2u32)),
))]
pub(super) fn alias_rank(saved: usize, live: usize, saved_value: Option<u32>, live_value: Option<u32>) -> bool {
    saved_value == Some(1) && live_value == Some(2) && live == saved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (after_below == below && through == below + (if present { 1int } else { 0int })
        && after_through == below + (if removing { 0int } else { 1int })),
))]
pub(super) fn edit_ranks(
    below: usize, after_below: usize, through: usize, after_through: usize, present: bool, removing: bool,
) -> bool {
    below == after_below && singleton_ranks(present, below, through)
        && singleton_ranks(!removing, after_below, after_through)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == after + 1 && !original && !alias && sibling),
))]
pub(super) fn tag_removal(before: usize, after: usize, original: bool, alias: bool, sibling: bool) -> bool {
    before > 0 && before - 1 == after && !original && !alias && sibling
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (union == live_only + saved_only + common),
))]
pub(super) fn union_parts(live_only: usize, saved_only: usize, common: usize, union: usize) -> bool {
    union >= common && interval_ranks(live_only, union - common, saved_only)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((item == 0 || item == 1 || item == u32::MAX)
        && below == (if zero && item > 0 { 1int } else { 0int }) + (if one && item > 1 { 1int } else { 0int })),
))]
pub(super) fn endpoint_rank(item: u32, zero: bool, one: bool, below: usize) -> bool {
    let first = if zero { 1usize } else { 0 };
    match item {
        0 => below == 0,
        1 => below == first,
        u32::MAX => below == first + (if one { 1 } else { 0 }),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (zero && one == !same && size == (if same { 1int } else { 2int })),
))]
pub(super) fn singleton_union(same: bool, size: usize, zero: bool, one: bool) -> bool {
    zero && if same { !one && size == 1 } else { one && size == 2 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == after + 2 && after == 1 && low is Some && middle is Some && high is Some
        && low->Some_0 < middle->Some_0 && middle->Some_0 < high->Some_0),
))]
pub(super) fn pop_ranks(before: usize, after: usize, low: Option<u32>, middle: Option<u32>, high: Option<u32>) -> bool {
    match (low, middle, high) {
        (Some(a), Some(b), Some(c)) => before == 3 && after == 1 && a < b && b < c,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cut <= len && prefix.0 <= cut && (prefix.1 is Some ==> cut <= prefix.1->Some_0)
        && suffix.0 <= len - cut && (suffix.1 is Some ==> len - cut <= suffix.1->Some_0)),
))]
pub(super) fn cut_hints(
    len: usize, cut: usize, prefix: (usize, Option<usize>), suffix: (usize, Option<usize>),
) -> bool {
    cut <= len && walk_hint(cut, 0, prefix) && walk_hint(len, cut, suffix)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cut <= len && (before is Some) == (cut > 0) && (after is Some) == (cut < len)
        && (before is Some && after is Some ==> before->Some_0 > after->Some_0)),
))]
pub(super) fn reverse_cut_order(cut: usize, len: usize, before: Option<u32>, after: Option<u32>) -> bool {
    if cut > len || before.is_some() != (cut > 0) || after.is_some() != (cut < len) { return false; }
    match (before, after) { (Some(a), Some(b)) => a > b, _ => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (used <= endpoints && endpoints <= consumed && consumed <= len
        && (used == len <==> skip + 1 >= len) && (endpoints == len <==> skip + 3 >= len)
        && (consumed == len <==> skip + 4 >= len)),
))]
pub(super) fn skip_progress(len: usize, skip: usize, used: usize, endpoints: usize, consumed: usize) -> bool {
    used <= endpoints && endpoints <= consumed && consumed <= len
        && ((used == len) == (len <= 1 || skip >= len - 1))
        && ((endpoints == len) == (len <= 3 || skip >= len - 3))
        && ((consumed == len) == (len <= 4 || skip >= len - 4))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lower <= through && through <= total && (previous is Some) == (lower > 0)
        && (following is Some) == (through < total) && (previous is Some ==> previous->Some_0 < key)
        && (following is Some ==> key < following->Some_0)),
))]
pub(super) fn singleton_neighbors(
    key: u32, previous: Option<u32>, following: Option<u32>, lower: usize, through: usize, total: usize,
) -> bool {
    let left = match previous { Some(k) => lower > 0 && k < key, None => lower == 0 };
    let right = match following { Some(k) => through < total && key < k, None => through == total };
    lower <= through && through <= total && left && right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((found == (rejected > 0)) && accepted == (if found { 1int } else { 0int })),
))]
pub(super) fn scan_opening(accepted: usize, rejected: usize, found: bool) -> bool {
    if found { rejected > 0 && accepted == 1 } else { rejected == 0 && accepted == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (visits + later == total && (if found { visits > 0 } else { later == 0 })),
))]
pub(super) fn threshold_remainder(total: usize, visits: usize, found: bool, later: usize) -> bool {
    visits <= total && total - visits == later && if found { visits > 0 } else { later == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lo < key && key <= hi && hit is Some && hit->Some_0 < key),
))]
pub(super) fn after_scan_hit(lo: i32, hi: i32, hit: Option<i32>, key: i32) -> bool {
    match hit { Some(k) => key > k && key > lo && key <= hi, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key != 1),
))]
pub(super) fn endpoint_candidate(key: u32) -> bool {
    key == 0 || key > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (first, last) {
        (None, None) => count == 0,
        (Some(a), Some(b)) => (count == 1 && a == b) || (count == 2 && a < b),
        _ => false,
    }),
))]
pub(super) fn endpoint_span(count: usize, first: Option<u32>, last: Option<u32>) -> bool {
    match (first, last) {
        (Some(a), Some(b)) => if a == b { count == 1 } else { a < b && count == 2 },
        (None, None) => count == 0,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (failure == (if stale { Some(0u32) } else { None })),
))]
pub(super) fn history_origin(failure: Option<u32>, stale: bool) -> bool {
    match failure { Some(key) => stale && key == 0, None => !stale }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (detached == greater && original == greater + (if held is Some { 1int } else { 0int })),
))]
pub(super) fn detached_suffix(held: Option<u32>, original: usize, detached: usize, greater: usize) -> bool {
    detached == greater && singleton_ranks(held.is_some(), greater, original)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if hits == 0 { last is None } else { hits <= through && selected is Some && selected == last }),
))]
pub(super) fn time_last_rank(hits: usize, through: usize, selected: Option<i64>, last: Option<i64>) -> bool {
    if hits == 0 { return last.is_none(); }
    through >= hits && last.is_some() && last == selected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left is None && right == held && original == held),
))]
pub(super) fn split_payload(
    held: Option<u32>, left: Option<u32>, right: Option<u32>, original: Option<u32>,
) -> bool {
    left.is_none() && right == original && original == held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == size && live == size && size == 1),
))]
pub(super) fn alias_suffix(saved: usize, live: usize, size: usize) -> bool {
    saved == 1 && live == saved && size == live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if changed { if insertion { after == before + 1 } else { before == after + 1 } }
        else { before == after }),
))]
pub(super) fn tag_delta(before: usize, after: usize, changed: bool, insertion: bool) -> bool {
    if insertion { singleton_ranks(changed, before, after) } else { singleton_ranks(changed, after, before) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (in_other != exclusive),
))]
pub(super) fn fork_filter(in_other: bool, exclusive: bool) -> bool {
    if exclusive { !in_other } else { in_other }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == (if zero { 1int } else { 0int }) + (if one { 1int } else { 0int })
        + (if top { 1int } else { 0int })),
))]
pub(super) fn endpoint_members(size: usize, zero: bool, one: bool, top: bool) -> bool {
    let low = (if zero { 1usize } else { 0 }) + (if one { 1 } else { 0 });
    singleton_ranks(top, low, size)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == Some(0u32) && last == (if equal { Some(0u32) } else { Some(1u32) })),
))]
pub(super) fn union_edges(equal: bool, first: Option<u32>, last: Option<u32>) -> bool {
    first == Some(0) && if equal { last == first } else { last == Some(1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == after + 1 && removed is Some && (next is Some) == (after > 0)
        && (next is Some ==> if minimum { removed->Some_0 < next->Some_0 } else { next->Some_0 < removed->Some_0 })),
))]
pub(super) fn pop_step(
    before: usize, after: usize, removed: Option<u32>, next: Option<u32>, minimum: bool,
) -> bool {
    if before == 0 || before - 1 != after { return false; }
    match (removed, next) {
        (Some(a), Some(b)) => after > 0 && if minimum { a < b } else { b < a },
        (Some(_), None) => after == 0,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (counts == (len, len, len)),
))]
pub(super) fn overshoot(len: usize, counts: (usize, usize, usize)) -> bool {
    counts.0 == len && counts.1 == len && counts.2 == len
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (remaining == opposite && (if skip < len { remaining + skip + 1 == len } else { remaining == 0 })),
))]
pub(super) fn cursor_balance(len: usize, skip: usize, remaining: usize, opposite: usize) -> bool {
    remaining == opposite && remaining == if skip < len { len - skip - 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((current is Some) == (skip < len) && (previous is Some) == (skip + 1 < len)
        && (previous is Some ==> previous->Some_0 < current->Some_0)),
))]
pub(super) fn reverse_neighbor(len: usize, skip: usize, current: Option<u32>, previous: Option<u32>) -> bool {
    match (current, previous) {
        (Some(k), Some(p)) => skip < len && len - skip > 1 && p < k,
        (Some(_), None) => skip < len && len - skip == 1,
        (None, None) => skip >= len,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (below <= through && through <= below + 1
        && hit == (if below == through { None } else { Some(key) })
        && (if below == through { selected is Some ==> key < selected->Some_0 } else { selected == hit })),
))]
pub(super) fn singleton_position(
    key: u32, below: usize, through: usize, selected: Option<u32>, hit: Option<u32>,
) -> bool {
    if below == through {
        return hit.is_none() && match selected { Some(k) => key < k, None => true };
    }
    below < through && through - below == 1 && hit == Some(key) && selected == hit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (fourth is Some ==> first is Some && first->Some_0 + 3 <= fourth->Some_0),
))]
pub(super) fn page_distance(first: Option<u32>, fourth: Option<u32>) -> bool {
    match (first, fourth) {
        (Some(a), Some(b)) => a < b && b - a >= 3,
        (_, None) => true,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == after && equal && held is Some && observed == held),
))]
pub(super) fn refused_duplicate(
    before: usize, after: usize, equal: bool, held: Option<u32>, observed: Option<u32>,
) -> bool {
    equal && before == after && observed.is_some() && observed == held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match last { None => visited == 0, Some(k) => visited > 0 && lo as int + visited == k }),
))]
pub(super) fn scan_last_rank(lo: i32, visited: usize, last: Option<i32>) -> bool {
    match last {
        None => visited == 0,
        Some(k) => visited > 0 && k as i128 - lo as i128 == visited as i128,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit { None => next is None, Some(k) => k <= hi
        && (if k == hi { next is None } else { next is Some && next->Some_0 == k + 1 }) }),
))]
pub(super) fn scan_successor(hit: Option<i32>, next: Option<i32>, hi: i32) -> bool {
    match (hit, next) {
        (None, None) => true,
        (Some(k), None) => k == hi,
        (Some(k), Some(n)) => k < hi && n == k + 1,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (first, last) { (None, None) => true, (Some(a), Some(b)) => low < a && a <= b && b <= high, _ => false }),
))]
pub(super) fn interval_edges(low: u32, high: u32, first: Option<u32>, last: Option<u32>) -> bool {
    match (first, last) {
        (Some(a), Some(b)) => a > low && b >= a && high >= b,
        (None, None) => true,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved is Some && (removed is Some ==> removed == saved)
        && (removed is None ==> key == u32::MAX && remaining == 2)),
))]
pub(super) fn snapshot_take(key: u32, saved: Option<u32>, removed: Option<u32>, remaining: usize) -> bool {
    saved.is_some() && match removed {
        Some(_) => removed == saved,
        None => key == u32::MAX && remaining == 2,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank <= len && (previous is Some) == (rank > 0) && (next is Some) == (rank < len)
        && (previous is Some ==> previous->Some_0 < key) && (next is Some ==> key < next->Some_0)),
))]
pub(super) fn detached_neighbors(
    key: u32, rank: usize, len: usize, previous: Option<u32>, next: Option<u32>,
) -> bool {
    let left = match previous { Some(k) => rank > 0 && k < key, None => rank == 0 };
    let right = match next { Some(k) => rank < len && k > key, None => rank == len };
    left && right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hits { 0 => first is None && second is None && last is None && previous is None,
        1 => first is Some && first == last && second is None && previous is None,
        2 => first is Some && second is Some && first == previous && second == last,
        3 => first == Some(i64::MIN) && second == Some(0i64) && previous == second && last == Some(i64::MAX),
        _ => false }),
))]
pub(super) fn time_reverse_pair(
    hits: usize, first: Option<i64>, second: Option<i64>, last: Option<i64>, previous: Option<i64>,
) -> bool {
    match hits {
        0 => first.is_none() && second.is_none() && last.is_none() && previous.is_none(),
        1 => first.is_some() && first == last && second.is_none() && previous.is_none(),
        2 => first.is_some() && second.is_some() && first == previous && second == last,
        3 => first == Some(i64::MIN) && second == Some(0) && previous == second && last == Some(i64::MAX),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == left && after == right
        && (left is Some && right is Some ==> (left->Some_0).0 < (right->Some_0).0)),
))]
pub(super) fn split_seam(
    before: Option<(u32, u32)>, after: Option<(u32, u32)>, left: Option<(u32, u32)>, right: Option<(u32, u32)>,
) -> bool {
    let ordered = match (left, right) { (Some(a), Some(b)) => a.0 < b.0, _ => true };
    ordered && left == before && right == after
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (below + suffix == len && suffix > 0 && selected is Some && selected == held),
))]
pub(super) fn alias_position(
    below: usize, suffix: usize, len: usize, selected: Option<u32>, held: Option<u32>,
) -> bool {
    below < len && suffix == len - below && held.is_some() && selected == held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((previous is Some ==> previous->Some_0 < item)
        && (if removing { at_rank is Some ==> item < at_rank->Some_0 } else { at_rank == Some(item) })),
))]
pub(super) fn set_edit_position(item: u32, removing: bool, at_rank: Option<u32>, previous: Option<u32>) -> bool {
    let lower = match previous { Some(k) => k < item, None => true };
    lower && if removing {
        match at_rank { Some(k) => item < k, None => true }
    } else { at_rank == Some(item) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 1 && added && alias && original && !sibling),
))]
pub(super) fn tag_reentry(added: bool, size: usize, original: bool, alias: bool, sibling: bool) -> bool {
    added && original && alias && !sibling && size == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == 1 && after == before && displaced && equal),
))]
pub(super) fn borrowed_displacement(before: usize, after: usize, displaced: bool, equal: bool) -> bool {
    displaced && equal && before == after && after == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tree == shared && native == shared && equal && present == inserting && (present ==> tree > 0)),
))]
pub(super) fn set_adapter_state(
    tree: usize, native: usize, shared: usize, equal: bool, present: bool, inserting: bool,
) -> bool {
    equal && tree == native && native == shared && inserting == present && (!present || tree > 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prior == current && current <= after && before == after + (if removed { 1int } else { 0int })),
))]
pub(super) fn set_snapshot_rank(before: usize, after: usize, removed: bool, prior: usize, current: usize) -> bool {
    prior == current && current <= after && after <= before && before - after == if removed { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == 1 && right == 1 && combined == (if equal { 1int } else { 2int })),
))]
pub(super) fn union_snapshot(left: usize, right: usize, combined: usize, equal: bool) -> bool {
    left == 1 && right == 1 && if equal { combined == 1 } else { combined == 2 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (remaining == 0 && low is Some && last is Some && high is Some
        && low->Some_0 < last->Some_0 && last->Some_0 < high->Some_0),
))]
pub(super) fn pop_order(low: Option<u32>, high: Option<u32>, last: Option<u32>, remaining: usize) -> bool {
    match (low, high, last) {
        (Some(a), Some(b), Some(c)) => remaining == 0 && a < c && c < b,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (*row.0, *row.1),
))]
pub(super) fn copy_row(row: (&u32, &u32)) -> (u32, u32) {
    let (key, value) = row;
    (*key, *value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match row { Some(pair) => Some(pair.0), None => None }),
))]
pub(super) fn row_key(row: Option<(u32, u32)>) -> Option<u32> {
    match row { Some((key, _)) => Some(key), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((after is Some ==> after->Some_0 < row.0)
        && (through is Some ==> row.0 <= through->Some_0) && (!odd || row.1 % 2 == 1)),
))]
pub(super) fn page_member(row: (u32, u32), after: Option<u32>, through: Option<u32>, odd: bool) -> bool {
    in_range(row.0, after, through) && passes_filter(row.1, odd)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank < rows@.len() { hit == Some(rows@[rank as int]) } else { hit is None }),
))]
pub(super) fn page_at(rows: &[(u32, u32)], rank: usize, hit: Option<(u32, u32)>) -> bool {
    if rank >= rows.len() { return hit.is_none(); }
    hit == Some(rows[rank])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hits[0] == (if rows@.len() > 0 { Some(rows@[0]) } else { None })
        && hits[1] == (if rows@.len() > 1 { Some(rows@[1]) } else { None })
        && hits[2] == (if rows@.len() > 2 { Some(rows@[2]) } else { None })
        && hits[3] == (if rows@.len() > 3 { Some(rows@[3]) } else { None })),
))]
pub(super) fn page_prefix(rows: &[(u32, u32)], hits: [Option<(u32, u32)>; 4]) -> bool {
    page_at(rows, 0, hits[0]) && page_at(rows, 1, hits[1])
        && page_at(rows, 2, hits[2]) && page_at(rows, 3, hits[3])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rows@.len() == 0 { last is None } else { last == Some(rows@[rows@.len() - 1]) }),
))]
pub(super) fn page_tail(rows: &[(u32, u32)], last: Option<(u32, u32)>) -> bool {
    if rows.is_empty() { last.is_none() } else { page_at(rows, rows.len() - 1, last) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (total == odds + evens && selected == (if odd { odds } else { total })),
))]
pub(super) fn parity_counts(total: usize, odds: usize, evens: usize, odd: bool, selected: usize) -> bool {
    odds <= total && total - odds == evens && selected == if odd { odds } else { total }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == (visited < 4 && lo < key <= hi && key as int == lo as int + visited + 1
        && 1 <= key <= 4 && value == 10 * key),
        out is Some ==> (out->Some_0).0 == visited + 1 && !(out->Some_0).1,
))]
pub(super) fn reject_step(lo: i32, hi: i32, visited: usize, key: i32, value: i32) -> Option<(usize, bool)> {
    match checked_visit(lo, hi, visited, key, value) {
        Some(next) => Some((next, false)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == (visited < 4 && lo < key <= hi && key as int == lo as int + visited + 1
        && 1 <= key <= 4 && value == 10 * key),
        out is Some ==> (out->Some_0).0 == visited + 1 && (out->Some_0).1 == (key == target),
))]
pub(super) fn exact_step(
    lo: i32, hi: i32, visited: usize, key: i32, value: i32, target: i32,
) -> Option<(usize, bool)> {
    match checked_visit(lo, hi, visited, key, value) {
        Some(next) => Some((next, scan_target(key, target))),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == (visited < 4),
        out is Some ==> (out->Some_0).0 == visited + 1 && (out->Some_0).1 == (key >= target),
))]
pub(super) fn threshold_step(visited: usize, key: i32, target: i32) -> Option<(usize, bool)> {
    match next_trace_count(visited) {
        Some(next) => Some((next, at_threshold(key, target))),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live == common + live_only && saved == common + saved_only
        && union == live_only + saved_only + common),
))]
pub(super) fn fork_counts(
    live: usize, saved: usize, live_only: usize, saved_only: usize, common: usize, union: usize,
) -> bool {
    fork_overlap(live, saved, live_only, saved_only, common)
        && union_extent(live, saved, common, union) && union_parts(live_only, saved_only, common, union)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == 1 && right == 1 && size == (if equal { 1int } else { 2int })
        && members.0 && members.1 == !equal && edges.0 == Some(0u32)
        && edges.1 == (if equal { Some(0u32) } else { Some(1u32) })),
))]
pub(super) fn singleton_merge(
    left: usize, right: usize, size: usize, equal: bool, members: (bool, bool), edges: (Option<u32>, Option<u32>),
) -> bool {
    union_snapshot(left, right, size, equal) && singleton_union(equal, size, members.0, members.1)
        && union_edges(equal, edges.0, edges.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hit == (if offset < rows@.len() { Some(rows@[rows@.len() - offset - 1]) } else { None })),
))]
pub(super) fn map_reverse_position(rows: &[(u32, u32)], offset: usize, hit: Option<(u32, u32)>) -> bool {
    if offset >= rows.len() { hit.is_none() } else { page_at(rows, rows.len() - offset - 1, hit) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hit == (if offset < items@.len() { Some(items@[items@.len() - offset - 1]) } else { None })),
))]
pub(super) fn set_reverse_position(items: &[u32], offset: usize, hit: Option<u32>) -> bool {
    if offset >= items.len() { hit.is_none() } else { hit == Some(items[items.len() - offset - 1]) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (total == left + right && first == (left > 0) && second == (right > 0)),
))]
pub(super) fn page_split_size(total: usize, left: usize, right: usize, first: bool, second: bool) -> bool {
    left <= total && total - left == right && first == (left != 0) && second == (right != 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found == (total > 0) && resumed == (if total > 0 { total - 1 } else { 0int })),
))]
pub(super) fn page_resume_size(total: usize, resumed: usize, found: bool) -> bool {
    if total == 0 { !found && resumed == 0 } else { found && resumed == total - 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match first { None => threshold is None, Some(k) => if k >= target { threshold == first }
        else { threshold is Some ==> threshold->Some_0 > k } }),
))]
pub(super) fn scan_frontier(first: Option<i32>, threshold: Option<i32>, target: i32) -> bool {
    match first {
        None => threshold.is_none(),
        Some(k) if k >= target => threshold == first,
        Some(k) => match threshold { Some(t) => t > k, None => true },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (total == below + (if hit { 1int } else { 0int }) + later),
))]
pub(super) fn scan_exact_tail(total: usize, below: usize, hit: bool, later: usize) -> bool {
    if below > total { return false; }
    let rest = total - below;
    if hit { rest > 0 && later == rest - 1 } else { later == rest }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old == new && through == new + 1 && old_through == old + (if displaced { 1int } else { 0int })),
))]
pub(super) fn endpoint_write_rank(
    old: usize, new: usize, through: usize, displaced: bool, old_through: usize,
) -> bool {
    old == new && through > 0 && through - 1 == new
        && old_through == if displaced { through } else { old }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == before + inside + after),
))]
pub(super) fn interval_outside(size: usize, before: usize, inside: usize, after: usize) -> bool {
    before <= size && inside <= size - before && size - before - inside == after
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (below == current && through == below + (if written is Some { 1int } else { 0int })),
))]
pub(super) fn map_edit_rank(below: usize, current: usize, through: usize, written: Option<u32>) -> bool {
    below == current && if written.is_some() { through > 0 && through - 1 == below } else { through == below }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hits <= through <= total && last == (if hits == 0 { None } else { candidate })
        && (last is Some) == (hits > 0)),
))]
pub(super) fn time_reverse_rank(
    total: usize, through: usize, hits: usize, candidate: Option<i64>, last: Option<i64>,
) -> bool {
    hits <= through && through <= total && if hits == 0 { last.is_none() } else { last.is_some() && last == candidate }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank == left && (first is Some) == (right > 0) && first == selected),
))]
pub(super) fn split_payload_rank(
    rank: usize, left: usize, right: usize, first: Option<u32>, selected: Option<u32>,
) -> bool {
    rank == left && first.is_some() == (right != 0) && first == selected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 2 && first == alias && last == sibling && alias == Some(2u32) && sibling == Some(3u32)),
))]
pub(super) fn alias_endpoints(
    size: usize, first: Option<u32>, last: Option<u32>, alias: Option<u32>, sibling: Option<u32>,
) -> bool {
    size == 2 && first == Some(2) && last == Some(3) && alias == first && sibling == last
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (through <= size && new_through <= new_size && size + new_through == new_size + through),
))]
pub(super) fn set_suffix_frame(size: usize, through: usize, new_size: usize, new_through: usize) -> bool {
    through <= size && new_through <= new_size && size - through == new_size - new_through
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!missing && size == (if first { 1int } else { 0int }) + (if second { 1int } else { 0int })
        + (if sibling { 1int } else { 0int })),
))]
pub(super) fn tag_partition_size(size: usize, first: bool, second: bool, sibling: bool, missing: bool) -> bool {
    !missing && size == (if first { 1usize } else { 0 }) + (if second { 1usize } else { 0 }) + (if sibling { 1usize } else { 0 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (common <= live && common <= saved && live + saved == distinct + 2 * common),
))]
pub(super) fn fork_symmetric_difference(live: usize, saved: usize, common: usize, distinct: usize) -> bool {
    common <= live && common <= saved && live - common <= distinct
        && distinct - (live - common) == saved - common
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank <= size && (next is Some) == (rank < size) && (next is Some ==> next->Some_0 > item)),
))]
pub(super) fn removed_item_boundary(item: u32, rank: usize, size: usize, next: Option<u32>) -> bool {
    match next { Some(k) => rank < size && k > item, None => rank == size }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (zeros == 1 && ones == (if equal { 0int } else { 1int }) && size == zeros + ones),
))]
pub(super) fn union_rank(equal: bool, zeros: usize, ones: usize, size: usize) -> bool {
    zeros == 1 && ones == (if equal { 0 } else { 1 }) && size == 1 + ones
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (low == Some(0u32) && high == Some(u32::MAX) && middle == Some(11u32) && inside == 1),
))]
pub(super) fn pop_interval(low: Option<u32>, high: Option<u32>, middle: Option<u32>, inside: usize) -> bool {
    inside == 1 && low == Some(0) && middle == Some(11) && high == Some(u32::MAX)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lo < key <= hi && target < key),
))]
pub(super) fn scan_above_target(lo: i32, hi: i32, key: i32, target: i32) -> bool {
    key > lo && key <= hi && key > target
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (clipped == (if found { 1int } else { 0int }) && tail == 0),
))]
pub(super) fn page_clip_size(found: bool, clipped: usize, tail: usize) -> bool {
    tail == 0 && clipped == if found { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (skip <= size && reverse == forward && forward == (if 2 * skip < size { size - 2 * skip } else { 0int })),
))]
pub(super) fn cursor_interior(size: usize, skip: usize, forward: usize, reverse: usize) -> bool {
    skip <= size && forward == reverse && if skip < size - skip {
        forward == size - skip - skip
    } else { forward == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (remaining == (if total > 3 { total - 3 } else { 0int }) && fourth == (total >= 4)),
))]
pub(super) fn page_after_three(total: usize, remaining: usize, fourth: bool) -> bool {
    fourth == (remaining != 0) && if total <= 3 { remaining == 0 } else { remaining == total - 3 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == erased + 2 && replaced == erased + 1 && prefix_preserved),
))]
pub(super) fn duplicate_compaction(before: usize, replaced: usize, erased: usize, prefix_preserved: bool) -> bool {
    prefix_preserved && before >= 2 && replaced == before - 1 && erased == before - 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (visited <= total && (if found { visited > 0 && visited + above == total } else { visited == total && above <= total })),
))]
pub(super) fn scan_exact_suffix(total: usize, visited: usize, found: bool, above: usize) -> bool {
    visited <= total && if found {
        visited != 0 && total - visited == above
    } else { above <= total && total == visited }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rejected <= count && found == (rejected < count)),
))]
pub(super) fn interval_filter_rank(count: usize, rejected: usize, found: bool) -> bool {
    if found { rejected < count } else { rejected == count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (detached == successor && source == (if held { Some(key) } else { successor })
        && (successor is Some ==> key < successor->Some_0)),
))]
pub(super) fn detached_gap(
    key: u32, held: bool, source: Option<u32>, detached: Option<u32>, successor: Option<u32>,
) -> bool {
    source == (if held { Some(key) } else { detached }) && detached == successor
        && match detached { Some(k) => k > key, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hit == (excluded < included) && clipped == (if hit { excluded + 1 } else { included as int })),
))]
pub(super) fn time_clipped_rank(excluded: usize, included: usize, clipped: usize, hit: bool) -> bool {
    if hit { clipped > 0 && clipped - 1 == excluded && clipped <= included }
    else { clipped == included && included <= excluded }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (below + above + 1 == size && (previous is Some) == (below > 0) && (next is Some) == (above > 0)
        && (previous is Some ==> previous->Some_0 < key) && (next is Some ==> key < next->Some_0)),
))]
pub(super) fn write_neighbors(
    below: usize, above: usize, size: usize, previous: Option<u32>, next: Option<u32>, key: u32,
) -> bool {
    below < size && size - below - 1 == above
        && (match previous { Some(k) => below > 0 && k < key, None => below == 0 })
        && (match next { Some(k) => above > 0 && key < k, None => above == 0 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (taken == Some(1u32) && snapshot == taken && first == Some(3u32) && last == first),
))]
pub(super) fn alias_take_frame(
    taken: Option<u32>, snapshot: Option<u32>, first: Option<u32>, last: Option<u32>,
) -> bool {
    taken == snapshot && snapshot == Some(1) && first == last && last == Some(3)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == original_first && second == original_second && !unknown),
))]
pub(super) fn tag_alias_frame(
    first: bool, second: bool, original_first: bool, original_second: bool, unknown: bool,
) -> bool {
    !unknown && original_first == first && original_second == second
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == 1 && live == 1 && union == (if same { 1int } else { 2int })),
))]
pub(super) fn borrowed_union_size(same: bool, saved: usize, live: usize, union: usize) -> bool {
    saved == live && live == 1 && if same { union == live } else { union == 2 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == live && (live is Some) == (rank > 0) && (live is Some ==> live->Some_0 < item)),
))]
pub(super) fn removal_predecessor(item: u32, rank: usize, saved: Option<u32>, live: Option<u32>) -> bool {
    saved == live && match saved { None => rank == 0, Some(k) => rank != 0 && k < item }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (joined == (left || right) && (same ==> left == right) && (!same ==> !(left && right))),
))]
pub(super) fn singleton_union_members(same: bool, left: bool, right: bool, joined: bool) -> bool {
    joined == (left || right) && if same { left == right } else { !left || !right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((low is Some) && (high is Some) && (first is Some) && last == first
        && low->Some_0 < first->Some_0 < high->Some_0),
))]
pub(super) fn pop_frame(low: Option<u32>, high: Option<u32>, first: Option<u32>, last: Option<u32>) -> bool {
    match (low, first, high) {
        (Some(a), Some(b), Some(c)) => last == Some(b) && a < b && b < c,
        _ => false,
    }
}

// Slots are ordered by key: zero, one, then u32::MAX.
pub(super) type Slots = (Option<u32>, Option<u32>, Option<u32>);

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if key == 0 { rows.0 } else if key == 1 { rows.1 }
        else if key == u32::MAX { rows.2 } else { None }),
))]
pub(super) fn slot_value(rows: Slots, key: u32) -> Option<u32> {
    match key { 0 => rows.0, 1 => rows.1, u32::MAX => rows.2, _ => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if key == 0 { value } else { rows.0 }),
        out.1 == (if key == 1 { value } else { rows.1 }),
        out.2 == (if key == u32::MAX { value } else { rows.2 }),
))]
pub(super) fn slot_edit(rows: Slots, key: u32, value: Option<u32>) -> Slots {
    (
        value_after(0, key, rows.0, value),
        value_after(1, key, rows.1, value),
        value_after(u32::MAX, key, rows.2, value),
    )
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows.0 is Some, rows.1 is Some, rows.2 is Some),
))]
pub(super) fn slot_members(rows: Slots) -> (bool, bool, bool) {
    (rows.0.is_some(), rows.1.is_some(), rows.2.is_some())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rows.0 is Some { 1int } else { 0int })
        + (if rows.1 is Some { 1int } else { 0int })
        + (if rows.2 is Some { 1int } else { 0int }),
))]
pub(super) fn slot_count(rows: Slots) -> usize {
    let (low, middle, high) = slot_members(rows);
    (if low { 1usize } else { 0 }) + (if middle { 1 } else { 0 }) + (if high { 1 } else { 0 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match value {
        Some(v) => if (after is Some ==> after->Some_0 < key)
            && (through is Some ==> key <= through->Some_0) && (!odd || v % 2 == 1) {
            Some((key, v))
        } else { None },
        None => None,
    }),
))]
pub(super) fn slot_candidate(
    key: u32, value: Option<u32>, after: Option<u32>, through: Option<u32>, odd: bool,
) -> Option<(u32, u32)> {
    match value {
        Some(v) if in_range(key, after, through) && passes_filter(v, odd) => Some((key, v)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if low is Some { low } else if middle is Some { middle } else { high }),
))]
pub(super) fn first_slot(
    low: Option<(u32, u32)>, middle: Option<(u32, u32)>, high: Option<(u32, u32)>,
) -> Option<(u32, u32)> {
    match low { Some(_) => low, None => match middle { Some(_) => middle, None => high } }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map.held(0), map.held(1), map.held(u32::MAX)),
))]
pub(super) fn read_slots<M: Tables<u32, u32>>(map: &M) -> Slots {
    (read_value(map, 0), read_value(map, 1), read_value(map, u32::MAX))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (set.has(0), set.has(1), set.has(u32::MAX)),
))]
pub(super) fn held_slots<S: super::Asked<u32>>(set: &S) -> (bool, bool, bool) {
    (set.holds(&0), set.holds(&1), set.holds(&u32::MAX))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures only(*old(map), *final(map), key, Some(value)),
        out == (expected == (final(map).held(0), final(map).held(1), final(map).held(u32::MAX))),
))]
pub(super) fn write_slots<M: Edited<u32, u32>>(
    map: &mut M, key: u32, value: u32, expected: Slots,
) -> bool {
    map.set(key, value);
    read_slots(map) == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures only(*old(map), *final(map), key, None::<u32>),
        out.0 == old(map).held(key),
        out.1 == (expected == (final(map).held(0), final(map).held(1), final(map).held(u32::MAX))),
))]
pub(super) fn take_slots<M: Rows<u32, u32>>(
    map: &mut M, key: u32, expected: Slots,
) -> (Option<u32>, bool) {
    let taken = map.take(&key);
    (taken, read_slots(map) == expected)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if removing { old(set).has(key) } else { !old(set).has(key) }),
        out.1 == ((expected_size == 0) == (forall|item: u32| !#[trigger] final(set).has(item))),
        forall|item: u32| #[trigger] final(set).has(item)
            == (if item == key { !removing } else { old(set).has(item) }),
))]
pub(super) fn edit_slot_member<S: Members<u32> + EmptyGroup<u32>>(
    set: &mut S, key: u32, removing: bool, expected_size: usize,
) -> (bool, bool) {
    let changed = apply_membership(set, key, removing);
    (changed, compare_empty(set, expected_size))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (members == (rows.0 is Some, rows.1 is Some, rows.2 is Some)
        && empty == (size == 0)
        && size == (if rows.0 is Some { 1int } else { 0int })
            + (if rows.1 is Some { 1int } else { 0int })
            + (if rows.2 is Some { 1int } else { 0int })),
))]
pub(super) fn slot_group(
    rows: Slots, size: usize, members: (bool, bool, bool), empty: bool,
) -> bool {
    members == slot_members(rows) && size == slot_count(rows) && empty == (size == 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == (None, None, None),
        out@[1] == (Some(7u32), None, None),
        out@[2] == (None, Some(8u32), None),
        out@[3] == (None, None, Some(9u32)),
        out@[4] == (Some(7u32), Some(8u32), None),
        out@[5] == (Some(7u32), None, Some(9u32)),
        out@[6] == (None, Some(8u32), Some(9u32)),
        out@[7] == (Some(7u32), Some(8u32), Some(9u32)),
))]
pub(super) fn slot_cases() -> [Slots; 8] {
    [
        (None, None, None),
        (Some(7), None, None),
        (None, Some(8), None),
        (None, None, Some(9)),
        (Some(7), Some(8), None),
        (Some(7), None, Some(9)),
        (None, Some(8), Some(9)),
        (Some(7), Some(8), Some(9)),
    ]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == 0u32, out@[1] == 1u32, out@[2] == u32::MAX,
))]
pub(super) fn slot_keys() -> [u32; 3] {
    [0, 1, u32::MAX]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == None, out@[1] == Some(0u32), out@[2] == Some(1u32),
        out@[3] == Some(2u32), out@[4] == Some(u32::MAX),
))]
pub(super) fn slot_cuts() -> [Option<u32>; 5] {
    [None, Some(0), Some(1), Some(2), Some(u32::MAX)]
}

type SlotHit = Option<(u32, u32)>;
pub(super) type SlotHits = (SlotHit, SlotHit, SlotHit);

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn eligible_hit(
        key: u32, value: Option<u32>, after: Option<u32>, through: Option<u32>, odd: bool,
    ) -> SlotHit {
        if value is Some && (after is Some ==> after->Some_0 < key)
            && (through is Some ==> key <= through->Some_0) && (!odd || value->Some_0 % 2 == 1) {
            Some((key, value->Some_0))
        } else { None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == eligible_hit(0, rows.0, after, through, odd),
        out.1 == eligible_hit(1, rows.1, after, through, odd),
        out.2 == eligible_hit(u32::MAX, rows.2, after, through, odd),
))]
pub(super) fn eligible_slots(rows: Slots, after: Option<u32>, through: Option<u32>, odd: bool) -> SlotHits {
    (
        slot_candidate(0, rows.0, after, through, odd),
        slot_candidate(1, rows.1, after, through, odd),
        slot_candidate(u32::MAX, rows.2, after, through, odd),
    )
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if hits.0 is Some && hits.1 is Some { hits.1 }
        else if hits.0 is Some || hits.1 is Some { hits.2 } else { None }),
))]
fn second_slot(hits: SlotHits) -> SlotHit {
    match (hits.0, hits.1) {
        (Some(_), Some(_)) => hits.1,
        (None, None) => None,
        _ => hits.2,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if hits.0 is Some && hits.1 is Some { hits.2 } else { None }),
))]
fn third_slot(hits: SlotHits) -> SlotHit {
    if hits.0.is_some() && hits.1.is_some() { hits.2 } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if hits.0 is Some { hits.0 } else if hits.1 is Some { hits.1 } else { hits.2 }),
        out.1 == (if hits.0 is Some && hits.1 is Some { hits.1 }
            else if hits.0 is Some || hits.1 is Some { hits.2 } else { None }),
        out.2 == (if hits.0 is Some && hits.1 is Some { hits.2 } else { None }),
        out.2 is Some ==> out.1 is Some,
        out.1 is Some ==> out.0 is Some,
))]
pub(super) fn slot_page(hits: SlotHits) -> SlotHits {
    (first_slot(hits.0, hits.1, hits.2), second_slot(hits), third_slot(hits))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows == (map.held(0), map.held(1), map.held(u32::MAX))
        && size == (if rows.0 is Some { 1int } else { 0int })
            + (if rows.1 is Some { 1int } else { 0int })
            + (if rows.2 is Some { 1int } else { 0int })),
))]
pub(super) fn slot_map_state<M: Tables<u32, u32>>(map: &M, rows: Slots, size: usize) -> bool {
    read_slots(map) == rows && size == slot_count(rows)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if key == 0 { Some(value) } else { rows.0 },
                      if key == 1 { Some(value) } else { rows.1 },
                      if key == u32::MAX { Some(value) } else { rows.2 }),
        out.1 == (if key == 0 { None } else { rows.0 },
                  if key == 1 { None } else { rows.1 },
                  if key == u32::MAX { None } else { rows.2 }),
))]
pub(super) fn slot_forks(rows: Slots, key: u32, value: u32) -> (Slots, Slots) {
    (slot_edit(rows, key, Some(value)), slot_edit(rows, key, None))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed.1 && observed.0 == (if key == 0 { rows.0 } else if key == 1 { rows.1 }
        else if key == u32::MAX { rows.2 } else { None })),
))]
pub(super) fn slot_take_result(rows: Slots, key: u32, observed: (Option<u32>, bool)) -> bool {
    observed.1 && observed.0 == slot_value(rows, key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key == 0 || key == 1 || key == u32::MAX,
    ensures out.0.0 == (if key == 0 { if removing { None } else { Some(0u32) } } else { rows.0 }),
        out.0.1 == (if key == 1 { if removing { None } else { Some(0u32) } } else { rows.1 }),
        out.0.2 == (if key == u32::MAX { if removing { None } else { Some(0u32) } } else { rows.2 }),
        out.1 == (removing == (if key == 0 { rows.0 is Some }
            else if key == 1 { rows.1 is Some } else { rows.2 is Some })),
))]
pub(super) fn slot_member_plan(rows: Slots, key: u32, removing: bool) -> (Slots, bool) {
    let value = if removing { None } else { Some(0) };
    let changed = membership_changes(slot_value(rows, key).is_some(), removing);
    (slot_edit(rows, key, value), changed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (standard.0 == changed && shared.0 == changed && standard.1 && shared.1),
))]
pub(super) fn slot_set_result(changed: bool, standard: (bool, bool), shared: (bool, bool)) -> bool {
    standard == (changed, true) && shared == (changed, true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if put == take { Some(value) } else { old(map).held(take) }),
        forall|k: u32| #[trigger] final(map).held(k) == (if k == take { None }
            else if k == put { Some(value) } else { old(map).held(k) }),
))]
pub(super) fn write_then_take<M: Rows<u32, u32>>(map: &mut M, put: u32, take: u32, value: u32) -> Option<u32> {
    map.set(put, value);
    map.take(&take)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == old(map).held(take),
        forall|k: u32| #[trigger] final(map).held(k) == (if k == put { Some(value) }
            else if k == take { None } else { old(map).held(k) }),
))]
pub(super) fn take_then_write<M: Rows<u32, u32>>(map: &mut M, put: u32, take: u32, value: u32) -> Option<u32> {
    let removed = map.take(&take);
    map.set(put, value);
    removed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if take == 0 { None } else if put == 0 { Some(value) } else { rows.0 }),
        out.1 == (if take == 1 { None } else if put == 1 { Some(value) } else { rows.1 }),
        out.2 == (if take == u32::MAX { None } else if put == u32::MAX { Some(value) } else { rows.2 }),
))]
pub(super) fn slots_after_take(rows: Slots, put: u32, take: u32, value: u32) -> Slots {
    slot_edit(slot_edit(rows, put, Some(value)), take, None)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if put == 0 { Some(value) } else if take == 0 { None } else { rows.0 }),
        out.1 == (if put == 1 { Some(value) } else if take == 1 { None } else { rows.1 }),
        out.2 == (if put == u32::MAX { Some(value) } else if take == u32::MAX { None } else { rows.2 }),
))]
pub(super) fn slots_after_write(rows: Slots, put: u32, take: u32, value: u32) -> Slots {
    slot_edit(slot_edit(rows, take, None), put, Some(value))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if put == take { Some(value) } else { prior }, prior),
))]
pub(super) fn paired_removals(put: u32, take: u32, value: u32, prior: Option<u32>) -> (Option<u32>, Option<u32>) {
    (value_after(take, put, prior, Some(value)), prior)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (old(set).has(first.0) == first.1),
        out.1 == ((if first.0 == second.0 { !first.1 } else { old(set).has(second.0) }) == second.1),
        forall|k: u32| #[trigger] final(set).has(k) == (if k == second.0 { !second.1 }
            else if k == first.0 { !first.1 } else { old(set).has(k) }),
))]
pub(super) fn paired_membership<S: Members<u32>>(set: &mut S, first: (u32, bool), second: (u32, bool)) -> (bool, bool) {
    let changed = apply_membership(set, first.0, first.1);
    (changed, apply_membership(set, second.0, second.1))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (present.0 == first.1),
        out.1 == ((if first.0 == second.0 { !first.1 } else { present.1 }) == second.1),
))]
pub(super) fn paired_changes(present: (bool, bool), first: (u32, bool), second: (u32, bool)) -> (bool, bool) {
    let before_second = member_after(second.0, first.0, present.1, first.1);
    (membership_changes(present.0, first.1), membership_changes(before_second, second.1))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((set.has(0), set.has(1), set.has(u32::MAX)) == (rows.0 is Some, rows.1 is Some, rows.2 is Some)
        && size == (if rows.0 is Some { 1int } else { 0int })
            + (if rows.1 is Some { 1int } else { 0int }) + (if rows.2 is Some { 1int } else { 0int })),
))]
pub(super) fn standard_members<S: super::Asked<u32>>(set: &S, rows: Slots, size: usize) -> bool {
    held_slots(set) == slot_members(rows) && size == slot_count(rows)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == 0 && empty && !members.0 && !members.1 && !members.2),
))]
pub(super) fn fresh_slots(size: usize, empty: bool, members: (bool, bool, bool)) -> bool {
    slot_group((None, None, None), size, members, empty)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (page.1, page.2, None),
))]
pub(super) fn slot_tail(page: SlotHits) -> SlotHits {
    (page.1, page.2, None)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        Some(pair) => map.held(pair.0) == Some(pair.1),
        None => true,
    }),
))]
pub(super) fn slot_payload<M: Tables<u32, u32>>(map: &M, hit: SlotHit) -> bool {
    match hit {
        Some((key, value)) => read_value(map, key) == Some(value),
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (expected.0 == actual.0 && expected.1 == actual.1 && expected.2 == actual.2
        && fourth is None && (actual.0 is None ==> actual.1 is None) && (actual.1 is None ==> actual.2 is None)),
))]
pub(super) fn complete_slot_page(expected: SlotHits, actual: SlotHits, fourth: SlotHit) -> bool {
    actual == expected && fourth.is_none()
        && (actual.0.is_some() || actual.1.is_none()) && (actual.1.is_some() || actual.2.is_none())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if page.0 is Some { 1int } else { 0int })
        + (if page.1 is Some { 1int } else { 0int })
        + (if page.2 is Some { 1int } else { 0int }),
))]
pub(super) fn slot_hit_count(page: SlotHits) -> usize {
    slot_count((row_key(page.0), row_key(page.1), row_key(page.2)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((page.1 is Some ==> page.0 is Some && page.0->Some_0.0 < page.1->Some_0.0)
        && (page.2 is Some ==> page.1 is Some && page.1->Some_0.0 < page.2->Some_0.0)),
))]
pub(super) fn slot_order(page: SlotHits) -> bool {
    range_progress(page.0, page.1) && range_progress(page.1, page.2)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (clipped == hit && match hit {
        Some(row) => (after is Some ==> after->Some_0 < row.0)
            && (through is Some ==> row.0 <= through->Some_0) && (!odd || row.1 % 2 == 1),
        None => true,
    }),
))]
pub(super) fn clipped_slot(hit: SlotHit, clipped: SlotHit, after: Option<u32>, through: Option<u32>, odd: bool) -> bool {
    clipped == hit && match hit {
        Some(row) => page_member(row, after, through, odd),
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (resumed == (page.1, page.2, None)
        && (page.0 is None ==> page.1 is None && page.2 is None)),
))]
pub(super) fn resumed_slots(page: SlotHits, resumed: SlotHits) -> bool {
    resumed == slot_tail(page) && (page.0.is_some() || resumed == (None, None, None))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((key == 0 && rows.0 is Some) || (key == 1 && rows.1 is Some)
        || (key == u32::MAX && rows.2 is Some)),
))]
pub(super) fn slot_present(rows: Slots, key: u32) -> bool {
    slot_value(rows, key).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed.0 == (if put == take { Some(value) } else { prior })
        && observed.1 == prior),
))]
pub(super) fn removal_pair_matches(
    put: u32, take: u32, value: u32, prior: Option<u32>, observed: (Option<u32>, Option<u32>),
) -> bool {
    observed == paired_removals(put, take, value, prior)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((left == right) == (put != take)),
))]
pub(super) fn map_edit_order(put: u32, take: u32, left: Slots, right: Slots) -> bool {
    if put == take { left != right } else { left == right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (((first.0 == 0 && rows.0 is Some) || (first.0 == 1 && rows.1 is Some)
        || (first.0 == u32::MAX && rows.2 is Some)) == first.1),
        out.1 == ((if first.0 == second.0 { !first.1 } else {
            (second.0 == 0 && rows.0 is Some) || (second.0 == 1 && rows.1 is Some)
                || (second.0 == u32::MAX && rows.2 is Some)
        }) == second.1),
))]
pub(super) fn slot_changes(rows: Slots, first: (u32, bool), second: (u32, bool)) -> (bool, bool) {
    paired_changes((slot_present(rows, first.0), slot_present(rows, second.0)), first, second)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tree.0 == expected.0 && tree.1 == expected.1
        && shared.0 == expected.0 && shared.1 == expected.1),
))]
pub(super) fn paired_set_result(expected: (bool, bool), tree: (bool, bool), shared: (bool, bool)) -> bool {
    tree == expected && shared == tree
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same == (first.0 != second.0 || first.1 == second.1)),
))]
pub(super) fn set_edit_order(first: (u32, bool), second: (u32, bool), same: bool) -> bool {
    if first.0 == second.0 && first.1 != second.1 { !same } else { same }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if first.0 != second.0 { forward == (reverse.1, reverse.0) }
        else if first.1 == second.1 { forward == reverse && !forward.1 }
        else { forward.0 != reverse.0 && forward.1 && reverse.1 }),
))]
pub(super) fn reversed_changes(
    first: (u32, bool), second: (u32, bool), forward: (bool, bool), reverse: (bool, bool),
) -> bool {
    if first.0 != second.0 {
        forward.0 == reverse.1 && forward.1 == reverse.0
    } else if first.1 == second.1 {
        forward == reverse && !reverse.1
    } else {
        forward.0 != reverse.0 && forward.1 && reverse.1
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((live || saved) && !(live && saved)),
))]
pub(super) fn exclusive_member(live: bool, saved: bool) -> bool {
    live != saved
}

// A secondary index contains exactly the keys with odd payloads.
#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn indexed(value: Option<u32>) -> bool {
        value is Some && value->Some_0 % 2 == 1
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if indexed(value) { value } else { None }),
))]
pub(super) fn odd_payload(value: Option<u32>) -> Option<u32> {
    match value { Some(v) if v % 2 == 1 => value, _ => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if indexed(rows.0) { rows.0 } else { None }),
        out.1 == (if indexed(rows.1) { rows.1 } else { None }),
        out.2 == (if indexed(rows.2) { rows.2 } else { None }),
))]
pub(super) fn odd_slots(rows: Slots) -> Slots {
    (odd_payload(rows.0), odd_payload(rows.1), odd_payload(rows.2))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(set).has(key) != indexed(value)),
        forall|k: u32| #[trigger] final(set).has(k) == (if k == key { indexed(value) } else { old(set).has(k) }),
))]
pub(super) fn sync_index<S: Members<u32>>(set: &mut S, key: u32, value: Option<u32>) -> bool {
    apply_membership(set, key, odd_payload(value).is_none())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(map).held(key), old(set).has(key) != indexed(Some(value))),
        only(*old(map), *final(map), key, Some(value)),
        forall|k: u32| #[trigger] final(set).has(k) == (if k == key { indexed(Some(value)) } else { old(set).has(k) }),
))]
pub(super) fn indexed_put<M: Edited<u32, u32>, S: Members<u32>>(
    map: &mut M, set: &mut S, key: u32, value: u32,
) -> (Option<u32>, bool) {
    let prior = read_value(map, key);
    map.set(key, value);
    (prior, sync_index(set, key, Some(value)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(map).held(key), old(set).has(key)),
        only(*old(map), *final(map), key, None::<u32>),
        forall|k: u32| #[trigger] final(set).has(k) == (k != key && old(set).has(k)),
))]
pub(super) fn indexed_take<M: Rows<u32, u32>, S: Members<u32>>(
    map: &mut M, set: &mut S, key: u32,
) -> (Option<u32>, bool) {
    (map.take(&key), set.leave(&key))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(map).held(key), old(set).has(key) != indexed(value)),
        only(*old(map), *final(map), key, value),
        forall|k: u32| #[trigger] final(set).has(k) == (if k == key { indexed(value) } else { old(set).has(k) }),
        forall|k: u32| k == key || old(set).has(k) == indexed(old(map).held(k))
            ==> #[trigger] final(set).has(k) == indexed(final(map).held(k)),
))]
pub(super) fn indexed_edit<M: Rows<u32, u32>, S: Members<u32>>(
    map: &mut M, set: &mut S, key: u32, value: Option<u32>,
) -> (Option<u32>, bool) {
    match value {
        Some(v) => indexed_put(map, set, key, v),
        None => indexed_take(map, set, key),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == (prior, indexed(prior) != indexed(value)) && standard == observed.1),
))]
pub(super) fn indexed_result(
    prior: Option<u32>, value: Option<u32>, observed: (Option<u32>, bool), standard: bool,
) -> bool {
    observed.0 == prior && observed.1 == standard && standard == (odd_payload(prior).is_some() != odd_payload(value).is_some())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if set.has(key) { map.held(key) } else { None }),
))]
pub(super) fn indexed_lookup<M: Tables<u32, u32>, S: super::Asked<u32>>(map: &M, set: &S, key: u32) -> Option<u32> {
    if set.holds(&key) { read_value(map, key) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map.held(key) == expected && set.has(key) == indexed(expected) && shared == indexed(expected)),
))]
pub(super) fn indexed_probe<M: Tables<u32, u32>, S: super::Asked<u32>>(
    map: &M, set: &S, key: u32, expected: Option<u32>, shared: bool,
) -> bool {
    read_value(map, key) == expected && set.holds(&key) == shared && shared == odd_payload(expected).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (sizes.0 == sizes.1 && sizes.1 == expected
        && ((forall|k: u32| !#[trigger] standard.has(k)) == (expected == 0))
        && ((forall|k: u32| !#[trigger] shared.has(k)) == (expected == 0))),
))]
pub(super) fn index_extent<A: EmptyGroup<u32>, B: EmptyGroup<u32>>(
    standard: &A, shared: &B, sizes: (usize, usize), expected: usize,
) -> bool {
    sizes == (expected, expected) && compare_empty(standard, expected) && compare_empty(shared, expected)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if eligible_hit(0, rows.0, after, through, true) is Some {
        eligible_hit(0, rows.0, after, through, true)
    } else if eligible_hit(1, rows.1, after, through, true) is Some {
        eligible_hit(1, rows.1, after, through, true)
    } else { eligible_hit(u32::MAX, rows.2, after, through, true) }),
))]
pub(super) fn indexed_first(rows: Slots, after: Option<u32>, through: Option<u32>) -> SlotHit {
    let hits = eligible_slots(rows, after, through, true);
    first_slot(hits.0, hits.1, hits.2)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (expected == standard && expected == shared
        && match expected { Some((_, v)) => indexed(Some(v)), None => true }),
))]
pub(super) fn indexed_search(expected: SlotHit, standard: SlotHit, shared: SlotHit) -> bool {
    standard == expected && shared == expected && match expected {
        Some((_, v)) => v % 2 == 1,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cut <= len && reflected == (lower, upper)
        && (lower is Some) == (cut > 0) && (upper is Some) == (cut < len)
        && (lower is Some && upper is Some ==> lower->Some_0 < upper->Some_0)),
))]
pub(super) fn mirrored_boundary(
    len: usize, cut: usize, lower: Option<u32>, upper: Option<u32>, reflected: (Option<u32>, Option<u32>),
) -> bool {
    ordered_cut(len, cut, lower, upper) && reflected.0 == lower && reflected_cut(len, cut, upper, reflected.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((first is Some) == (total > 0) && (fourth is Some) == (total >= 4)
        && resumed == (if total > 0 { total - 1 } else { 0int })
        && tail == (if total > 3 { total - 3 } else { 0int })),
))]
pub(super) fn page_remainders(total: usize, resumed: usize, tail: usize, first: SlotHit, fourth: SlotHit) -> bool {
    page_resume_size(total, resumed, first.is_some()) && page_after_three(total, tail, fourth.is_some())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (visits == below + (if hit is Some { 1int } else { 0int })
        && visits + later == total && (hit is None ==> later == 0)),
))]
pub(super) fn threshold_partition(
    total: usize, below: usize, visits: usize, hit: Option<i32>, later: usize,
) -> bool {
    threshold_rank(below, visits, hit) && threshold_remainder(total, visits, hit.is_some(), later)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if included <= excluded { hits == 0 && last is None }
        else { hits == included - excluded && selected is Some && selected == last }),
))]
pub(super) fn instant_window(
    excluded: usize, included: usize, hits: usize, selected: Option<i64>, last: Option<i64>,
) -> bool {
    time_rank_distance(included, excluded, hits) && time_last_rank(hits, included, selected, last)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lower.0 == lower.1 && through.1 == lower.1 + 1
        && through.0 == lower.0 + (if prior is Some { 1int } else { 0int })
        && through.0 <= sizes.0 && through.1 <= sizes.1
        && sizes.1 == sizes.0 + (if prior is Some { 0int } else { 1int })),
))]
pub(super) fn write_partition(
    sizes: (usize, usize), lower: (usize, usize), through: (usize, usize), prior: Option<u32>,
) -> bool {
    through.0 <= sizes.0 && through.1 <= sizes.1 && write_size(sizes.0, sizes.1, prior)
        && endpoint_write_rank(lower.0, lower.1, through.1, prior.is_some(), through.0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (equal && displaced is None && restored == held),
))]
pub(super) fn restored_fork(
    held: Option<u32>, displaced: Option<u32>, restored: Option<u32>, equal: bool,
) -> bool {
    detached_restore(displaced, equal) && restored == held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if prior is Some { prior == Some(item) && before > 0 && after == before }
        else { after == before + 1 }),
))]
pub(super) fn member_displacement(item: u32, prior: Option<u32>, before: usize, after: usize) -> bool {
    write_size(before, after, prior) && (prior.is_none() || prior == Some(item))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (aliases == originals && !unknown && !missing
        && size == (if aliases.0 { 1int } else { 0int }) + (if aliases.1 { 1int } else { 0int })
            + (if sibling { 1int } else { 0int })),
))]
pub(super) fn tagged_members(
    size: usize, aliases: (bool, bool), originals: (bool, bool), sibling: bool, unknown: bool, missing: bool,
) -> bool {
    tag_alias_frame(aliases.0, aliases.1, originals.0, originals.1, unknown)
        && tag_partition_size(size, aliases.0, aliases.1, sibling, missing)
        && tag_extent(size, aliases.0, aliases.1, sibling)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (standard == observed && observed == (prior, indexed(prior) != indexed(value))
        && sizes.0 + (if indexed(value) { 1int } else { 0int })
            == sizes.1 + (if indexed(prior) { 1int } else { 0int })),
))]
pub(super) fn index_transition(
    prior: Option<u32>, value: Option<u32>, observed: (Option<u32>, bool), standard: (Option<u32>, bool),
    sizes: (usize, usize),
) -> bool {
    standard.0 == prior && indexed_result(prior, value, observed, standard.1)
        && edit_extent(sizes.0, sizes.1, odd_payload(prior), odd_payload(value))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((page.1 is Some ==> page.0 is Some && page.0->Some_0.0 < page.1->Some_0.0)
        && (page.2 is Some ==> page.1 is Some && page.1->Some_0.0 < page.2->Some_0.0)
        && (if page.0 is Some { 1int } else { 0int }) + (if page.1 is Some { 1int } else { 0int })
            + (if page.2 is Some { 1int } else { 0int })
            == (if eligible.0 is Some { 1int } else { 0int }) + (if eligible.1 is Some { 1int } else { 0int })
            + (if eligible.2 is Some { 1int } else { 0int })),
))]
pub(super) fn ordered_page_size(page: SlotHits, eligible: SlotHits) -> bool {
    slot_order(page) && slot_hit_count(page) == slot_hit_count(eligible)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (standard == (changed, true) && shared == standard
        && (if !changed { sizes.0 == sizes.1 } else if removing { sizes.0 == sizes.1 + 1 }
            else { sizes.1 == sizes.0 + 1 })),
))]
pub(super) fn member_transition(
    removing: bool, changed: bool, sizes: (usize, usize), standard: (bool, bool), shared: (bool, bool),
) -> bool {
    slot_set_result(changed, standard, shared) && tag_delta(sizes.0, sizes.1, changed, !removing)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (written == taken + 1 && before == taken + (if removed is Some { 1int } else { 0int })),
))]
pub(super) fn fork_cardinality(before: usize, written: usize, taken: usize, removed: Option<u32>) -> bool {
    write_size(before, written, removed) && written > 0 && written - 1 == taken
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bounds == (Some((key, value)), Some((key, value)))
        && sizes.1 > 0 && sizes.1 == sizes.0 + (if prior is Some { 0int } else { 1int })),
))]
pub(super) fn bounded_write(
    key: u32, value: u32, bounds: (SlotHit, SlotHit), sizes: (usize, usize), prior: Option<u32>,
) -> bool {
    replacement_bounds(key, value, bounds.0, bounds.1) && write_size(sizes.0, sizes.1, prior)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures only(*old(map), *final(map), key, prior), out == prior,
))]
fn restore_value<M: Rows<u32, u32>>(map: &mut M, key: u32, prior: Option<u32>) -> Option<u32> {
    match prior {
        Some(value) => map.set(key, value),
        None => { map.take(&key); }
    }
    read_value(map, key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Some(value), old(map).held(key)),
        forall|k: u32| #[trigger] final(map).held(k) == old(map).held(k),
))]
pub(super) fn temporary_write<M: Rows<u32, u32>>(
    map: &mut M, key: u32, value: u32,
) -> (Option<u32>, Option<u32>) {
    let prior = read_value(map, key);
    let observed = write_and_read(map, key, value);
    (observed, restore_value(map, key, prior))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(map).held(key), None::<u32>, old(map).held(key)),
        forall|k: u32| #[trigger] final(map).held(k) == old(map).held(k),
))]
pub(super) fn temporary_take<M: Rows<u32, u32>>(map: &mut M, key: u32) -> (Option<u32>, Option<u32>, Option<u32>) {
    let (taken, vacant) = take_and_read(map, key);
    (taken, vacant, restore_value(map, key, taken))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (written == (Some(value), prior) && removed == (prior, None, prior)
        && sizes.0 == sizes.1 && sizes.0 == sizes.2),
))]
pub(super) fn restored_map(
    prior: Option<u32>, value: u32, written: (Option<u32>, Option<u32>), removed: (Option<u32>, Option<u32>, Option<u32>), sizes: (usize, usize, usize),
) -> bool {
    written == (Some(value), prior) && removed == (prior, None, prior) && sizes.0 == sizes.1 && sizes.0 == sizes.2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!old(set).has(key), !old(set).has(key)),
        forall|k: u32| #[trigger] final(set).has(k) == old(set).has(k),
))]
pub(super) fn temporary_enter<S: Members<u32>>(set: &mut S, key: u32) -> (bool, bool) {
    let inserted = set.enter(key);
    let undone = inserted && set.leave(&key);
    (inserted, undone)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(set).has(key), old(set).has(key)),
        forall|k: u32| #[trigger] final(set).has(k) == old(set).has(k),
))]
pub(super) fn temporary_leave<S: Members<u32>>(set: &mut S, key: u32) -> (bool, bool) {
    let removed = set.leave(&key);
    let undone = removed && set.enter(key);
    (removed, undone)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (entered == (!present, !present) && left == (present, present)),
))]
pub(super) fn restored_members(present: bool, entered: (bool, bool), left: (bool, bool)) -> bool {
    entered == (!present, !present) && left == (present, present)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (set.has(key) == present && ((forall|k: u32| !#[trigger] set.has(k)) == empty)),
))]
pub(super) fn restored_set<S: super::Asked<u32> + EmptyGroup<u32>>(
    set: &S, key: u32, present: bool, empty: bool,
) -> bool {
    set.holds(&key) == present && set.is_none() == empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.1 == (true, false, true, true),
        forall|k: u32| !#[trigger] out.0.has(k),
))]
pub(super) fn singleton_cycle<S: Members<u32> + EmptyGroup<u32>>(key: u32) -> (S, (bool, bool, bool, bool)) {
    let mut group = S::none();
    let (entered, empty) = enter_and_check_empty(&mut group, key);
    let left = group.leave(&key);
    let drained = group.is_none();
    (group, (entered, empty, left, drained))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match first { Some((k, v)) => removed == Some(v) && probe == k,
        None => removed is None && probe == 2 }),
))]
pub(super) fn scan_take(first: SlotHit, probe: u32, removed: Option<u32>) -> bool {
    match first {
        Some((key, value)) => removed == Some(value) && probe == key,
        None => removed.is_none() && probe == 2,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next == page.1 && resumed == page.1 && (page.0 is None ==> next is None)),
))]
pub(super) fn scan_after_delete(page: SlotHits, next: SlotHit, resumed: SlotHit) -> bool {
    next == page.1 && resumed == page.1 && (page.0.is_some() || next.is_none())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == restored && before == after && (first is Some ==> displaced is None)),
))]
pub(super) fn scan_after_restore(
    first: SlotHit, restored: SlotHit, before: usize, after: usize, displaced: Option<u32>,
) -> bool {
    first == restored && before == after && (first.is_none() || displaced.is_none())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match first { Some((k, _)) => k, None => 2 }),
))]
pub(super) fn scan_probe(first: SlotHit) -> u32 {
    match first { Some((key, _)) => key, None => 2 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (absent && before == after + (if first is Some { 1int } else { 0int })),
))]
pub(super) fn scan_residue(first: SlotHit, before: usize, after: usize, absent: bool) -> bool {
    absent && match first {
        Some(_) => before > 0 && before - 1 == after,
        None => before == after,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (exact == (if threshold == Some(target) { threshold } else { None })),
))]
pub(super) fn scan_agreement(target: i32, threshold: Option<i32>, exact: Option<i32>) -> bool {
    match threshold {
        Some(k) if k == target => exact == Some(k),
        _ => exact.is_none(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((last is Some) == (total > 0) && last == (if exact is Some { exact } else { rejected_last })),
))]
pub(super) fn scan_terminal(total: usize, exact: Option<i32>, last: Option<i32>, rejected_last: Option<i32>) -> bool {
    last.is_some() == (total > 0) && match exact {
        Some(_) => last == exact,
        None => last == rejected_last,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (put_last == take_last + (if same { 1int } else { 0int })),
))]
pub(super) fn fork_sizes(same: bool, put_last: usize, take_last: usize) -> bool {
    if same { put_last > 0 && put_last - 1 == take_last } else { put_last == take_last }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (put_last == Some(written) && take_last == (if same { None } else { put_last })),
))]
pub(super) fn fork_payload(same: bool, written: u32, put_last: Option<u32>, take_last: Option<u32>) -> bool {
    put_last == Some(written) && if same { take_last.is_none() } else { take_last == put_last }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == (true, false, true, true) && right == left && empty == (true, true)),
))]
pub(super) fn cycle_result(
    left: (bool, bool, bool, bool), right: (bool, bool, bool, bool), empty: (bool, bool),
) -> bool {
    left == (true, false, true, true) && right == left && empty.0 && empty.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reverse == !removing && forward == !(if same { clearing } else { removing })),
))]
pub(super) fn paired_presence(same: bool, removing: bool, clearing: bool, forward: bool, reverse: bool) -> bool {
    reverse != removing && forward != (if same { clearing } else { removing })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (value % 2 == 1),
))]
pub(super) fn index_member(value: u32) -> bool {
    value % 2 == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prior == value ==> !changed && sizes.0 == sizes.1),
))]
pub(super) fn index_replay(prior: Option<u32>, value: Option<u32>, changed: bool, sizes: (usize, usize)) -> bool {
    prior != value || (!changed && sizes.0 == sizes.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((lower is Some ==> lower->Some_0 < key) && (upper is Some ==> key < upper->Some_0)),
))]
pub(super) fn take_boundary(key: u32, lower: Option<u32>, upper: Option<u32>) -> bool {
    let below = match lower { Some(k) => k < key, None => true };
    below && match upper { Some(k) => key < k, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match value { Some(v) => at == Some((key, v)), None => match at { Some((k, _)) => k > key, None => true } }),
))]
pub(super) fn rank_payload(key: u32, value: Option<u32>, at: SlotHit) -> bool {
    match value {
        Some(v) => at == Some((key, v)),
        None => match at { Some((k, _)) => key < k, None => true },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (remaining == (if hits > 0 { hits - 1 } else { 0int }) && (second is Some) == (hits > 1)),
))]
pub(super) fn instant_suffix(hits: usize, remaining: usize, second: Option<i64>) -> bool {
    second.is_some() == (hits > 1) && if hits > 0 { remaining == hits - 1 } else { remaining == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ascending == Some((key, value)) && descending == ascending),
))]
pub(super) fn write_rank(key: u32, value: u32, ascending: SlotHit, descending: SlotHit) -> bool {
    ascending == Some((key, value)) && descending == ascending
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held is Some && first == held && last == held && extra is None),
))]
pub(super) fn alias_iteration(held: Option<u32>, first: Option<u32>, last: Option<u32>, extra: Option<u32>) -> bool {
    held.is_some() && first == held && last == held && extra.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == !present, out.1 == (prior == (if present { Some(item) } else { None })),
))]
pub(super) fn displacement_observation(item: u32, present: bool, prior: Option<u32>) -> (bool, bool) {
    let valid = match prior { Some(k) => present && k == item, None => !present };
    (!present, valid)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == live && (live is Some ==> item < live->Some_0)),
))]
pub(super) fn removal_successor(item: u32, saved: Option<u32>, live: Option<u32>) -> bool {
    saved == live && match live { Some(k) => item < k, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if equal { second is None && penultimate is None } else { second == Some(1) && penultimate == Some(0) }),
))]
pub(super) fn union_interior(equal: bool, second: Option<u32>, penultimate: Option<u32>) -> bool {
    if equal { second.is_none() && penultimate.is_none() }
    else { second == Some(1) && penultimate == Some(0) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (middle is Some && low == middle && high == middle && size == 1),
))]
pub(super) fn pop_survivor(middle: Option<u32>, low: Option<u32>, high: Option<u32>, size: usize) -> bool {
    middle.is_some() && low == middle && high == middle && size == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (one && other == !same && size == (if same { 1int } else { 2int })),
))]
pub(super) fn alias_union(size: usize, one: bool, other: bool, same: bool) -> bool {
    one && other != same && size == (if same { 1 } else { 2 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held == Some(9u32) && resumed == Some((7u32, 5u32)) && filtered == resumed),
))]
pub(super) fn duplicate_resume(held: Option<u32>, resumed: SlotHit, filtered: SlotHit) -> bool {
    held == Some(9) && resumed == Some((7, 5)) && filtered == resumed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        Some(k) => last == hit && k >= target,
        None => last == exhausted && (last is Some ==> last->Some_0 < target),
    }),
))]
pub(super) fn threshold_miss_tail(hit: Option<i32>, last: Option<i32>, exhausted: Option<i32>, target: i32) -> bool {
    match hit {
        Some(k) => last == hit && k >= target,
        None => last == exhausted && match last { Some(k) => k < target, None => true },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (resumed == third && (second is None ==> third is None)),
))]
pub(super) fn deleted_page_tail(second: SlotHit, third: SlotHit, resumed: SlotHit) -> bool {
    resumed == third && (second.is_some() || third.is_none())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (written == (if same { Some(0u32) } else { saved }) && taken == (if same { None } else { saved })),
))]
pub(super) fn fork_other_value(same: bool, written: Option<u32>, taken: Option<u32>, saved: Option<u32>) -> bool {
    if same { written == Some(0) && taken.is_none() } else { written == saved && taken == saved }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (local.0 == shared.0 && local.1 == shared.1 && (local.0 is None) == empty && (local.1 is None) == empty),
))]
pub(super) fn restored_set_edges(
    local: (Option<u32>, Option<u32>), shared: (Option<u32>, Option<u32>), empty: bool,
) -> bool {
    local.0 == shared.0 && local.1 == shared.1 && local.0.is_none() == empty && local.1.is_none() == empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (standard == shared && standard == (value is Some && value->Some_0 % 2 == 1)
        && actual == projected && actual == (if standard { value } else { None })),
))]
pub(super) fn index_key_state(
    value: Option<u32>, standard: bool, shared: bool, actual: Option<u32>, projected: Option<u32>,
) -> bool {
    let indexed = match value { Some(v) => v % 2 == 1, None => false };
    standard == indexed && shared == indexed && actual == projected && actual == (if indexed { value } else { None })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tree == Some((key, value)) && shared == tree),
))]
pub(super) fn endpoint_rank_row(key: u32, value: u32, tree: SlotHit, shared: SlotHit) -> bool {
    tree == Some((key, value)) && shared == tree
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (restored == saved && (held is Some ==> saved == Some((key, held->Some_0)))),
))]
pub(super) fn restored_rank_row(saved: SlotHit, restored: SlotHit, key: u32, held: Option<u32>) -> bool {
    restored == saved && match held { Some(v) => saved == Some((key, v)), None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hits <= 3 && (hits == 3 ==> second == Some(0i64) && previous == second)
        && (hits == 2 ==> second is Some && previous is Some && previous->Some_0 < second->Some_0)
        && (hits < 2 ==> second is None && previous is None)),
))]
pub(super) fn instant_middle(
    hits: usize, second: Option<i64>, previous: Option<i64>,
) -> bool {
    match (hits, previous, second) {
        (3, Some(0), Some(0)) => true,
        (2, Some(a), Some(b)) => a < b,
        (n, None, None) => n < 2,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == Some((key, step)) && extra is None),
))]
pub(super) fn write_singleton(key: u32, step: u32, first: SlotHit, extra: SlotHit) -> bool {
    first == Some((key, step)) && extra.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == Some(2u32) && last == Some(3u32) && extra is None),
))]
pub(super) fn alias_sorted_values(first: Option<u32>, last: Option<u32>, extra: Option<u32>) -> bool {
    first == Some(2) && last == Some(3) && extra.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first_one && last_other && !extra),
))]
pub(super) fn borrowed_union_order(first_one: bool, last_other: bool, extra: bool) -> bool {
    first_one && last_other && !extra
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (native == Some(item) && shared == native),
))]
pub(super) fn entered_rank_item(item: u32, native: Option<u32>, shared: Option<u32>) -> bool {
    native == Some(item) && shared == native
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == Some(0u32) && last == (if same { Some(0u32) } else { Some(1u32) })),
))]
pub(super) fn singleton_union_order(same: bool, first: Option<u32>, last: Option<u32>) -> bool {
    first == Some(0) && last == Some(if same { 0 } else { 1 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == Some(11u32) && lower == before && upper == Some(u32::MAX)),
))]
pub(super) fn split_middle(before: Option<u32>, lower: Option<u32>, upper: Option<u32>) -> bool {
    before == Some(11) && lower == before && upper == Some(u32::MAX)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (skip <= size && (forward is None) == (skip == size) && (reverse is None) == (skip == size)
        && (skip < size ==> forward == reverse)),
))]
pub(super) fn row_cut_mirror(forward: SlotHit, reverse: SlotHit, size: usize, skip: usize) -> bool {
    skip <= size && if skip == size { forward.is_none() && reverse.is_none() }
        else { forward.is_some() && forward == reverse }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lower <= through && hit == (if lower == through { None } else { at }) && (lower < through ==> at is Some)),
))]
pub(super) fn singleton_payload_rank(hit: SlotHit, at: SlotHit, lower: usize, through: usize) -> bool {
    if lower == through { hit.is_none() } else { lower < through && at.is_some() && hit == at }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (skip <= size && (front is Some) == (skip < size) && (back is Some) == (skip < size)),
))]
pub(super) fn set_cut_extents(size: usize, skip: usize, front: Option<u32>, back: Option<u32>) -> bool {
    skip <= size && front.is_some() == (skip < size) && back.is_some() == (skip < size)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!alias && sibling && other_tag && !missing && !third.0 && !third.1),
))]
pub(super) fn tag_alias_sibling(
    alias: bool, sibling: bool, other_tag: bool, missing: bool, third: (bool, bool),
) -> bool {
    !alias && sibling && other_tag && !missing && !third.0 && !third.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lo < key && key <= hi && target <= key),
))]
pub(super) fn threshold_candidate(lo: i32, hi: i32, target: i32, key: i32) -> bool {
    key >= target && key > lo && key <= hi
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lookup == Some(9u32) && front == Some((7u32, 9u32)) && back == Some((7u32, 5u32)) && least == back && extra is None),
))]
pub(super) fn duplicate_ends(lookup: Option<u32>, least: SlotHit, front: SlotHit, back: SlotHit, extra: SlotHit) -> bool {
    front == Some((7, 9)) && lookup == Some(9) && back == Some((7, 5)) && least == back && extra.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reverse == last && (reverse is None) == (visits == 0) && (first is None) == (visits == 0) && (first == reverse) == (visits <= 1)),
))]
pub(super) fn scan_reverse_start(visits: usize, first: Option<i32>, last: Option<i32>, reverse: Option<i32>) -> bool {
    reverse == last && first.is_none() == (visits == 0) && reverse.is_none() == (visits == 0)
        && (first == reverse) == (visits <= 1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (front == page.0 && back == (if page.2 is Some { page.2 } else { page.1 })
        && middle == (if page.2 is Some { page.1 } else { None }) && extra is None),
))]
pub(super) fn page_from_ends(page: SlotHits, front: SlotHit, back: SlotHit, middle: SlotHit, extra: SlotHit) -> bool {
    front == page.0 && extra.is_none() && match page.2 {
        Some(_) => back == page.2 && middle == page.1,
        None => back == page.1 && middle.is_none(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (low is Some && high is Some && low->Some_0.0 <= key && key <= high->Some_0.0
        && (low->Some_0.0 != key ==> removed_low == low) && (high->Some_0.0 != key ==> removed_high == high)
        && (removed_low is Some ==> removed_low->Some_0.0 != key) && (removed_high is Some ==> removed_high->Some_0.0 != key)),
))]
pub(super) fn fork_extrema(key: u32, low: SlotHit, high: SlotHit, removed_low: SlotHit, removed_high: SlotHit) -> bool {
    match (low, high) {
        (Some((a, _)), Some((b, _))) => {
            a <= key && key <= b && (a == key || removed_low == low) && (b == key || removed_high == high)
                && match removed_low { Some((k, _)) => k != key, None => true }
                && match removed_high { Some((k, _)) => k != key, None => true }
        }
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (front == (if rows.0 is Some { Some(0u32) } else if rows.1 is Some { Some(1u32) } else if rows.2 is Some { Some(u32::MAX) } else { None })
        && back == (if rows.2 is Some && (rows.0 is Some || rows.1 is Some) { Some(u32::MAX) }
            else if rows.0 is Some && rows.1 is Some { Some(1u32) } else { None })
        && middle == (if rows.0 is Some && rows.1 is Some && rows.2 is Some { Some(1u32) } else { None })),
))]
pub(super) fn slot_set_ends(rows: Slots, front: Option<u32>, back: Option<u32>, middle: Option<u32>) -> bool {
    let expected = match (rows.0.is_some(), rows.1.is_some(), rows.2.is_some()) {
        (true, true, true) => (Some(0), Some(u32::MAX), Some(1)),
        (true, false, true) => (Some(0), Some(u32::MAX), None),
        (false, true, true) => (Some(1), Some(u32::MAX), None),
        (true, true, false) => (Some(0), Some(1), None),
        (true, false, false) => (Some(0), None, None),
        (false, true, false) => (Some(1), None, None),
        (false, false, true) => (Some(u32::MAX), None, None),
        (false, false, false) => (None, None, None),
    };
    (front, back, middle) == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (native == shared && native == (if projected.2 is Some { Some(u32::MAX) } else if projected.1 is Some { Some(1u32) }
        else if projected.0 is Some { Some(0u32) } else { None })),
))]
pub(super) fn index_last(projected: Slots, native: Option<u32>, shared: Option<u32>) -> bool {
    let last = match projected {
        (_, _, Some(_)) => Some(u32::MAX),
        (_, Some(_), _) => Some(1),
        (Some(_), _, _) => Some(0),
        _ => None,
    };
    native == last && shared == last
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((maximum is Some) == (count > 0) && (first is Some) == (count > 1)
        && rest == (if count > 1 { count as int - 2 } else { 0int })
        && (first is Some ==> first->Some_0.0 < maximum->Some_0.0)),
))]
pub(super) fn interval_after_back(count: usize, maximum: SlotHit, first: SlotHit, rest: usize) -> bool {
    match (maximum, first) {
        (None, None) => count == 0 && rest == 0,
        (Some(_), None) => count == 1 && rest == 0,
        (Some((hi, _)), Some((lo, _))) => count >= 2 && rest == count - 2 && lo < hi,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (original == detached && (original is Some) == (rank > 0) && (original is Some ==> original->Some_0.0 < key)),
))]
pub(super) fn detached_predecessor(rank: usize, original: SlotHit, detached: SlotHit, key: u32) -> bool {
    original == detached && match original { Some((k, _)) => rank != 0 && k < key, None => rank == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hits <= 3 && pulls.0 == last && pulls.1 == (if hits >= 2 { first } else { None })
        && pulls.2 == (if hits == 3 { next } else { None })),
))]
pub(super) fn time_after_back(
    hits: usize, first: Option<i64>, next: Option<i64>, last: Option<i64>, pulls: (Option<i64>, Option<i64>, Option<i64>),
) -> bool {
    match hits {
        0 | 1 => pulls == (last, None, None),
        2 => pulls == (last, first, None),
        3 => pulls == (last, first, next),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((before.0 is Some ==> before.0->Some_0.0 < key) && (before.1 is Some ==> before.1->Some_0.0 > key) && after == before),
))]
pub(super) fn write_outer_frame(key: u32, before: (SlotHit, SlotHit), after: (SlotHit, SlotHit)) -> bool {
    let lower = match before.0 { Some((k, _)) => k < key, None => true };
    let upper = match before.1 { Some((k, _)) => k > key, None => true };
    lower && upper && before == after
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == Some(1u32) && live == Some(2u32) && !saved_more && !live_more),
))]
pub(super) fn alias_reverse_read(saved: Option<u32>, live: Option<u32>, saved_more: bool, live_more: bool) -> bool {
    !saved_more && !live_more && saved == Some(1) && live == Some(2)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (last_other && first_one && remaining == 0),
))]
pub(super) fn borrowed_reverse_union(last_other: bool, first_one: bool, remaining: usize) -> bool {
    remaining == 0 && first_one && last_other
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (native == Some(item) && shared == native && rest == below && above as int + below <= 2),
))]
pub(super) fn entered_reverse_rank(
    item: u32, above: usize, native: Option<u32>, shared: Option<u32>, rest: usize, below: usize,
) -> bool {
    above <= 2 && below <= 2 - above && shared == Some(item) && native == shared && rest == below
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (extra is None && last == (if same { Some(0u32) } else { Some(1u32) })
        && remaining == (if same { None } else { Some(0u32) })),
))]
pub(super) fn union_after_back(same: bool, last: Option<u32>, remaining: Option<u32>, extra: Option<u32>) -> bool {
    extra.is_none() && if same { last == Some(0) && remaining.is_none() }
        else { last == Some(1) && remaining == Some(0) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (upper == Some(u32::MAX) && lower == Some(11u32) && extra is None && retained == Some(0u32)),
))]
pub(super) fn split_reverse_drain(
    upper: Option<u32>, lower: Option<u32>, extra: Option<u32>, retained: Option<u32>,
) -> bool {
    retained == Some(0) && extra.is_none() && lower == Some(11) && upper == Some(u32::MAX)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (row.0 == key),
))]
pub(super) fn duplicate_filter(row: (u32, u32), key: u32) -> bool {
    lookup(row, key).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (actual == expected && (actual is Some ==> actual->Some_0 >= target)),
))]
pub(super) fn threshold_selection(expected: Option<i32>, actual: Option<i32>, target: i32) -> bool {
    actual == expected && match actual { Some(k) => k >= target, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (equal && original == rescanned),
))]
pub(super) fn restored_page(equal: bool, original: SlotHits, rescanned: SlotHits) -> bool {
    original == rescanned && equal
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (equal && prior == restored && sizes.0 == sizes.1),
))]
pub(super) fn map_rollback(equal: bool, prior: Option<u32>, restored: Option<u32>, sizes: (usize, usize)) -> bool {
    sizes.0 == sizes.1 && equal && restored == prior
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (local == shared && local.0 == (present == removing) && local.1 == local.0),
))]
pub(super) fn set_rollback(present: bool, removing: bool, local: (bool, bool), shared: (bool, bool)) -> bool {
    let changed = membership_changes(present, removing);
    local == (changed, changed) && shared == local
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] is None, out@[1] == Some(0u32), out@[2] == Some(u32::MAX),
))]
pub(super) fn index_replacements() -> [Option<u32>; 3] {
    [None, Some(0), Some(u32::MAX)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == prior, out@[1] == value,
))]
pub(super) fn index_priors(prior: Option<u32>, value: Option<u32>) -> [Option<u32>; 2] {
    [prior, value]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == after && (after is Some ==> after->Some_0.0 > key)),
))]
pub(super) fn write_suffix(key: u32, before: SlotHit, after: SlotHit) -> bool {
    before == after && match before { Some((k, _)) => k > key, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (successor == at_rank && (at_rank is Some ==> key < at_rank->Some_0.0)),
))]
pub(super) fn detached_payload(key: u32, successor: SlotHit, at_rank: SlotHit) -> bool {
    match successor {
        Some((k, v)) => key < k && at_rank == Some((k, v)),
        None => at_rank.is_none(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((first is Some) == (hits > 0) && hits as int == rest as int + (if first is Some { 1int } else { 0int })),
))]
pub(super) fn time_resume_count(hits: usize, first: Option<i64>, rest: usize) -> bool {
    match first { Some(_) => hits > 0 && rest == hits - 1, None => hits == 0 && rest == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old_row == (match displaced { Some(v) => Some((key, v)), None => None })),
))]
pub(super) fn write_displacement(key: u32, old_row: SlotHit, displaced: Option<u32>) -> bool {
    old_row == replacement(key, displaced)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (refused && before == (equal, other) && equal is Some && other is None),
))]
pub(super) fn alias_refusal_frame(
    before: (Option<u32>, Option<u32>), equal: Option<u32>, other: Option<u32>, refused: bool,
) -> bool {
    refused && equal.is_some() && other.is_none() && before == (equal, other)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (joined == (left || right) && left != right),
))]
pub(super) fn borrowed_union_sources(left: bool, right: bool, joined: bool) -> bool {
    joined && (left != right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next == shared && (next is None) == (above == 0) && (next is Some ==> next->Some_0 > item)),
))]
pub(super) fn entry_suffix(item: u32, above: usize, next: Option<u32>, shared: Option<u32>) -> bool {
    next == shared && match next { None => above == 0, Some(k) => above > 0 && item < k }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if same { 0usize } else { 1usize }),
))]
pub(super) fn union_last_index(same: bool) -> usize {
    if same { 0 } else { 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!retained && above == Some(cut) && (below is Some ==> below->Some_0 < cut)),
))]
pub(super) fn split_boundary(cut: u32, below: Option<u32>, above: Option<u32>, retained: bool) -> bool {
    !retained && above == Some(cut) && match below { Some(k) => k < cut, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reversed == (least, odd) && held != back),
))]
pub(super) fn duplicate_cut_stability(
    least: SlotHit, odd: SlotHit, reversed: (SlotHit, SlotHit), held: Option<u32>, back: Option<u32>,
) -> bool {
    reversed == (least, odd) && held != back
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (first, last) {
        (None, None) => count == 0,
        (Some(a), Some(b)) => count > 0 && a <= b && (a == b) == (count == 1),
        _ => false,
    }),
))]
pub(super) fn scan_endpoints(count: usize, first: Option<i32>, last: Option<i32>) -> bool {
    match (first, last) {
        (None, None) => count == 0,
        (Some(a), Some(b)) => if count == 1 { a == b } else { count > 1 && a < b },
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reverse == (if page.2 is Some { (page.2, page.1, page.0) }
        else if page.1 is Some { (page.1, page.0, None) } else { (page.0, None, None) })),
))]
pub(super) fn page_reverse_order(page: SlotHits, reverse: SlotHits) -> bool {
    match page {
        (a, b, Some(c)) => reverse == (Some(c), b, a),
        (a, Some(b), None) => reverse == (Some(b), a, None),
        (a, None, None) => reverse == (a, None, None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (equal == !same && (same ==> left is None && right is Some) && (!same ==> left == right)),
))]
pub(super) fn fork_reunion(same: bool, equal: bool, left: Option<u32>, right: Option<u32>) -> bool {
    if same { !equal && left.is_none() && right.is_some() } else { equal && left == right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed.0 == observed.1 && observed.0 == (if probe == second.0 { !second.1 }
        else if probe == first.0 { !first.1 } else { prior })),
))]
pub(super) fn paired_set_frame(
    probe: u32, first: (u32, bool), second: (u32, bool), prior: bool, observed: (bool, bool),
) -> bool {
    let middle = if probe == first.0 { !first.1 } else { prior };
    let last = if probe == second.0 { !second.1 } else { middle };
    observed == (last, last)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (undo == (value, indexed(prior) != indexed(value)) && restored == (true, true)),
))]
pub(super) fn index_round_trip(
    prior: Option<u32>, value: Option<u32>, undo: (Option<u32>, bool), restored: (bool, bool),
) -> bool {
    undo.0 == value && undo.1 == (odd_payload(prior).is_some() != odd_payload(value).is_some())
        && restored.0 && restored.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prior == tree && tree == shared && (prior is Some ==> prior->Some_0.0 < key)),
))]
pub(super) fn write_predecessor(key: u32, prior: SlotHit, tree: SlotHit, shared: SlotHit) -> bool {
    tree == prior && shared == prior && match prior { Some((k, _)) => k < key, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (removed == held && missing is None && original == (match held { Some(v) => Some((key, v)), None => None })),
))]
pub(super) fn detached_read(
    key: u32, held: Option<u32>, removed: Option<u32>, original: SlotHit, missing: Option<u32>,
) -> bool {
    removed == held && missing.is_none() && original == replacement(key, held)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hits as int == left as int + right as int && (starts.0 is Some) == (left > 0)
        && (starts.1 is Some) == (right > 0)),
))]
pub(super) fn time_partition_sizes(hits: usize, left: usize, right: usize, starts: (Option<i64>, Option<i64>)) -> bool {
    left <= hits && hits - left == right && starts.0.is_some() == (left != 0) && starts.1.is_some() == (right != 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (below == Some((key, value)) && above == below),
))]
pub(super) fn write_from_ends(key: u32, value: u32, below: SlotHit, above: SlotHit) -> bool {
    below == Some((key, value)) && above == Some((key, value))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == (before, before) && live == (Some(2u32), Some(2u32)) && before != live.0),
))]
pub(super) fn borrowed_map_versions(
    before: Option<u32>, saved: (Option<u32>, Option<u32>), live: (Option<u32>, Option<u32>),
) -> bool {
    saved.0 == before && saved.1 == before && live.0 == Some(2) && live.1 == live.0 && before != live.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (common == 0 && joined as int == left as int + right as int),
))]
pub(super) fn borrowed_union_partition(left: usize, right: usize, joined: usize, common: usize) -> bool {
    common == 0 && left <= joined && joined - left == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (native == shared && (native is None) == (below == 0) && (native is Some ==> native->Some_0 < item)),
))]
pub(super) fn entry_predecessor(item: u32, native: Option<u32>, shared: Option<u32>, below: usize) -> bool {
    shared == native && match native { Some(k) => below > 0 && k < item, None => below == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved is Some && extra is None && common == (if same { saved } else { None })),
))]
pub(super) fn singleton_intersection(same: bool, common: Option<u32>, extra: Option<u32>, saved: Option<u32>) -> bool {
    saved.is_some() && extra.is_none() && if same { common == saved } else { common.is_none() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (original == (low, last, high) && low is Some && last is Some && high is Some
        && low->Some_0 < last->Some_0 && last->Some_0 < high->Some_0),
))]
pub(super) fn pop_reassembly(
    original: (Option<u32>, Option<u32>, Option<u32>), low: Option<u32>, high: Option<u32>, last: Option<u32>,
) -> bool {
    match (low, last, high) {
        (Some(a), Some(b), Some(c)) => a < b && b < c && original == (low, last, high),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == old(map).held(src),
        out.1 == (if src == dst || out.0 is None { None } else { old(map).held(dst) }),
        forall|k: u32| #[trigger] final(map).held(k) == (if k == dst && out.0 is Some { out.0 }
            else if k == src { None } else { old(map).held(k) }),
))]
pub(super) fn transfer_row<M: Rows<u32, u32>>(
    map: &mut M, src: u32, dst: u32,
) -> (Option<u32>, Option<u32>) {
    let moved = map.take(&src);
    let displaced = match moved {
        Some(value) => {
            let prior = read_value(map, dst);
            map.set(dst, value);
            prior
        }
        None => None,
    };
    (moved, displaced)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == old(set).has(src),
        out.1 == (out.0 && (src == dst || !old(set).has(dst))),
        out.2 == (forall|k: u32| k != src ==> !#[trigger] old(set).has(k)),
        forall|k: u32| #[trigger] final(set).has(k)
            == ((k != src && old(set).has(k)) || (k == dst && out.0)),
))]
pub(super) fn transfer_member<S: Members<u32> + EmptyGroup<u32>>(
    set: &mut S, src: u32, dst: u32,
) -> (bool, bool, bool) {
    let (removed, vacant) = leave_and_check_empty(set, &src);
    let added = removed && set.enter(dst);
    (removed, added, vacant)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if moved is None { prior } else if probe == dst { moved }
        else if probe == src { None } else { prior }),
))]
fn transfer_cell(src: u32, dst: u32, probe: u32, prior: Option<u32>, moved: Option<u32>) -> Option<u32> {
    if moved.is_some() && probe == dst { moved }
    else if moved.is_some() && probe == src { None }
    else { prior }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if moved is None { rows.0 } else if dst == 0 { moved }
            else if src == 0 { None } else { rows.0 }),
        out.1 == (if moved is None { rows.1 } else if dst == 1 { moved }
            else if src == 1 { None } else { rows.1 }),
        out.2 == (if moved is None { rows.2 } else if dst == u32::MAX { moved }
            else if src == u32::MAX { None } else { rows.2 }),
))]
pub(super) fn transfer_slots(rows: Slots, src: u32, dst: u32, moved: Option<u32>) -> Slots {
    (
        transfer_cell(src, dst, 0, rows.0, moved),
        transfer_cell(src, dst, 1, rows.1, moved),
        transfer_cell(src, dst, u32::MAX, rows.2, moved),
    )
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (result.0 == source && result.1 == (if same || source is None { None } else { target })),
))]
pub(super) fn transfer_result(
    same: bool, source: Option<u32>, target: Option<u32>, result: (Option<u32>, Option<u32>),
) -> bool {
    result.0 == source && result.1 == if source.is_some() && !same { target } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == right && left.0 == (result.0 is Some)
        && left.1 == (result.0 is Some && result.1 is None)),
))]
pub(super) fn transfer_flags(
    result: (Option<u32>, Option<u32>), left: (bool, bool, bool), right: (bool, bool, bool),
) -> bool {
    left == right && left.0 == result.0.is_some() && left.1 == (left.0 && result.1.is_none())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (vacant == (before == (if removed { 1int } else { 0int }))),
))]
pub(super) fn transfer_gap(before: usize, removed: bool, vacant: bool) -> bool {
    vacant == if removed { before == 1 } else { before == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == after + (if displaced is Some { 1int } else { 0int })),
))]
pub(super) fn transfer_size(before: usize, after: usize, displaced: Option<u32>) -> bool {
    if displaced.is_some() { before > 0 && after == before - 1 } else { after == before }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map.held(key) == expected && set.has(key) == (expected is Some)
        && shared == (expected is Some)),
))]
pub(super) fn transfer_index<M: Tables<u32, u32>, S: super::Asked<u32>>(
    map: &M, set: &S, key: u32, expected: Option<u32>, shared: bool,
) -> bool {
    let present = set.holds(&key);
    read_value(map, key) == expected && present == expected.is_some() && shared == present
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match expected {
        Some(value) => hit == Some((key, value)),
        None => hit is None,
    }),
))]
pub(super) fn transfer_singleton(key: u32, expected: Option<u32>, hit: SlotHit) -> bool {
    hit == replacement(key, expected)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match row {
        Some((k, _)) => member == Some(k) && shared == Some(k),
        None => member is None && shared is None,
    }),
))]
pub(super) fn transfer_rank(row: SlotHit, member: Option<u32>, shared: Option<u32>) -> bool {
    row_key(row) == member && member == shared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_map == same_set && same_set == (alias || moved is None)),
))]
pub(super) fn transfer_snapshot(alias: bool, moved: Option<u32>, same_map: bool, same_set: bool) -> bool {
    same_map == same_set && same_map == (alias || moved.is_none())
}

// Compare inclusive prefix sizes across edits, including cuts at the edited key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before + (if added { 1int } else { 0int })
        == after + (if removed { 1int } else { 0int })),
))]
fn prefix_delta(before: usize, after: usize, removed: bool, added: bool) -> bool {
    if removed == added { before == after }
    else if removed { before > 0 && before - 1 == after }
    else { after > 0 && after - 1 == before }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (sizes.0 + (if key <= cut && written is Some { 1int } else { 0int })
        == sizes.1 + (if key <= cut && prior is Some { 1int } else { 0int })),
))]
pub(super) fn edit_prefix(
    key: u32, cut: u32, prior: Option<u32>, written: Option<u32>, sizes: (usize, usize),
) -> bool {
    if key > cut { sizes.0 == sizes.1 }
    else { edit_extent(sizes.0, sizes.1, prior, written) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (sizes.0 + (if key <= cut && indexed(written) { 1int } else { 0int })
        == sizes.1 + (if key <= cut && indexed(prior) { 1int } else { 0int })),
))]
pub(super) fn index_prefix(
    key: u32, cut: u32, prior: Option<u32>, written: Option<u32>, sizes: (usize, usize),
) -> bool {
    edit_prefix(key, cut, odd_payload(prior), odd_payload(written), sizes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before + (if flags.1 && dst <= cut { 1int } else { 0int })
        == after + (if flags.0 && src <= cut { 1int } else { 0int })),
))]
pub(super) fn transfer_prefix(
    src: u32, dst: u32, cut: u32, flags: (bool, bool, bool), before: usize, after: usize,
) -> bool {
    prefix_delta(before, after, flags.0 && src <= cut, flags.1 && dst <= cut)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (written == taken + (if key <= cut { 1int } else { 0int })),
))]
pub(super) fn fork_prefix(key: u32, cut: u32, written: usize, taken: usize) -> bool {
    if key > cut { written == taken } else { written > 0 && written - 1 == taken }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before + (if key <= cut && !removing { 1int } else { 0int })
        == after + (if key <= cut && present { 1int } else { 0int })),
))]
pub(super) fn member_prefix(
    key: u32, cut: u32, present: bool, removing: bool, before: usize, after: usize,
) -> bool {
    prefix_delta(before, after, present && key <= cut, !removing && key <= cut)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (strict.0 == strict.1 && inclusive.0 == inclusive.1
        && inclusive.0 == strict.0 + (if present { 1int } else { 0int })),
))]
pub(super) fn adapter_ranks(strict: (usize, usize), inclusive: (usize, usize), present: bool) -> bool {
    strict.0 == strict.1 && inclusive.0 == inclusive.1 && singleton_ranks(present, strict.0, inclusive.0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match row {
        Some((key, _)) => key <= cut && local == Some(key) && shared == Some(key),
        None => local is None && shared is None,
    }),
))]
pub(super) fn prefix_maximum(cut: u32, row: SlotHit, local: Option<u32>, shared: Option<u32>) -> bool {
    transfer_rank(row, local, shared) && match local { Some(k) => k <= cut, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match row {
        Some((key, _)) => cut < key && local == Some(key) && shared == Some(key),
        None => local is None && shared is None,
    }),
))]
pub(super) fn suffix_minimum(cut: u32, row: SlotHit, local: Option<u32>, shared: Option<u32>) -> bool {
    transfer_rank(row, local, shared) && match shared { Some(k) => k > cut, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == right && (left is Some ==> left->Some_0.0 < key)),
))]
pub(super) fn fork_predecessor(key: u32, left: SlotHit, right: SlotHit) -> bool {
    left == right && match right { Some((k, _)) => k < key, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == right && (left is Some ==> key < left->Some_0.0)),
))]
pub(super) fn fork_successor(key: u32, left: SlotHit, right: SlotHit) -> bool {
    left == right && match left { Some((k, _)) => k > key, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        Some((k, v)) => k == key && v % 2 == 1 && first == Some(key),
        None => first is None || first->Some_0 > key,
    }),
))]
pub(super) fn index_ceiling(key: u32, hit: SlotHit, first: Option<u32>) -> bool {
    match hit {
        Some((k, v)) => first == Some(k) && k == key && index_member(v),
        None => match first { Some(k) => k > key, None => true },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if skip < size { remaining + skip + 1 == size } else { remaining == 0 }),
))]
fn after_nth(size: usize, skip: usize, remaining: usize) -> bool {
    if skip >= size { remaining == 0 } else { remaining == size - skip - 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forward == reverse && (hit is Some) == (skip < size)
        && (if hit is Some { forward + skip + 1 == size } else { forward == 0 })),
))]
pub(super) fn nth_balance(size: usize, skip: usize, hit: Option<u32>, forward: usize, reverse: usize) -> bool {
    forward == reverse && hit.is_some() == (skip < size) && after_nth(size, skip, reverse)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        Some((k, v)) => k == key && last == Some((key, v)),
        None => last is None || last->Some_0.0 < key,
    }),
))]
pub(super) fn singleton_floor(key: u32, hit: SlotHit, last: SlotHit) -> bool {
    match hit {
        Some((k, _)) => k == key && hit == last,
        None => match last { Some((k, _)) => k < key, None => true },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        Some((k, v)) => k == key && first == Some((key, v)),
        None => first is None || first->Some_0.0 > key,
    }),
))]
pub(super) fn singleton_ceiling(key: u32, hit: SlotHit, first: SlotHit) -> bool {
    match first {
        Some((k, _)) if k == key => hit == first,
        Some((k, _)) => hit.is_none() && k > key,
        None => hit.is_none(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (at == hit && (hit is Some) == (below < total)
        && (hit is Some ==> target <= hit->Some_0)),
))]
pub(super) fn threshold_at_rank(target: i32, below: usize, total: usize, hit: Option<i32>, at: Option<i32>) -> bool {
    at == hit && match at { Some(k) => below < total && k >= target, None => below >= total }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (second == at && (second is Some) == (excluded + 1 < included)),
))]
pub(super) fn second_instant_rank(excluded: usize, included: usize, second: Option<i64>, at: Option<i64>) -> bool {
    at == second && at.is_some() == (included > excluded && included - excluded > 1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        Some((k, _)) => first == hit && count > 0 && k <= through,
        None => first is None && count == 0,
    }),
))]
pub(super) fn eligible_head(hit: SlotHit, first: SlotHit, count: usize, through: u32) -> bool {
    hit == first && match first { Some((k, _)) => k <= through && count != 0, None => count == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match last {
        Some((k, _)) => count > 0 && (after is Some ==> after->Some_0 < k)
            && last == (if count == 1 { page.0 } else if count == 2 { page.1 } else { page.2 }) && count <= 3,
        None => count == 0 && page == (None, None, None),
    }),
))]
pub(super) fn eligible_tail(page: SlotHits, last: SlotHit, count: usize, after: Option<u32>) -> bool {
    match last {
        None => count == 0 && page == (None, None, None),
        Some((k, _)) => in_range(k, after, None) && match count {
            1 => page.0 == last,
            2 => page.1 == last,
            3 => page.2 == last,
            _ => false,
        },
    }
}

// Loading a sparse fixture leaves previously populated keys alone at missing slots.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures forall|k: u32| #[trigger] final(map).held(k)
        == (if k == key && value is Some { value } else { old(map).held(k) }),
))]
pub(super) fn seed_row<M: Edited<u32, u32>>(map: &mut M, key: u32, value: Option<u32>) {
    if let Some(v) = value { map.set(key, v); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures forall|k: u32| #[trigger] final(set).has(k)
        == (old(set).has(k) || (k == key && value is Some)),
))]
pub(super) fn seed_member<S: Members<u32>>(set: &mut S, key: u32, value: Option<u32>) {
    if value.is_some() { set.enter(key); }
}

// The model permutes lookup keys. The adapters instead displace and reinstall entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if key == left { right } else if key == right { left } else { key }),
))]
pub(super) fn swap_key(key: u32, left: u32, right: u32) -> u32 {
    if key == right { left } else if key == left { right } else { key }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(map).held(left), old(map).held(right)),
        forall|k: u32| #[trigger] final(map).held(k) ==
            (if k == left { out.1 } else if k == right { out.0 } else { old(map).held(k) }),
))]
pub(super) fn swap_rows<M: Rows<u32, u32>>(map: &mut M, left: u32, right: u32) -> (Option<u32>, Option<u32>) {
    let a = map.take(&left);
    let b = if left == right { a } else { map.take(&right) };
    seed_row(map, left, b);
    seed_row(map, right, a);
    (a, b)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(set).has(left), old(set).has(right)),
        forall|k: u32| #[trigger] final(set).has(k) ==
            (if k == left { out.1 } else if k == right { out.0 } else { old(set).has(k) }),
))]
pub(super) fn swap_members<S: Members<u32>>(set: &mut S, left: u32, right: u32) -> (bool, bool) {
    let (a, b) = leave_pair(set, &left, &right);
    if a { set.enter(right); }
    if b { set.enter(left); }
    (a, if left == right { a } else { b })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prior == expected && local == (indexed(expected.0), indexed(expected.1)) && shared == local),
))]
pub(super) fn swap_displaced(
    expected: (Option<u32>, Option<u32>), prior: (Option<u32>, Option<u32>), local: (bool, bool), shared: (bool, bool),
) -> bool {
    prior == expected && local == shared && local == (odd_payload(prior.0).is_some(), odd_payload(prior.1).is_some())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_map == (prior.0 == prior.1) && same_local == (indexed(prior.0) == indexed(prior.1))
        && same_shared == same_local),
))]
pub(super) fn swap_snapshot(
    prior: (Option<u32>, Option<u32>), same_map: bool, same_local: bool, same_shared: bool,
) -> bool {
    same_map == (prior.0 == prior.1) && same_local == same_shared
        && same_shared == (odd_payload(prior.0).is_some() == odd_payload(prior.1).is_some())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == after && after.1 == shared && after.1 <= after.0),
))]
pub(super) fn swap_sizes(before: (usize, usize), after: (usize, usize), shared: usize) -> bool {
    before == after && shared == before.1 && shared <= after.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map.held(key) == saved.held(if key == left { right } else if key == right { left } else { key })),
))]
pub(super) fn swap_lookup<M: Tables<u32, u32>, N: Tables<u32, u32>>(
    map: &M, saved: &N, key: u32, left: u32, right: u32,
) -> bool {
    read_value(map, key) == read_value(saved, swap_key(key, left, right))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        Some((k, v)) => k == key && value == Some(v) && v % 2 == 1 && member == Some(key),
        None => !indexed(value) && (member is Some ==> member->Some_0 > key),
    }),
))]
pub(super) fn swap_ceiling(key: u32, value: Option<u32>, hit: SlotHit, member: Option<u32>) -> bool {
    hit == replacement(key, odd_payload(value)) && match member {
        Some(k) => if hit.is_some() { k == key } else { k > key },
        None => hit.is_none(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match row {
        Some((k, v)) => local == Some(k) && shared == local && v % 2 == 1,
        None => local is None && shared is None,
    }),
))]
pub(super) fn swap_rank(row: SlotHit, local: Option<u32>, shared: Option<u32>) -> bool {
    transfer_rank(row, local, shared) && match row { Some((_, v)) => index_member(v), None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (undo == (prior.1, prior.0) && restored == (true, true, true)),
))]
pub(super) fn swap_restored(
    prior: (Option<u32>, Option<u32>), undo: (Option<u32>, Option<u32>), restored: (bool, bool, bool),
) -> bool {
    undo.0 == prior.1 && undo.1 == prior.0 && restored.0 && restored.1 && restored.2
}

// Seed the persistent map and both membership views from the same sparse row.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures forall|k: u32| #[trigger] final(map).held(k)
            == (if k == key && value is Some { value } else { old(map).held(k) }),
        forall|k: u32| #[trigger] final(local).has(k) == (old(local).has(k) || (k == key && value is Some)),
        forall|k: u32| #[trigger] final(shared).has(k) == (old(shared).has(k) || (k == key && value is Some)),
))]
pub(super) fn seed_transfer<M: Edited<u32, u32>, A: Members<u32>, B: Members<u32>>(
    map: &mut M, local: &mut A, shared: &mut B, key: u32, value: Option<u32>,
) {
    seed_row(map, key, value);
    seed_member(local, key, value);
    seed_member(shared, key, value);
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures forall|k: u32| #[trigger] final(map).held(k)
            == (if k == key && value is Some { value } else { old(map).held(k) }),
        forall|k: u32| #[trigger] final(local).has(k) == (old(local).has(k) || (k == key && indexed(value))),
        forall|k: u32| #[trigger] final(shared).has(k) == (old(shared).has(k) || (k == key && indexed(value))),
))]
pub(super) fn seed_odd_index<M: Edited<u32, u32>, A: Members<u32>, B: Members<u32>>(
    map: &mut M, local: &mut A, shared: &mut B, key: u32, value: Option<u32>,
) {
    seed_row(map, key, value);
    let odd = odd_payload(value);
    seed_member(local, key, odd);
    seed_member(shared, key, odd);
}

// Undo a move using only its displacement record, without consulting the snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if record.0 is Some { old(map).held(dst) } else { None }),
        forall|k: u32| #[trigger] final(map).held(k) ==
            (if record.0 is None { old(map).held(k) }
             else if k == src { record.0 } else if k == dst { record.1 } else { old(map).held(k) }),
))]
pub(super) fn undo_transfer<M: Rows<u32, u32>>(
    map: &mut M, src: u32, dst: u32, record: (Option<u32>, Option<u32>),
) -> Option<u32> {
    if let Some(value) = record.0 {
        let removed = map.take(&dst);
        seed_row(map, dst, record.1);
        map.set(src, value);
        removed
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (added && old(set).has(dst)),
        out.1 == (removed && (!old(set).has(src) || (added && src == dst))),
        forall|k: u32| #[trigger] final(set).has(k) ==
            ((k == src && removed) || (old(set).has(k) && !(k == dst && added))),
))]
pub(super) fn undo_member_move<S: Members<u32>>(
    set: &mut S, src: u32, dst: u32, removed: bool, added: bool,
) -> (bool, bool) {
    let cleared = added && set.leave(&dst);
    let restored = removed && set.enter(src);
    (cleared, restored)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == old(map).held(src),
        forall|k: u32| #[trigger] final(map).held(k) == old(map).held(k),
))]
pub(super) fn temporary_transfer<M: Rows<u32, u32>>(map: &mut M, src: u32, dst: u32) -> Option<u32> {
    let record = transfer_row(map, src, dst);
    undo_transfer(map, src, dst, record)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(set).has(src) && (src == dst || !old(set).has(dst)), old(set).has(src)),
        forall|k: u32| #[trigger] final(set).has(k) == old(set).has(k),
))]
pub(super) fn temporary_member_move<S: Members<u32> + EmptyGroup<u32>>(
    set: &mut S, src: u32, dst: u32,
) -> (bool, bool) {
    let (removed, added, _) = transfer_member(set, src, dst);
    undo_member_move(set, src, dst, removed, added)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map.held(src) == (if src == dst { saved.held(src) } else { None })
        && map.held(dst) == (if saved.held(src) is Some { saved.held(src) } else { saved.held(dst) })),
))]
pub(super) fn transfer_endpoints<M: Tables<u32, u32>>(map: &M, saved: &M, src: u32, dst: u32) -> bool {
    let moved = read_value(saved, src);
    let target = match moved { Some(_) => moved, None => read_value(saved, dst) };
    read_value(map, dst) == target && read_value(map, src) == if src == dst { target } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((key != src && key != dst) ==> (map.held(key) == saved.held(key)
        && set.has(key) == original.has(key))),
))]
pub(super) fn transfer_frame<M: Tables<u32, u32>, S: super::Asked<u32>>(
    map: &M, saved: &M, set: &S, original: &S, src: u32, dst: u32, key: u32,
) -> bool {
    key == src || key == dst ||
        (read_value(map, key) == read_value(saved, key) && set.holds(&key) == original.holds(&key))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (before == local + (if removed && !added { 1int } else { 0int })
        && local == shared && (added ==> removed)),
))]
pub(super) fn transfer_sizes(before: usize, local: usize, shared: usize, removed: bool, added: bool) -> bool {
    local == shared && if added { removed && before == local }
        else if removed { before > 0 && shared == before - 1 } else { before == shared }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (recovered == source && replay == source && moved == source),
))]
pub(super) fn transfer_recovery(
    source: Option<u32>, moved: Option<u32>, recovered: Option<u32>, replay: Option<u32>,
) -> bool {
    moved == recovered && recovered == replay && replay == source
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (local == (forward.1, forward.0) && shared == local && replay == local),
))]
pub(super) fn transfer_reversal(
    forward: (bool, bool, bool), local: (bool, bool), shared: (bool, bool), replay: (bool, bool),
) -> bool {
    local == shared && shared == replay && replay.0 == forward.1 && replay.1 == forward.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same == (true, true, true) && sizes == (before, before, before)),
))]
pub(super) fn transfer_restored(before: usize, sizes: (usize, usize, usize), same: (bool, bool, bool)) -> bool {
    same.0 && same.1 && same.2 && sizes.0 == before && sizes.1 == sizes.0 && sizes.2 == sizes.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(source).held(key), old(target).held(key)),
        forall|k: u32| #[trigger] final(source).held(k) == (if k == key { None } else { old(source).held(k) }),
        forall|k: u32| #[trigger] final(target).held(k) ==
            (if k == key && out.0 is Some { out.0 } else { old(target).held(k) }),
))]
pub(super) fn drain_row<M: Rows<u32, u32>>(
    source: &mut M, target: &mut M, key: u32,
) -> (Option<u32>, Option<u32>) {
    let prior = read_value(target, key);
    let moved = source.take(&key);
    seed_row(target, key, moved);
    (moved, prior)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(source).has(key), old(source).has(key) && !old(target).has(key)),
        forall|k: u32| #[trigger] final(source).has(k) == (old(source).has(k) && k != key),
        forall|k: u32| #[trigger] final(target).has(k) == (old(target).has(k) || (k == key && out.0)),
))]
pub(super) fn drain_member<S: Members<u32>>(source: &mut S, target: &mut S, key: u32) -> (bool, bool) {
    let removed = source.leave(&key);
    let added = removed && target.enter(key);
    (removed, added)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows.0, if cut >= 1 { rows.1 } else { None }, if cut == u32::MAX { rows.2 } else { None }),
))]
pub(super) fn drain_prefix(rows: Slots, cut: u32) -> Slots {
    (rows.0, if cut == 0 { None } else { rows.1 }, if cut < u32::MAX { None } else { rows.2 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (None::<u32>, if cut < 1 { rows.1 } else { None }, if cut < u32::MAX { rows.2 } else { None }),
))]
pub(super) fn drain_suffix(rows: Slots, cut: u32) -> Slots {
    (None, if cut == 0 { rows.1 } else { None }, if cut == u32::MAX { None } else { rows.2 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if moved is Some { moved } else { prior }),
))]
pub(super) fn drain_value(moved: Option<u32>, prior: Option<u32>) -> Option<u32> {
    match moved { Some(_) => moved, None => prior }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if moved.0 is Some { moved.0 } else { base.0 },
            if moved.1 is Some { moved.1 } else { base.1 },
            if moved.2 is Some { moved.2 } else { base.2 }),
))]
pub(super) fn drain_overlay(base: Slots, moved: Slots) -> Slots {
    (drain_value(moved.0, base.0), drain_value(moved.1, base.1), drain_value(moved.2, base.2))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == expected && replay.0 is None
        && replay.1 == (if expected.0 is Some { expected.0 } else { expected.1 })),
))]
pub(super) fn drain_record(
    expected: (Option<u32>, Option<u32>), observed: (Option<u32>, Option<u32>), replay: (Option<u32>, Option<u32>),
) -> bool {
    observed == expected && replay.0.is_none() && replay.1 == drain_value(observed.0, observed.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (local == (record.0 is Some, record.0 is Some && record.1 is None) && shared == local),
))]
pub(super) fn drain_flags(
    record: (Option<u32>, Option<u32>), local: (bool, bool), shared: (bool, bool),
) -> bool {
    local == shared && local.0 == record.0.is_some() && local.1 == (local.0 && record.1.is_none())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((flags.1 ==> flags.0) && before.0 == after.0 + (if flags.0 { 1int } else { 0int })
        && after.1 == before.1 + (if flags.1 { 1int } else { 0int })),
))]
pub(super) fn drain_sizes(before: (usize, usize), after: (usize, usize), flags: (bool, bool)) -> bool {
    let shrank = if flags.0 { before.0 > 0 && before.0 - 1 == after.0 } else { before.0 == after.0 };
    let grew = if flags.1 { after.1 > 0 && after.1 - 1 == before.1 } else { before.1 == after.1 };
    shrank && grew && (!flags.1 || flags.0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map.held(key) == expected && local.has(key) == (expected is Some) && shared == (expected is Some)),
))]
pub(super) fn drain_probe<M: Tables<u32, u32>, S: super::Asked<u32>>(
    map: &M, local: &S, key: u32, shared: bool, expected: Option<u32>,
) -> bool {
    let value = read_value(map, key);
    value == expected && local.holds(&key) == shared && shared == value.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next == first && match next {
        None => index is None,
        Some((k, _)) => k > cut && index == Some(k),
    }),
))]
pub(super) fn drain_frontier(cut: u32, next: SlotHit, first: SlotHit, index: Option<u32>) -> bool {
    next == first && match first {
        Some((key, _)) => index == Some(key) && cut < key,
        None => index.is_none(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows == members && ((rows == 0) <==> (forall|k: u32| !#[trigger] group.has(k)))),
))]
pub(super) fn drain_empty<S: EmptyGroup<u32>>(group: &S, rows: usize, members: usize) -> bool {
    let empty = group.is_none();
    members == rows && empty == (members == 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved.held(key) == prior && original.held(key) == prior
        && saved_member == (prior is Some) && original_member == (prior is Some)),
))]
pub(super) fn drain_snapshot<M: Tables<u32, u32>, N: Tables<u32, u32>>(
    saved: &M, original: &N, key: u32, prior: Option<u32>, saved_member: bool, original_member: bool,
) -> bool {
    let value = read_value(saved, key);
    value == prior && read_value(original, key) == value && saved_member == original_member
        && original_member == value.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rows.0 is Some { Some(10u32) } else { None },
            if rows.1 is Some { Some(11u32) } else { None },
            if rows.2 is Some { Some(12u32) } else { None }),
))]
pub(super) fn drain_base(rows: Slots) -> Slots {
    (if rows.0.is_some() { Some(10) } else { None },
     if rows.1.is_some() { Some(11) } else { None },
     if rows.2.is_some() { Some(12) } else { None })
}

// A successful nth consumes its skipped prefix and the hit. A miss exhausts the cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank < size { hit && rank + 1 + rest == size } else { !hit && rest == 0 }),
))]
pub(super) fn rank_residue(size: usize, rank: usize, hit: bool, rest: usize) -> bool {
    hit == (rank < size) && after_nth(size, rank, rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if lower < size {
        at is Some && lower + 1 + rest == size &&
            (if hit is Some { hit == at && hit->Some_0.0 == key } else { at->Some_0.0 > key })
    } else { lower == size && hit is None && at is None && rest == 0 }),
))]
pub(super) fn singleton_residue(key: u32, size: usize, lower: usize, hit: SlotHit, at: SlotHit, rest: usize) -> bool {
    lower <= size && rank_residue(size, lower, at.is_some(), rest) && match at {
        Some((k, _)) if k == key => hit == at,
        Some((k, _)) => k > key && hit.is_none(),
        None => hit.is_none(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (below <= total && (match hit {
        Some(k) => k >= target && below + 1 + rest == total,
        None => below == total && rest == 0,
    })),
))]
pub(super) fn threshold_residue(total: usize, below: usize, target: i32, hit: Option<i32>, rest: usize) -> bool {
    below <= total && rank_residue(total, below, hit.is_some(), rest)
        && match hit { Some(k) => target <= k, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == observed && (first is Some ==> (through is Some ==> first->Some_0.0 <= through->Some_0))
        && count == rest + (if first is Some { 1int } else { 0int }) && (first is None ==> rest == 0)),
))]
pub(super) fn page_head_residue(
    first: SlotHit, observed: SlotHit, count: usize, through: Option<u32>, rest: usize,
) -> bool {
    let end = match through { Some(k) => k, None => u32::MAX };
    eligible_head(first, observed, count, end) && rank_residue(count, 0, observed.is_some(), rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (local == shared && local == (match row { Some((k, _)) => Some(k), None => None })
        && (if rank < size { row is Some && rank + 1 + rest == size } else { row is None && rest == 0 })),
))]
pub(super) fn member_rank_residue(
    size: usize, rank: usize, row: SlotHit, local: Option<u32>, shared: Option<u32>, rest: usize,
) -> bool {
    transfer_rank(row, local, shared) && rank_residue(size, rank, shared.is_some(), rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == member && (match first {
        Some(k) => k > cut && rest + 1 == size,
        None => size == 0 && rest == 0,
    })),
))]
pub(super) fn drained_residue(cut: u32, size: usize, first: Option<u32>, member: Option<u32>, rest: usize) -> bool {
    rank_residue(size, 0, member.is_some(), rest) && first == member
        && match member { Some(k) => cut < k, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (written == Some((key, 0u32)) && lower + 1 + rest == size && rest == other),
))]
pub(super) fn fork_residue(key: u32, size: usize, lower: usize, written: SlotHit, rest: usize, other: usize) -> bool {
    written == Some((key, 0)) && rank_residue(size, lower, true, rest) && other == rest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (below <= size && (if removing {
        (if below == size { at is None && rest == 0 }
         else { at is Some && at->Some_0 > key && below + 1 + rest == size })
    } else { at == Some(key) && below + 1 + rest == size })),
))]
pub(super) fn edited_set_residue(
    key: u32, removing: bool, size: usize, below: usize, at: Option<u32>, rest: usize,
) -> bool {
    below <= size && rank_residue(size, below, at.is_some(), rest) && match at {
        Some(k) => if removing { k > key } else { k == key },
        None => removing,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (native == Some((key, value)) && shared == native && lower + 1 + rest == size),
))]
pub(super) fn written_residue(
    key: u32, value: u32, size: usize, lower: usize, native: SlotHit, shared: SlotHit, rest: usize,
) -> bool {
    endpoint_rank_row(key, value, native, shared) && rank_residue(size, lower, true, rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (at == successor && (match at {
        Some((k, _)) => k > key && rank + 1 + rest == size,
        None => rank == size && rest == 0,
    })),
))]
pub(super) fn detached_residue(key: u32, rank: usize, size: usize, successor: SlotHit, at: SlotHit, rest: usize) -> bool {
    rank <= size && rank_residue(size, rank, at.is_some(), rest) && detached_payload(key, successor, at)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next == at && (if hits > 1 { next is Some && rest + 2 == hits }
        else { next is None && rest == 0 })),
))]
pub(super) fn instant_residue(hits: usize, next: Option<i64>, at: Option<i64>, rest: usize) -> bool {
    next == at && rank_residue(hits, 1, at.is_some(), rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (native == Some(item) && shared == native && rest == above && below + 1 + above == size),
))]
pub(super) fn entered_residue(
    item: u32, size: usize, below: usize, above: usize, native: Option<u32>, shared: Option<u32>, rest: usize,
) -> bool {
    entered_rank_item(item, native, shared) && rank_residue(size, below, true, rest) && above == rest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        Some(row) => row.0 == key && at == hit && through == lower + 1,
        None => through == lower,
    }),
))]
pub(super) fn ranked_singleton(key: u32, hit: SlotHit, at: SlotHit, lower: usize, through: usize) -> bool {
    singleton_payload_rank(hit, at, lower, through) && singleton_ranks(hit.is_some(), lower, through)
        && match hit { Some((k, _)) => k == key, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == clipped && tail is None && rest == 0 && count == (if first is Some { 1int } else { 0int })),
))]
pub(super) fn clip_extent(first: SlotHit, clipped: SlotHit, tail: SlotHit, count: usize, rest: usize) -> bool {
    clipped_page(first, clipped, tail) && page_clip_size(first.is_some(), count, rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (total == before + after && (left is Some) == (before > 0) && (right is Some) == (after > 0)
        && first == (if before > 0 { left } else { right })),
))]
pub(super) fn split_first(
    total: usize, before: usize, after: usize, first: SlotHit, left: SlotHit, right: SlotHit,
) -> bool {
    page_split_size(total, before, after, left.is_some(), right.is_some()) && joined_hit(first, left, right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (first, last) {
        (None, None) => accepted == 0 && total == 0,
        (Some(a), Some(b)) => accepted == 1 && (if total == 1 { a == b } else { total > 1 && a < b }),
        _ => false,
    }),
))]
pub(super) fn scan_extent(accepted: usize, total: usize, first: Option<i32>, last: Option<i32>) -> bool {
    scan_opening(accepted, total, first.is_some()) && scan_endpoints(total, first, last)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if hit is Some { visited == below + 1 && total == visited + above }
        else { total == below + above && visited == total }),
))]
pub(super) fn exact_partition(total: usize, below: usize, hit: Option<i32>, above: usize, visited: usize) -> bool {
    scan_exact_tail(total, below, hit.is_some(), above) && scan_exact_suffix(total, visited, hit.is_some(), above)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lower <= total && (if threshold == Some(target) {
        hit == Some(target) && probes == lower && lower > 0
    } else { hit is None && probes == total })),
))]
pub(super) fn target_cost(
    target: i32, threshold: Option<i32>, hit: Option<i32>, total: usize, lower: usize, probes: usize,
) -> bool {
    scan_agreement(target, threshold, hit) && threshold_visits(total, lower, probes, hit.is_some())
        && target_budget(total, probes, hit.is_some())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (total == probes + rest && (hit is None ==> rest == 0)
        && (next is Some) == (rest > 0) && (next is Some ==> cut < next->Some_0)),
))]
pub(super) fn resumed_scan(
    total: usize, probes: usize, hit: Option<i32>, cut: i32, next: Option<i32>, rest: usize,
) -> bool {
    scan_partition(total, probes, hit.is_some(), rest) && scan_remainder(next, rest, cut)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (result.0 == source && unchanged.0 == unchanged.1
        && unchanged.0 == (src == dst || source is None)
        && result.1 == (if unchanged.0 { None } else { target })),
))]
pub(super) fn transfer_effect(
    src: u32, dst: u32, source: Option<u32>, target: Option<u32>,
    result: (Option<u32>, Option<u32>), unchanged: (bool, bool),
) -> bool {
    transfer_result(src == dst, source, target, result)
        && transfer_snapshot(src == dst, source, unchanged.0, unchanged.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (written == taken + (if key <= cut { 1int } else { 0int })
        && (if key == cut { left == Some(0u32) && right is None } else { left == prior && right == prior })),
))]
pub(super) fn fork_at_cut(
    key: u32, cut: u32, written: usize, taken: usize, left: Option<u32>, right: Option<u32>, prior: Option<u32>,
) -> bool {
    fork_prefix(key, cut, written, taken) && fork_other_value(key == cut, left, right, prior)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if put == take { !equal && right_size == left_size + 1 && left is None && right is Some }
        else { equal && left_size == right_size && left == right }),
))]
pub(super) fn fork_effect(
    put: u32, take: u32, left_size: usize, right_size: usize, equal: bool, left: Option<u32>, right: Option<u32>,
) -> bool {
    fork_sizes(put == take, right_size, left_size) && fork_reunion(put == take, equal, left, right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (last == Some(value) && removed.1 == prior && (if put == take {
        first is None && removed.0 == Some(value)
    } else { first == last && removed.0 == prior })),
))]
pub(super) fn fork_removals(
    put: u32, take: u32, value: u32, prior: Option<u32>, first: Option<u32>, last: Option<u32>,
    removed: (Option<u32>, Option<u32>),
) -> bool {
    fork_payload(put == take, value, last, first) && removal_pair_matches(put, take, value, prior, removed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reverse == !first.1 && forward == !(if first.0 == second.0 { second.1 } else { first.1 })
        && equal == (forward == reverse)),
))]
pub(super) fn paired_effect(first: (u32, bool), second: (u32, bool), forward: bool, reverse: bool, equal: bool) -> bool {
    paired_presence(first.0 == second.0, first.1, second.1, forward, reverse)
        && set_edit_order(first, second, equal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found == native && (match found {
        Some((k, _)) => low < k && k <= high && rejected < count,
        None => rejected == count,
    })),
))]
pub(super) fn ranked_interval(
    low: u32, high: u32, found: SlotHit, native: SlotHit, count: usize, rejected: usize,
) -> bool {
    same_interval(low, high, found, native) && interval_filter_rank(count, rejected, found.is_some())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if excluded < included { first is Some && first == at && clipped == excluded + 1 }
        else { first is None && clipped == included }),
))]
pub(super) fn ranked_instant(
    excluded: usize, included: usize, clipped: usize, at: Option<i64>, first: Option<i64>,
) -> bool {
    instant_at_rank(excluded, included, at, first) && time_clipped_rank(excluded, included, clipped, first.is_some())
}

// After skipping the suffix from the back, the next row closes the prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prefix <= size && (if prefix == 0 { !hit && rest == 0 }
        else { hit && rest + 1 == prefix })),
))]
fn reverse_prefix(size: usize, prefix: usize, hit: bool, rest: usize) -> bool {
    prefix <= size && rank_residue(size, suffix_length(size, prefix), hit, rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (through <= size && (match floor {
        Some((k, _)) => rest + 1 == through && (if hit is Some { k == key && floor == hit } else { k < key }),
        None => hit is None && through == 0 && rest == 0,
    })),
))]
pub(super) fn floor_cursor(key: u32, size: usize, through: usize, hit: SlotHit, floor: SlotHit, rest: usize) -> bool {
    singleton_floor(key, hit, floor) && reverse_prefix(size, through, floor.is_some(), rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (below <= total && (match prior {
        Some(k) => k < target && rest + 1 == below,
        None => below == 0 && rest == 0,
    })),
))]
pub(super) fn threshold_cursor(total: usize, below: usize, target: i32, prior: Option<i32>, rest: usize) -> bool {
    reverse_prefix(total, below, prior.is_some(), rest) && match prior { Some(k) => k < target, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match last {
        Some((k, _)) => rest + 1 == count && count <= 3 && (after is Some ==> after->Some_0 < k)
            && last == (if count == 1 { page.0 } else if count == 2 { page.1 } else { page.2 }),
        None => count == 0 && rest == 0 && page == (None, None, None),
    }),
))]
pub(super) fn page_cursor(page: SlotHits, last: SlotHit, count: usize, after: Option<u32>, rest: usize) -> bool {
    eligible_tail(page, last, count, after) && rank_residue(count, 0, last.is_some(), rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match row {
        Some((k, v)) => v % 2 == 1 && member == Some(k) && rank + 1 + rest == size,
        None => rank >= size && member is None && rest == 0,
    }),
))]
pub(super) fn odd_cursor(size: usize, rank: usize, row: SlotHit, member: Option<u32>, rest: usize) -> bool {
    rank_residue(size, rank, member.is_some(), rest) && row_key(row) == member
        && match row { Some((_, v)) => index_member(v), None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == last && (match last {
        Some((k, _)) => k > cut && member == Some(k) && rest + 1 == size,
        None => member is None && size == 0 && rest == 0,
    })),
))]
pub(super) fn drain_cursor(
    cut: u32, size: usize, saved: SlotHit, last: SlotHit, member: Option<u32>, rest: usize,
) -> bool {
    saved == last && drained_residue(cut, size, row_key(last), member, rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (through <= size && (match row {
        Some((k, _)) => k <= key && member == Some(k) && rest + 1 == through,
        None => member is None && through == 0 && rest == 0,
    })),
))]
pub(super) fn transfer_cursor(key: u32, size: usize, through: usize, row: SlotHit, member: Option<u32>, rest: usize) -> bool {
    row_key(row) == member && reverse_prefix(size, through, member.is_some(), rest)
        && match member { Some(k) => k <= key, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (row == Some((key, 0u32)) && rest == below && above + below + 1 == size),
))]
pub(super) fn fork_cursor(key: u32, size: usize, above: usize, below: usize, row: SlotHit, rest: usize) -> bool {
    write_cursor(key, 0, size, above, below, row, rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (through <= size && (match member {
        Some(k) => rest + 1 == through && (if removing { k < key } else { k == key }),
        None => removing && through == 0 && rest == 0,
    })),
))]
pub(super) fn edit_cursor(key: u32, removing: bool, size: usize, through: usize, member: Option<u32>, rest: usize) -> bool {
    reverse_prefix(size, through, member.is_some(), rest) && match member {
        Some(k) => if removing { k < key } else { k == key },
        None => removing,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (row == Some((key, value)) && rest == below && above + below + 1 == size),
))]
pub(super) fn write_cursor(key: u32, value: u32, size: usize, above: usize, below: usize, row: SlotHit, rest: usize) -> bool {
    row == Some((key, value)) && rank_residue(size, above, true, rest) && below == rest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank <= size && prior == row && (match row {
        Some((k, _)) => k < key && rest + 1 == rank,
        None => rank == 0 && rest == 0,
    })),
))]
pub(super) fn detached_cursor(key: u32, size: usize, rank: usize, prior: SlotHit, row: SlotHit, rest: usize) -> bool {
    prior == row && reverse_prefix(size, rank, row.is_some(), rest)
        && match row { Some((k, _)) => k < key, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (last == observed && (match observed {
        Some(t) => (after is Some ==> after->Some_0 < t) && t <= through && rest + 1 == hits,
        None => hits == 0 && rest == 0,
    })),
))]
pub(super) fn instant_cursor(
    after: Option<i64>, through: i64, hits: usize, last: Option<i64>, observed: Option<i64>, rest: usize,
) -> bool {
    last == observed && valid_time(observed, after, through) && rank_residue(hits, 0, observed.is_some(), rest)
}

// The first two rows seen from the back of a prefix must be distinct and descending.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((last is Some) == (n > 0) && (prior is Some) == (n > 1)
        && (prior is Some ==> prior->Some_0 < last->Some_0)),
))]
fn reverse_neighbors(n: usize, last: Option<u32>, prior: Option<u32>) -> bool {
    last.is_some() == (n != 0) && prior.is_some() == (n >= 2) && neighbor_keys(last, prior, false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((floor is Some) == (n > 0) && (prior is Some) == (n > 1)
        && (floor is Some ==> floor->Some_0.0 <= key)
        && (prior is Some ==> prior->Some_0.0 < floor->Some_0.0)),
))]
pub(super) fn before_floor(key: u32, n: usize, floor: SlotHit, prior: SlotHit) -> bool {
    reverse_neighbors(n, row_key(floor), row_key(prior))
        && match floor { Some((k, _)) => k <= key, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((last is Some) == (n > 0) && (prior is Some) == (n > 1)
        && (last is Some ==> lo < last->Some_0 && last->Some_0 < target)
        && (prior is Some ==> lo < prior->Some_0 && prior->Some_0 < last->Some_0)),
))]
pub(super) fn threshold_neighbors(lo: i32, target: i32, n: usize, last: Option<i32>, prior: Option<i32>) -> bool {
    match (last, prior) {
        (None, None) => n == 0,
        (Some(k), None) => n == 1 && lo < k && k < target,
        (Some(k), Some(p)) => n >= 2 && lo < p && p < k && k < target,
        (None, Some(_)) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (n <= 3 && (prior is Some) == (n >= 2)
        && prior == (if n == 3 { page.1 } else if n == 2 { page.0 } else { None })),
))]
pub(super) fn page_penultimate(page: SlotHits, n: usize, prior: SlotHit) -> bool {
    match n {
        3 => prior.is_some() && prior == page.1,
        2 => prior.is_some() && prior == page.0,
        _ => n < 2 && prior.is_none(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((last is Some) == (rank < size) && (prior is Some) == (rank + 1 < size)
        && (prior is Some ==> prior->Some_0 < last->Some_0.0)
        && (last is Some ==> last->Some_0.1 % 2 == 1)
        && prior == expected),
))]
pub(super) fn odd_neighbors(size: usize, rank: usize, last: SlotHit, prior: Option<u32>, expected: Option<u32>) -> bool {
    reverse_neighbors(suffix_length(size, rank), row_key(last), prior) && prior == expected
        && match last { Some((_, v)) => index_member(v), None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((last is Some) == (n > 0) && (prior is Some) == (n > 1)
        && (prior is Some ==> cut < prior->Some_0 && prior->Some_0 < last->Some_0)
        && prior == saved),
))]
pub(super) fn drain_neighbors(cut: u32, n: usize, last: Option<u32>, prior: Option<u32>, saved: Option<u32>) -> bool {
    reverse_neighbors(n, last, prior) && prior == saved && match prior { Some(k) => k > cut, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((last is Some) == (n > 0) && (prior is Some) == (n > 1)
        && (prior is Some ==> prior->Some_0 < last->Some_0)
        && prior == tree && prior == index),
))]
pub(super) fn transfer_neighbors(
    n: usize, last: Option<u32>, prior: Option<u32>, tree: Option<u32>, index: Option<u32>,
) -> bool {
    reverse_neighbors(n, last, prior) && prior == tree && prior == index
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prior == taken && (prior is Some) == (below > 0)
        && (prior is Some ==> prior->Some_0.0 < key)),
))]
pub(super) fn fork_neighbor(key: u32, below: usize, prior: SlotHit, taken: SlotHit) -> bool {
    prior == taken && prior.is_some() == (below != 0) && match prior { Some((k, _)) => k < key, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((last is Some) == (n > 0) && (prior is Some) == (n > 1)
        && (prior is Some ==> prior->Some_0 < last->Some_0)
        && prior == expected && (last is Some ==> (if removing { last->Some_0 < key } else { last->Some_0 == key }))),
))]
pub(super) fn edit_neighbors(
    key: u32, removing: bool, n: usize, last: Option<u32>, prior: Option<u32>, expected: Option<u32>,
) -> bool {
    reverse_neighbors(n, last, prior) && prior == expected && match last {
        Some(k) => if removing { k < key } else { k == key },
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (written == Some((key, value)) && prior == saved
        && (prior is Some ==> prior->Some_0.0 < key)),
))]
pub(super) fn write_reverse_neighbors(key: u32, value: u32, written: SlotHit, prior: SlotHit, saved: SlotHit) -> bool {
    written == Some((key, value)) && prior == saved && neighbor_keys(Some(key), row_key(prior), false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((last is Some) == (rank > 0) && (prior is Some) == (rank > 1)
        && (prior is Some ==> prior->Some_0.0 < last->Some_0.0) && prior == original),
))]
pub(super) fn detached_reverse_neighbors(rank: usize, last: SlotHit, prior: SlotHit, original: SlotHit) -> bool {
    reverse_neighbors(rank, row_key(last), row_key(prior)) && prior == original
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((last is Some) == (hits > 0) && (prior is Some) == (hits > 1)
        && (prior is Some ==> prior->Some_0 < last->Some_0) && prior == expected),
))]
pub(super) fn instant_neighbors(hits: usize, last: Option<i64>, prior: Option<i64>, expected: Option<i64>) -> bool {
    prior == expected && match (last, prior) {
        (None, None) => hits == 0,
        (Some(_), None) => hits == 1,
        (Some(t), Some(p)) => hits >= 2 && p < t,
        (None, Some(_)) => false,
    }
}

// After taking the greatest of n entries, a reverse scan reaches the original minimum only for n >= 2.

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((low is Some) == (n > 1) && (n > 1 ==> low == first)),
))]
fn reverse_minimum(n: usize, low: Option<u32>, first: Option<u32>) -> bool {
    if n < 2 { low.is_none() } else { low.is_some() && low == first }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((low is Some) == (n > 1)
        && (low is Some ==> low == first && low->Some_0.0 < key)),
))]
pub(super) fn floor_minimum(key: u32, n: usize, low: SlotHit, first: SlotHit) -> bool {
    match low { Some((k, _)) => n >= 2 && low == first && k < key, None => n <= 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((low is Some) == (n > 1)
        && (low is Some ==> low == first && lo < low->Some_0 && low->Some_0 < target)),
))]
pub(super) fn threshold_minimum(lo: i32, target: i32, n: usize, low: Option<i32>, first: Option<i32>) -> bool {
    match low {
        Some(k) => n > 1 && low == first && lo < k && k < target,
        None => n < 2,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (n <= 3 && (low is Some) == (n > 1)
        && (low is Some ==> low == page.0)),
))]
pub(super) fn page_minimum(page: SlotHits, n: usize, low: SlotHit) -> bool {
    match n {
        0 | 1 => low.is_none(),
        2 | 3 => low.is_some() && low == page.0,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((low is Some) == (rank + 1 < size)
        && (low is Some ==> first is Some && low == Some(first->Some_0.0) && first->Some_0.1 % 2 == 1)),
))]
pub(super) fn odd_minimum(size: usize, rank: usize, low: Option<u32>, first: SlotHit) -> bool {
    reverse_minimum(suffix_length(size, rank), low, row_key(first))
        && match (low, first) {
            (Some(_), Some((_, v))) => index_member(v),
            (None, _) => true,
            _ => false,
        }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((low is Some) == (n > 1)
        && (low is Some ==> low == first && cut < low->Some_0)),
))]
pub(super) fn drain_minimum(cut: u32, n: usize, low: Option<u32>, first: Option<u32>) -> bool {
    reverse_minimum(n, low, first) && match low { Some(k) => k > cut, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((low is Some) == (n > 1)
        && (low is Some ==> low == tree && low == local)),
))]
pub(super) fn transfer_minimum(n: usize, low: Option<u32>, tree: Option<u32>, local: Option<u32>) -> bool {
    reverse_minimum(n, low, tree) && (low.is_none() || low == local)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((low is Some) == (below > 0) && low == taken
        && (low is Some ==> low->Some_0.0 < key)),
))]
pub(super) fn fork_minimum(key: u32, below: usize, low: SlotHit, taken: SlotHit) -> bool {
    low == taken && match low { Some((k, _)) => below != 0 && k < key, None => below == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((low is Some) == (n > 1)
        && (low is Some ==> low == first && low == saved && low->Some_0 < key)),
))]
pub(super) fn edit_minimum(key: u32, n: usize, low: Option<u32>, first: Option<u32>, saved: Option<u32>) -> bool {
    reverse_minimum(n, low, first) && match low {
        Some(k) => k < key && low == saved,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (low == first && (low is Some) == (below > 0)
        && (low is Some ==> low->Some_0.0 < key && ((low == prior) == (below == 1)))),
))]
pub(super) fn write_minimum(key: u32, below: usize, low: SlotHit, first: SlotHit, prior: SlotHit) -> bool {
    low == first && match low {
        Some((k, _)) => below > 0 && k < key && (low == prior) == (below == 1),
        None => below == 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((low is Some) == (rank > 1)
        && (low is Some ==> low == saved && low->Some_0.0 < key
            && prior is Some && low->Some_0.0 < prior->Some_0.0)),
))]
pub(super) fn detached_minimum(key: u32, rank: usize, low: SlotHit, saved: SlotHit, prior: SlotHit) -> bool {
    match (low, prior) {
        (Some((k, _)), Some((p, _))) => rank >= 2 && low == saved && k < key && k < p,
        (None, _) => rank <= 1,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((low is Some) == (hits > 1)
        && (low is Some ==> low == first && low->Some_0 < through
            && (after is Some ==> after->Some_0 < low->Some_0))),
))]
pub(super) fn instant_minimum(after: Option<i64>, through: i64, hits: usize, low: Option<i64>, first: Option<i64>) -> bool {
    match low {
        Some(t) => hits > 1 && low == first && t < through && valid_time(low, after, through),
        None => hits < 2,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (previous is Some && key < previous->Some_0),
))]
fn descends(previous: Option<u32>, key: u32) -> bool {
    match previous { Some(upper) => key < upper, None => false }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn reverse_limit<T>(low: Option<T>, first: Option<T>) -> Option<T> {
        if low is Some { low } else { first }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reverse_limit(low, first),
))]
fn reverse_bound<T>(low: Option<T>, first: Option<T>) -> Option<T> {
    match low { Some(value) => Some(value), None => first }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn valid_reverse_progress(position: (usize, usize, usize), started: bool) -> bool {
        position.1 + position.2 + 1 == position.0 && started == (position.1 != 0)
    }
}

// The initial back hit has already been consumed.
// In the remaining tail, the reverse offset and forward rank must meet at this entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_reverse_progress(position, started),
))]
fn reverse_progress(position: (usize, usize, usize), started: bool) -> bool {
    let (tail, offset, below) = position;
    started == (offset != 0) && rank_residue(tail, offset, true, below)
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn valid_floor_descent(previous: SlotHit, row: (u32, u32), probe: u32, expected: Option<u32>) -> bool {
        previous is Some && row.0 < previous->Some_0.0
            && previous->Some_0.0 <= probe && expected == Some(row.1)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_floor_descent(previous, row, probe, expected),
))]
pub(super) fn floor_descent(previous: SlotHit, row: (u32, u32), probe: u32, expected: Option<u32>) -> bool {
    descends(row_key(previous), row.0)
        && match previous { Some((k, _)) => k <= probe, None => false }
        && expected == Some(row.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (valid_reverse_progress(position, (*old(low)) is Some)
            && valid_floor_descent(reverse_limit(*old(low), first), row, probe, expected)),
        *final(low) == (if out { Some(row) } else { *old(low) }),
))]
pub(super) fn floor_reverse_step(
    low: &mut SlotHit, first: SlotHit, row: (u32, u32), probe: u32, expected: Option<u32>,
    position: (usize, usize, usize),
) -> bool {
    let previous = reverse_bound(*low, first);
    let accepted = reverse_progress(position, low.is_some())
        && floor_descent(previous, row, probe, expected);
    if accepted { *low = Some(row); }
    accepted
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn valid_threshold_descent(previous: Option<i32>, key: i32, lo: i32, hi: i32, target: i32) -> bool {
        previous is Some && lo < key && key < previous->Some_0
            && previous->Some_0 <= hi && previous->Some_0 < target
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_threshold_descent(previous, key, lo, hi, target),
))]
pub(super) fn threshold_descent(previous: Option<i32>, key: i32, lo: i32, hi: i32, target: i32) -> bool {
    match previous {
        Some(k) => lo < key && key < k && k <= hi && k < target,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (valid_reverse_progress(position, (*old(low)) is Some)
            && valid_threshold_descent(reverse_limit(*old(low), first), key, lo, hi, target)),
        *final(low) == (if out { Some(key) } else { *old(low) }),
))]
pub(super) fn threshold_reverse_step(
    low: &mut Option<i32>, first: Option<i32>, key: i32, lo: i32, hi: i32, target: i32,
    position: (usize, usize, usize),
) -> bool {
    let previous = reverse_bound(*low, first);
    let accepted = reverse_progress(position, low.is_some())
        && threshold_descent(previous, key, lo, hi, target);
    if accepted { *low = Some(key); }
    accepted
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn valid_page_descent(previous: SlotHit, row: (u32, u32), after: Option<u32>, through: Option<u32>, odd: bool) -> bool {
        previous is Some && row.0 < previous->Some_0.0
            && (after is Some ==> after->Some_0 < row.0)
            && (through is Some ==> row.0 <= through->Some_0) && (!odd || row.1 % 2 == 1)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_page_descent(previous, row, after, through, odd),
))]
pub(super) fn page_descent(previous: SlotHit, row: (u32, u32), after: Option<u32>, through: Option<u32>, odd: bool) -> bool {
    descends(row_key(previous), row.0)
        && page_member(row, after, through, odd)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (valid_reverse_progress(position, (*old(low)) is Some)
            && valid_page_descent(reverse_limit(*old(low), first), row, after, through, odd)),
        *final(low) == (if out { Some(row) } else { *old(low) }),
))]
pub(super) fn page_reverse_step(
    low: &mut SlotHit, first: SlotHit, row: (u32, u32), after: Option<u32>, through: Option<u32>, odd: bool,
    position: (usize, usize, usize),
) -> bool {
    let previous = reverse_bound(*low, first);
    let accepted = reverse_progress(position, low.is_some())
        && page_descent(previous, row, after, through, odd);
    if accepted { *low = Some(row); }
    accepted
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn valid_odd_descent(previous: Option<u32>, key: u32, payload: Option<u32>) -> bool {
        previous is Some && key < previous->Some_0
            && payload is Some && payload->Some_0 % 2 == 1
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_odd_descent(previous, key, payload),
))]
pub(super) fn odd_descent(previous: Option<u32>, key: u32, payload: Option<u32>) -> bool {
    descends(previous, key) && match payload { Some(v) => index_member(v), None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (valid_reverse_progress(position, (*old(low)) is Some)
            && valid_odd_descent(reverse_limit(*old(low), first), key, payload)),
        *final(low) == (if out { Some(key) } else { *old(low) }),
))]
pub(super) fn odd_reverse_step(
    low: &mut Option<u32>, first: Option<u32>, key: u32, payload: Option<u32>,
    position: (usize, usize, usize),
) -> bool {
    let previous = reverse_bound(*low, first);
    let accepted = reverse_progress(position, low.is_some())
        && odd_descent(previous, key, payload);
    if accepted { *low = Some(key); }
    accepted
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn valid_drain_descent(previous: Option<u32>, key: u32, cut: u32, remaining: bool) -> bool {
        previous is Some && key < previous->Some_0
            && cut < key && remaining
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_drain_descent(previous, key, cut, remaining),
))]
pub(super) fn drain_descent(previous: Option<u32>, key: u32, cut: u32, remaining: bool) -> bool {
    descends(previous, key) && cut < key && remaining
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (valid_reverse_progress(position, (*old(low)) is Some)
            && valid_drain_descent(reverse_limit(*old(low), first), key, cut, remaining)),
        *final(low) == (if out { Some(key) } else { *old(low) }),
))]
pub(super) fn drain_reverse_step(
    low: &mut Option<u32>, first: Option<u32>, key: u32, cut: u32, remaining: bool,
    position: (usize, usize, usize),
) -> bool {
    let previous = reverse_bound(*low, first);
    let accepted = reverse_progress(position, low.is_some())
        && drain_descent(previous, key, cut, remaining);
    if accepted { *low = Some(key); }
    accepted
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn valid_transfer_descent(previous: Option<u32>, key: u32, in_tree: bool, in_set: bool) -> bool {
        previous is Some && key < previous->Some_0
            && in_tree && in_set
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_transfer_descent(previous, key, in_tree, in_set),
))]
pub(super) fn transfer_descent(previous: Option<u32>, key: u32, in_tree: bool, in_set: bool) -> bool {
    descends(previous, key) && in_tree && in_set
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (valid_reverse_progress(position, (*old(low)) is Some)
            && valid_transfer_descent(reverse_limit(*old(low), first), key, in_tree, in_set)),
        *final(low) == (if out { Some(key) } else { *old(low) }),
))]
pub(super) fn transfer_reverse_step(
    low: &mut Option<u32>, first: Option<u32>, key: u32, in_tree: bool, in_set: bool,
    position: (usize, usize, usize),
) -> bool {
    let previous = reverse_bound(*low, first);
    let accepted = reverse_progress(position, low.is_some())
        && transfer_descent(previous, key, in_tree, in_set);
    if accepted { *low = Some(key); }
    accepted
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn valid_fork_descent(previous: SlotHit, row: (u32, u32), saved: Option<u32>, taken: Option<u32>) -> bool {
        previous is Some && row.0 < previous->Some_0.0
            && saved == Some(row.1) && taken == saved
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_fork_descent(previous, row, saved, taken),
))]
pub(super) fn fork_descent(previous: SlotHit, row: (u32, u32), saved: Option<u32>, taken: Option<u32>) -> bool {
    descends(row_key(previous), row.0)
        && saved == Some(row.1) && taken == saved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (valid_reverse_progress(position, (*old(low)) is Some)
            && valid_fork_descent(reverse_limit(*old(low), first), row, saved, taken)),
        *final(low) == (if out { Some(row) } else { *old(low) }),
))]
pub(super) fn fork_reverse_step(
    low: &mut SlotHit, first: SlotHit, row: (u32, u32), saved: Option<u32>, taken: Option<u32>,
    position: (usize, usize, usize),
) -> bool {
    let previous = reverse_bound(*low, first);
    let accepted = reverse_progress(position, low.is_some())
        && fork_descent(previous, row, saved, taken);
    if accepted { *low = Some(row); }
    accepted
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn valid_edit_descent(previous: Option<u32>, key: u32, edited: u32, saved: bool, live: bool) -> bool {
        previous is Some && key < previous->Some_0
            && key < edited && saved && live
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_edit_descent(previous, key, edited, saved, live),
))]
pub(super) fn edit_descent(previous: Option<u32>, key: u32, edited: u32, saved: bool, live: bool) -> bool {
    descends(previous, key) && key < edited && saved && live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (valid_reverse_progress(position, (*old(low)) is Some)
            && valid_edit_descent(reverse_limit(*old(low), first), key, edited, saved, live)),
        *final(low) == (if out { Some(key) } else { *old(low) }),
))]
pub(super) fn edit_reverse_step(
    low: &mut Option<u32>, first: Option<u32>, key: u32, edited: u32, saved: bool, live: bool,
    position: (usize, usize, usize),
) -> bool {
    let previous = reverse_bound(*low, first);
    let accepted = reverse_progress(position, low.is_some())
        && edit_descent(previous, key, edited, saved, live);
    if accepted { *low = Some(key); }
    accepted
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn valid_write_descent(previous: SlotHit, row: (u32, u32), written: u32, expected: Option<u32>) -> bool {
        previous is Some && row.0 < previous->Some_0.0
            && row.0 < written && expected == Some(row.1)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_write_descent(previous, row, written, expected),
))]
pub(super) fn write_descent(previous: SlotHit, row: (u32, u32), written: u32, expected: Option<u32>) -> bool {
    descends(row_key(previous), row.0)
        && row.0 < written && expected == Some(row.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (valid_reverse_progress(position, (*old(low)) is Some)
            && valid_write_descent(reverse_limit(*old(low), first), row, written, expected)),
        *final(low) == (if out { Some(row) } else { *old(low) }),
))]
pub(super) fn write_reverse_step(
    low: &mut SlotHit, first: SlotHit, row: (u32, u32), written: u32, expected: Option<u32>,
    position: (usize, usize, usize),
) -> bool {
    let previous = reverse_bound(*low, first);
    let accepted = reverse_progress(position, low.is_some())
        && write_descent(previous, row, written, expected);
    if accepted { *low = Some(row); }
    accepted
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn valid_detached_descent(previous: SlotHit, row: (u32, u32), original: Option<u32>, model: Option<u32>) -> bool {
        previous is Some && row.0 < previous->Some_0.0
            && original == Some(row.1) && model == original
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_detached_descent(previous, row, original, model),
))]
pub(super) fn detached_descent(previous: SlotHit, row: (u32, u32), original: Option<u32>, model: Option<u32>) -> bool {
    descends(row_key(previous), row.0)
        && original == Some(row.1) && model == original
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (valid_reverse_progress(position, (*old(low)) is Some)
            && valid_detached_descent(reverse_limit(*old(low), first), row, original, model)),
        *final(low) == (if out { Some(row) } else { *old(low) }),
))]
pub(super) fn detached_reverse_step(
    low: &mut SlotHit, first: SlotHit, row: (u32, u32), original: Option<u32>, model: Option<u32>,
    position: (usize, usize, usize),
) -> bool {
    let previous = reverse_bound(*low, first);
    let accepted = reverse_progress(position, low.is_some())
        && detached_descent(previous, row, original, model);
    if accepted { *low = Some(row); }
    accepted
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn valid_instant_descent(previous: Option<i64>, time: i64, after: Option<i64>, through: i64) -> bool {
        previous is Some && time < previous->Some_0 && previous->Some_0 <= through
            && (after is Some ==> after->Some_0 < time)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_instant_descent(previous, time, after, through),
))]
pub(super) fn instant_descent(previous: Option<i64>, time: i64, after: Option<i64>, through: i64) -> bool {
    match previous {
        Some(t) => time < t && t <= through && valid_time(Some(time), after, through),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (valid_reverse_progress(position, (*old(low)) is Some)
            && valid_instant_descent(reverse_limit(*old(low), first), time, after, through)),
        *final(low) == (if out { Some(time) } else { *old(low) }),
))]
pub(super) fn instant_reverse_step(
    low: &mut Option<i64>, first: Option<i64>, time: i64, after: Option<i64>, through: i64,
    position: (usize, usize, usize),
) -> bool {
    let previous = reverse_bound(*low, first);
    let accepted = reverse_progress(position, low.is_some())
        && instant_descent(previous, time, after, through);
    if accepted { *low = Some(time); }
    accepted
}

type PairKey = (u32, u32);
pub(super) type PrefixRows = (Slots, Slots);

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn selected_rows(rows: PrefixRows, tag: u32) -> Slots {
        if tag == 0 { rows.0 } else if tag == 1 { rows.1 } else { (None, None, None) }
    }

    pub(super) open spec fn edited_prefix_slots(rows: Slots, key: u32, value: Option<u32>) -> Slots {
        (if key == 0 { value } else { rows.0 },
         if key == 1 { value } else { rows.1 },
         if key == u32::MAX { value } else { rows.2 })
    }

    pub(super) open spec fn prefix_size(rows: Slots) -> int {
        (if rows.0 is Some { 1int } else { 0int })
        + (if rows.1 is Some { 1int } else { 0int })
        + (if rows.2 is Some { 1int } else { 0int })
    }

    pub(super) open spec fn prefix_candidate(rows: Slots, after: Option<u32>, through: Option<u32>, odd: bool) -> SlotHit {
        let low = eligible_hit(0, rows.0, after, through, odd);
        let middle = eligible_hit(1, rows.1, after, through, odd);
        if low is Some { low } else if middle is Some { middle }
        else { eligible_hit(u32::MAX, rows.2, after, through, odd) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if tag == 0 { rows.0 } else if tag == 1 { rows.1 } else { (None, None, None) }),
))]
pub(super) fn prefix_rows(rows: PrefixRows, tag: u32) -> Slots {
    if tag == 0 { rows.0 } else if tag == 1 { rows.1 } else { (None, None, None) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if key.1 == 0 { selected_rows(rows, key.0).0 }
        else if key.1 == 1 { selected_rows(rows, key.0).1 }
        else if key.1 == u32::MAX { selected_rows(rows, key.0).2 } else { None }),
))]
pub(super) fn prefix_value(rows: PrefixRows, key: PairKey) -> Option<u32> {
    slot_value(prefix_rows(rows, key.0), key.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if key.0 == 0 { (edited_prefix_slots(rows.0, key.1, value), rows.1) }
        else if key.0 == 1 { (rows.0, edited_prefix_slots(rows.1, key.1, value)) } else { rows }),
))]
pub(super) fn prefix_edit(rows: PrefixRows, key: PairKey, value: Option<u32>) -> PrefixRows {
    if key.0 == 0 {
        (slot_edit(rows.0, key.1, value), rows.1)
    } else if key.0 == 1 {
        (rows.0, slot_edit(rows.1, key.1, value))
    } else {
        rows
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == prefix_size(rows.0) + prefix_size(rows.1), out <= 6,
))]
pub(super) fn prefix_count(rows: PrefixRows) -> usize {
    slot_count(rows.0) + slot_count(rows.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (sizes.0 == prefix_size(rows.0) + prefix_size(rows.1)
        && sizes.1 == sizes.0 && sizes.2 == sizes.0 && sizes.3 == sizes.0),
))]
pub(super) fn prefix_extent(rows: PrefixRows, sizes: (usize, usize, usize, usize)) -> bool {
    let count = prefix_count(rows);
    sizes.0 == count && sizes.1 == count && sizes.2 == count && sizes.3 == count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (empty.0 == (prefix_size(rows.0) + prefix_size(rows.1) == 0)
        && empty.1 == empty.0),
))]
pub(super) fn prefix_empty(rows: PrefixRows, empty: (bool, bool)) -> bool {
    let vacant = prefix_count(rows) == 0;
    empty.0 == vacant && empty.1 == vacant
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tree == expected && shared == expected && borrowed == expected),
))]
pub(super) fn prefix_lookup(expected: Option<u32>, tree: Option<u32>, shared: Option<u32>, borrowed: Option<u32>) -> bool {
    tree == expected && shared == expected && borrowed == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (owned == (expected is Some) && borrowed == owned && persistent == owned),
))]
pub(super) fn prefix_presence(expected: Option<u32>, owned: bool, borrowed: bool, persistent: bool) -> bool {
    let present = expected.is_some();
    owned == present && borrowed == present && persistent == present
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (displaced == prior && tree == (prior is None) && shared == tree),
))]
pub(super) fn prefix_insert(prior: Option<u32>, displaced: Option<u32>, tree: bool, shared: bool) -> bool {
    displaced == prior && tree == prior.is_none() && shared == tree
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (taken.0 == prior && taken.1 == prior && tree == (prior is Some) && shared == tree),
))]
pub(super) fn prefix_remove(prior: Option<u32>, taken: (Option<u32>, Option<u32>), tree: bool, shared: bool) -> bool {
    taken.0 == prior && taken.1 == prior && tree == prior.is_some() && shared == tree
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit { Some((k, v)) => Some(((tag, k), v)), None => None }),
))]
pub(super) fn prefix_hit(tag: u32, hit: SlotHit) -> Option<(PairKey, u32)> {
    match hit { Some((k, v)) => Some(((tag, k), v)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match prefix_candidate(rows.0, Some(after), None, odd) {
        Some((k, v)) => Some(((0u32, k), v)),
        None => match prefix_candidate(rows.1, None, Some(through), odd) {
            Some((k, v)) => Some(((1u32, k), v)),
            None => None,
        },
    }),
))]
pub(super) fn prefix_first(rows: PrefixRows, after: u32, through: u32, odd: bool) -> Option<(PairKey, u32)> {
    let left = eligible_slots(rows.0, Some(after), None, odd);
    let right = eligible_slots(rows.1, None, Some(through), odd);
    match first_slot(left.0, left.1, left.2) {
        Some(hit) => prefix_hit(0, Some(hit)),
        None => prefix_hit(1, first_slot(right.0, right.1, right.2)),
    }
}

type PrefixHit = Option<(PairKey, u32)>;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == (0u32, 0u32), out@[1] == (0u32, 1u32), out@[2] == (0u32, u32::MAX),
        out@[3] == (1u32, 0u32), out@[4] == (1u32, 1u32), out@[5] == (1u32, u32::MAX),
))]
pub(super) fn prefix_keys() -> [PairKey; 6] {
    [(0, 0), (0, 1), (0, u32::MAX), (1, 0), (1, 1), (1, u32::MAX)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == Some(10u32), out@[1] == Some(11u32),
        out@[2] == None, out@[3] == None, out@[4] == original,
))]
pub(super) fn prefix_edits(original: Option<u32>) -> [Option<u32>; 5] {
    [Some(10), Some(11), None, None, original]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if probe == key { made } else { previous }),
))]
pub(super) fn prefix_expected(key: PairKey, made: Option<u32>, probe: PairKey, previous: Option<u32>) -> Option<u32> {
    if probe == key { made } else { previous }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows.0 == original.0 && rows.1 == original.1),
))]
pub(super) fn prefix_restored(rows: PrefixRows, original: PrefixRows) -> bool {
    rows == original
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit { Some((k, v)) => Some((*k, *v)), None => None }),
))]
pub(super) fn copy_prefix_hit(hit: Option<(&PairKey, &u32)>) -> PrefixHit {
    match hit { Some((key, value)) => Some((*key, *value)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (after.0 < key.0 || (after.0 == key.0 && after.1 < key.1)),
))]
fn prefix_above(key: PairKey, after: PairKey) -> bool {
    key.0 > after.0 || (key.0 == after.0 && key.1 > after.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((after.0 < key.0 || (after.0 == key.0 && after.1 < key.1))
        && (key.0 < 1 || (key.0 == 1 && key.1 <= through)) && (!odd || value % 2 == 1)),
))]
pub(super) fn prefix_eligible(key: PairKey, value: u32, after: PairKey, through: u32, odd: bool) -> bool {
    prefix_above(key, after) && !prefix_above(key, (1, through)) && passes_filter(value, odd)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit { Some((key, _)) => key, None => after }),
))]
pub(super) fn prefix_resume(after: PairKey, hit: PrefixHit) -> PairKey {
    match hit { Some((key, _)) => key, None => after }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if after.0 == 0 {
        match prefix_candidate(rows.0, Some(after.1), None, odd) {
            Some((k, v)) => Some(((0u32, k), v)),
            None => match prefix_candidate(rows.1, None, Some(through), odd) {
                Some((k, v)) => Some(((1u32, k), v)), None => None,
            },
        }
    } else if after.0 == 1 {
        match prefix_candidate(rows.1, Some(after.1), Some(through), odd) {
            Some((k, v)) => Some(((1u32, k), v)), None => None,
        }
    } else { None }),
))]
pub(super) fn prefix_next(rows: PrefixRows, after: PairKey, through: u32, odd: bool) -> PrefixHit {
    if after.0 == 0 {
        prefix_first(rows, after.1, through, odd)
    } else if after.0 == 1 {
        let hits = eligible_slots(rows.1, Some(after.1), Some(through), odd);
        prefix_hit(1, first_slot(hits.0, hits.1, hits.2))
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (actual == expected && actual == iterated
        && (match actual {
            Some((key, _)) => after.0 < key.0 || (after.0 == key.0 && after.1 < key.1),
            None => true,
        })),
))]
pub(super) fn prefix_step(after: PairKey, expected: PrefixHit, actual: PrefixHit, iterated: PrefixHit) -> bool {
    actual == expected && actual == iterated && match actual {
        Some((key, _)) => prefix_above(key, after),
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit { Some((key, _)) => key, None => (1u32, through) }),
))]
pub(super) fn prefix_ceiling(through: u32, hit: PrefixHit) -> PairKey {
    match hit { Some((key, _)) => key, None => (1, through) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next == None && remaining == 0),
))]
pub(super) fn prefix_exhausted(next: PrefixHit, remaining: usize) -> bool {
    next.is_none() && remaining == 0
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn adjacent_rows(
        low: SlotHit, first: SlotHit, row: (u32, u32), pair: (SlotHit, SlotHit),
    ) -> bool {
        pair.0 == Some(row) && pair.1 == reverse_limit(low, first)
            && pair.1 is Some && row.0 < pair.1->Some_0.0
    }

    pub(super) open spec fn adjacent_members(
        low: Option<u32>, first: Option<u32>, key: u32, pair: (Option<u32>, Option<u32>),
    ) -> bool {
        pair.0 == Some(key) && pair.1 == reverse_limit(low, first)
            && pair.1 is Some && key < pair.1->Some_0
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_rows(low, first, row, pair)),
))]
pub(super) fn row_adjacency(
    low: SlotHit, first: SlotHit, row: (u32, u32), pair: (SlotHit, SlotHit),
) -> bool {
    pair.0 == Some(row) && pair.1 == reverse_bound(low, first) && descends(row_key(pair.1), row.0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_members(low, first, key, pair)),
))]
pub(super) fn member_adjacency(
    low: Option<u32>, first: Option<u32>, key: u32, pair: (Option<u32>, Option<u32>),
) -> bool {
    pair.0 == Some(key) && pair.1 == reverse_bound(low, first) && descends(pair.1, key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pair.0 == Some(key) && pair.1 == reverse_limit(low, first)
        && pair.1 is Some && key < pair.1->Some_0 < target),
))]
pub(super) fn threshold_adjacency(
    low: Option<i32>, first: Option<i32>, key: i32, pair: (Option<i32>, Option<i32>), target: i32,
) -> bool {
    pair.0 == Some(key) && pair.1 == reverse_bound(low, first)
        && match pair.1 { Some(next) => key < next && next < target, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pair.0 == Some(time) && pair.1 == reverse_limit(low, first)
        && pair.1 is Some && time < pair.1->Some_0 <= through),
))]
pub(super) fn instant_adjacency(
    low: Option<i64>, first: Option<i64>, time: i64, pair: (Option<i64>, Option<i64>), through: i64,
) -> bool {
    pair.0 == Some(time) && pair.1 == reverse_bound(low, first)
        && match pair.1 { Some(next) => time < next && next <= through, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_rows(low, first, row, pair)
        && (odd ==> row.1 % 2 == 1 && pair.1->Some_0.1 % 2 == 1)),
))]
pub(super) fn page_adjacency(
    low: SlotHit, first: SlotHit, row: (u32, u32), pair: (SlotHit, SlotHit), odd: bool,
) -> bool {
    row_adjacency(low, first, row, pair) && passes_filter(row.1, odd)
        && match pair.1 { Some(next) => passes_filter(next.1, odd), None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows.0 is Some && rows.1 is Some && rows.0->Some_0.0 == key
        && Some(rows.1->Some_0.0) == reverse_limit(low, first) && key < rows.1->Some_0.0
        && rows.0->Some_0.1 % 2 == 1 && rows.1->Some_0.1 % 2 == 1),
))]
pub(super) fn odd_adjacency(
    low: Option<u32>, first: Option<u32>, key: u32, rows: (SlotHit, SlotHit),
) -> bool {
    match rows {
        (Some((k, v)), Some((next, w))) => member_adjacency(low, first, key, (Some(k), Some(next)))
            && index_member(v) && index_member(w),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_members(low, first, key, pair) && cut < key),
))]
pub(super) fn drain_adjacency(
    low: Option<u32>, first: Option<u32>, key: u32, pair: (Option<u32>, Option<u32>), cut: u32,
) -> bool {
    member_adjacency(low, first, key, pair) && key > cut
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_members(low, first, key, pair) && members == pair),
))]
pub(super) fn transfer_adjacency(
    low: Option<u32>, first: Option<u32>, key: u32, pair: (Option<u32>, Option<u32>), members: (Option<u32>, Option<u32>),
) -> bool {
    member_adjacency(low, first, key, pair) && members.0 == pair.0 && members.1 == pair.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_members(low, first, key, pair)
        && (if removing { pair.1->Some_0 < edited } else { pair.1->Some_0 <= edited })),
))]
pub(super) fn edit_adjacency(
    low: Option<u32>, first: Option<u32>, key: u32, pair: (Option<u32>, Option<u32>), edited: u32, removing: bool,
) -> bool {
    member_adjacency(low, first, key, pair) && match pair.1 {
        Some(next) => next < edited || (!removing && next == edited),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_rows(low, first, row, pair) && taken == low),
))]
pub(super) fn fork_adjacency(
    low: SlotHit, first: SlotHit, row: (u32, u32), pair: (SlotHit, SlotHit), taken: SlotHit,
) -> bool {
    row_adjacency(low, first, row, pair) && taken == low
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_rows(low, first, row, pair) && first == Some(written) && row.0 < written.0),
))]
pub(super) fn write_adjacency(
    low: SlotHit, first: SlotHit, row: (u32, u32), pair: (SlotHit, SlotHit), written: (u32, u32),
) -> bool {
    row_adjacency(low, first, row, pair) && first == Some(written) && row.0 < written.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_rows(low, first, row, pair) && pair.1->Some_0.0 < removed),
))]
pub(super) fn detached_adjacency(
    low: SlotHit, first: SlotHit, row: (u32, u32), pair: (SlotHit, SlotHit), removed: u32,
) -> bool {
    row_adjacency(low, first, row, pair)
        && match pair.1 { Some(next) => next.0 < removed, None => false }
}

// A scan joins two compact slot pages. Its forward rank crosses the prefix
// boundary at the number of eligible rows in the first page.
#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn page_size(page: SlotHits) -> int {
        (if page.0 is Some { 1int } else { 0int })
        + (if page.1 is Some { 1int } else { 0int })
        + (if page.2 is Some { 1int } else { 0int })
    }

    pub(super) open spec fn tagged_at(tag: u32, page: SlotHits, rank: int) -> PrefixHit {
        let hit = if rank == 0 { page.0 } else if rank == 1 { page.1 }
            else if rank == 2 { page.2 } else { None };
        match hit { Some((k, v)) => Some(((tag, k), v)), None => None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == page_size(left) + page_size(right), out <= 6,
))]
pub(super) fn prefix_span(left: SlotHits, right: SlotHits) -> usize {
    slot_hit_count(left) + slot_hit_count(right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tagged_at(tag, page, rank as int),
))]
pub(super) fn prefix_page_at(tag: u32, page: SlotHits, rank: usize) -> PrefixHit {
    prefix_hit(tag, match rank { 0 => page.0, 1 => page.1, 2 => page.2, _ => None })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank < page_size(left) { tagged_at(0, left, rank as int) }
        else { tagged_at(1, right, rank - page_size(left)) }),
))]
pub(super) fn prefix_ranked(left: SlotHits, right: SlotHits, rank: usize) -> PrefixHit {
    let split = slot_hit_count(left);
    if rank < split {
        prefix_page_at(0, left, rank)
    } else {
        prefix_page_at(1, right, rank - split)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank < size { size - rank - 1 } else { size as int }),
))]
pub(super) fn prefix_back_skip(size: usize, rank: usize) -> usize {
    if rank < size { size - rank - 1 } else { size }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hit == ranked && hit == back && (hit is Some) == (rank < size)),
))]
pub(super) fn prefix_mirror(size: usize, rank: usize, hit: PrefixHit, ranked: PrefixHit, back: PrefixHit) -> bool {
    hit.is_some() == (rank < size) && hit == ranked && hit == back
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank < size { before == rank && after + rank + 1 == size }
        else { before == 0 && after == 0 }),
))]
pub(super) fn prefix_residue(size: usize, rank: usize, before: usize, after: usize) -> bool {
    if rank < size { before == rank && after == size - rank - 1 } else { before == 0 && after == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        Some((key, _)) => key.0 == (if rank < split { 0u32 } else { 1u32 }),
        None => rank >= split,
    }),
))]
pub(super) fn prefix_side(split: usize, rank: usize, hit: PrefixHit) -> bool {
    match hit {
        Some((key, _)) => key.0 == if rank < split { 0 } else { 1 },
        None => rank >= split,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (lower, upper) {
        (Some((a, _)), Some((b, _))) => a.0 < b.0 || (a.0 == b.0 && a.1 < b.1),
        _ => false,
    }),
))]
pub(super) fn prefix_precedes(lower: PrefixHit, upper: PrefixHit) -> bool {
    match (lower, upper) {
        (Some((a, _)), Some((b, _))) => prefix_above(b, a),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank == 0 || current is None { prior is None }
        else { prior is Some && prior->Some_0.0 == cut
            && (cut.0 < current->Some_0.0.0 || (cut.0 == current->Some_0.0.0 && cut.1 < current->Some_0.0.1)) }),
))]
pub(super) fn prefix_prior(rank: usize, cut: PairKey, current: PrefixHit, prior: PrefixHit) -> bool {
    if rank == 0 || current.is_none() {
        prior.is_none()
    } else {
        prefix_precedes(prior, current) && prefix_resume(cut, prior) == cut
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (clipped == hit && (hit is Some ==> hit->Some_0.0 == ceiling)),
))]
pub(super) fn prefix_clipped(hit: PrefixHit, ceiling: PairKey, clipped: PrefixHit) -> bool {
    clipped == hit && prefix_resume(ceiling, hit) == ceiling
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (actual == (if edited == probe { made } else { previous })),
))]
pub(super) fn prefix_isolated(
    edited: PairKey, made: Option<u32>, probe: PairKey, previous: Option<u32>, actual: Option<u32>,
) -> bool {
    actual == prefix_expected(edited, made, probe, previous)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hit is None && rank == size && remaining == 0),
))]
pub(super) fn prefix_complete(size: usize, rank: usize, hit: PrefixHit, remaining: usize) -> bool {
    rank == size && prefix_exhausted(hit, remaining)
}

// Observe the same suffix under both prefixes across a borrowed edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 != key.0, out.1 == key.1, out.0 == (if key.0 == 0 { 1u32 } else { 0u32 }),
))]
pub(super) fn prefix_peer(key: PairKey) -> PairKey {
    (if key.0 == 0 { 1 } else { 0 }, key.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map.held(key), map.held(peer)),
))]
pub(super) fn prefix_read_pair<T, M: Tables<T, u32>>(map: &M, key: T, peer: T) -> (Option<u32>, Option<u32>) {
    let first = match map.get(&key) { Some(v) => Some(*v), None => None };
    let second = match map.get(&peer) { Some(v) => Some(*v), None => None };
    (first, second)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures only(*old(map), *final(map), key, Some(value)),
        out == (Some(value), if peer == key { Some(value) } else { old(map).held(peer) }),
))]
pub(super) fn prefix_write_pair<T: Copy, M: Edited<T, u32>>(
    map: &mut M, key: T, peer: T, value: u32,
) -> (Option<u32>, Option<u32>) {
    map.set(key, value);
    prefix_read_pair(map, key, peer)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures only(*old(map), *final(map), key, None::<u32>),
        out == (old(map).held(key), if peer == key { None } else { old(map).held(peer) }),
))]
pub(super) fn prefix_take_pair<T, M: Rows<T, u32>>(map: &mut M, key: T, peer: T) -> (Option<u32>, Option<u32>) {
    let taken = map.take(&key);
    let retained = match map.get(&peer) { Some(v) => Some(*v), None => None };
    (taken, retained)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!old(set).has(key), old(set).has(peer) || key == peer),
        forall|item: T| #[trigger] final(set).has(item) == (old(set).has(item) || item == key),
        forall|item: T| super::edited_member(item == key && out.0, #[trigger] final(set).has(item), true) == old(set).has(item),
))]
pub(super) fn prefix_enter_pair<T, S: Members<T> + super::Asked<T>>(set: &mut S, key: T, peer: T) -> (bool, bool) {
    let added = set.enter(key);
    (added, set.holds(&peer))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(set).has(key), old(set).has(peer) && key != peer),
        forall|item: T| #[trigger] final(set).has(item) == (old(set).has(item) && item != key),
        forall|item: T| super::edited_member(item == key && out.0, #[trigger] final(set).has(item), false) == old(set).has(item),
))]
pub(super) fn prefix_leave_pair<T, S: Members<T> + super::Asked<T>>(set: &mut S, key: T, peer: T) -> (bool, bool) {
    let removed = set.leave(&key);
    (removed, set.holds(&peer))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved.held(key) == previous && live.held(key) == expected),
))]
pub(super) fn prefix_fork_lookup<T, M: Tables<T, u32>>(
    saved: &M, live: &M, key: T, previous: Option<u32>, expected: Option<u32>,
) -> bool {
    let prior = match saved.get(&key) { Some(v) => Some(*v), None => None };
    let current = match live.get(&key) { Some(v) => Some(*v), None => None };
    prior == previous && current == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == (previous is Some) && live == (expected is Some)),
))]
pub(super) fn prefix_fork_member(previous: Option<u32>, expected: Option<u32>, saved: bool, live: bool) -> bool {
    saved == previous.is_some() && live == expected.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map_size == prefix_size(before.0) + prefix_size(before.1) && group_size == map_size),
))]
pub(super) fn prefix_saved_extent(before: PrefixRows, map_size: usize, group_size: usize) -> bool {
    map_size == prefix_count(before) && group_size == map_size
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((prefix_size(before.0) + prefix_size(before.1) == 0)
        == (forall|key: PairKey| !#[trigger] saved.has(key))),
))]
pub(super) fn prefix_saved_empty<S: EmptyGroup<PairKey>>(before: PrefixRows, saved: &S) -> bool {
    saved.is_none() == (prefix_count(before) == 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key.1 == suffix && (!odd || value % 2 == 1)),
))]
pub(super) fn prefix_suffix_match(key: PairKey, value: u32, suffix: u32, odd: bool) -> bool {
    key.1 == suffix && passes_filter(value, odd)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if left is Some && (!odd || left->Some_0 % 2 == 1) {
        Some(((0u32, suffix), left->Some_0))
    } else if right is Some && (!odd || right->Some_0 % 2 == 1) {
        Some(((1u32, suffix), right->Some_0))
    } else { None }),
))]
pub(super) fn prefix_suffix_first(suffix: u32, left: Option<u32>, right: Option<u32>, odd: bool) -> PrefixHit {
    if let Some(v) = left {
        if passes_filter(v, odd) { return Some(((0, suffix), v)); }
    }
    match right {
        Some(v) => if passes_filter(v, odd) { Some(((1, suffix), v)) } else { None },
        None => None,
    }
}

// A cross-prefix interval excludes its left cut and includes its right cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((0u32, after), (1u32, through)),
))]
pub(super) fn prefix_window(after: u32, through: u32) -> (PairKey, PairKey) {
    ((0, after), (1, through))
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn prefix_slots(rows: Slots, lo: Option<u32>, hi: Option<u32>, odd: bool) -> SlotHits {
        (eligible_hit(0, rows.0, lo, hi, odd), eligible_hit(1, rows.1, lo, hi, odd),
            eligible_hit(u32::MAX, rows.2, lo, hi, odd))
    }

    pub(super) open spec fn prefix_joined_hit(left: SlotHits, right: SlotHits, rank: int) -> PrefixHit {
        if rank < page_size(left) { tagged_at(0, left, rank) }
        else { tagged_at(1, right, rank - page_size(left)) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == prefix_slots(rows.0, Some(after), None, odd),
        out.1 == prefix_slots(rows.1, None, Some(through), odd),
))]
pub(super) fn prefix_candidates(rows: PrefixRows, after: u32, through: u32, odd: bool) -> (SlotHits, SlotHits) {
    (eligible_slots(rows.0, Some(after), None, odd), eligible_slots(rows.1, None, Some(through), odd))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        Some((key, _)) => (rank + remaining + 1 == size, Some(key)),
        None => (rank == size && remaining == 0, None),
    }),
))]
pub(super) fn prefix_advance(size: usize, rank: usize, hit: PrefixHit, remaining: usize) -> (bool, Option<PairKey>) {
    match hit {
        Some((key, _)) => (rank < size && remaining == size - rank - 1, Some(key)),
        None => (prefix_complete(size, rank, hit, remaining), None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if 0 < rank && rank < page_size(left) + page_size(right) {
        prefix_joined_hit(left, right, rank - 1)
    } else { None }),
))]
pub(super) fn prefix_previous(left: SlotHits, right: SlotHits, rank: usize) -> PrefixHit {
    if rank > 0 && rank < prefix_span(left, right) { prefix_ranked(left, right, rank - 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank + 1 < page_size(left) + page_size(right) {
        prefix_joined_hit(left, right, rank + 1)
    } else { None }),
))]
pub(super) fn prefix_successor(left: SlotHits, right: SlotHits, rank: usize) -> PrefixHit {
    let size = prefix_span(left, right);
    if rank < size && size - rank > 1 { prefix_ranked(left, right, rank + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if 0 < rank && rank < page_size(left) + page_size(right) {
        prefix_joined_hit(left, right, 0)
    } else { None }),
))]
pub(super) fn prefix_head_start(left: SlotHits, right: SlotHits, rank: usize) -> PrefixHit {
    if rank > 0 && rank < prefix_span(left, right) { prefix_ranked(left, right, 0) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank + 1 < page_size(left) + page_size(right) {
        prefix_joined_hit(left, right, page_size(left) + page_size(right) - 1)
    } else { None }),
))]
pub(super) fn prefix_tail_end(left: SlotHits, right: SlotHits, rank: usize) -> PrefixHit {
    let size = prefix_span(left, right);
    if rank < size && size - rank > 1 { prefix_ranked(left, right, size - 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((first is Some) == (count > 0) && (last is Some) == (count > 0)
        && (if count <= 1 { first == last } else {
            first is Some && last is Some && (first->Some_0.0.0 < last->Some_0.0.0
                || (first->Some_0.0.0 == last->Some_0.0.0 && first->Some_0.0.1 < last->Some_0.0.1))
        })),
))]
pub(super) fn prefix_endpoints(count: usize, first: PrefixHit, last: PrefixHit) -> bool {
    first.is_some() == (count > 0) && last.is_some() == (count > 0)
        && if count <= 1 { first == last } else { prefix_precedes(first, last) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (current, next) {
        (Some((a, _)), Some((b, _))) => (a.0 != b.0) == (rank + 1 == split),
        _ => true,
    }),
))]
pub(super) fn prefix_crossing(split: usize, rank: usize, current: PrefixHit, next: PrefixHit) -> bool {
    match (current, next) {
        (Some((a, _)), Some((b, _))) => (a.0 != b.0) == (rank < split && split - rank == 1),
        _ => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank >= size { lower == 0 && upper == 0 }
        else { lower == (if rank < split { rank } else { split }) && lower + upper == rank }),
))]
pub(super) fn prefix_head_counts(size: usize, split: usize, rank: usize, lower: usize, upper: usize) -> bool {
    if rank >= size { return lower == 0 && upper == 0; }
    let left = if rank < split { rank } else { split };
    lower == left && upper == rank - left
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank >= size { lower == 0 && upper == 0 }
        else { lower == (if rank < split { split - rank - 1 } else { 0int })
            && lower + upper + rank + 1 == size }),
))]
pub(super) fn prefix_tail_counts(size: usize, split: usize, rank: usize, lower: usize, upper: usize) -> bool {
    if rank >= size { return lower == 0 && upper == 0; }
    let left = if rank < split { split - rank - 1 } else { 0 };
    let rest = size - rank - 1;
    lower == left && left <= rest && upper == rest - left
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key.0 == tag),
))]
pub(super) fn prefix_selection(key: PairKey, tag: u32) -> bool {
    key.0 == tag
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if 0 < rank && rank < page_size(left) + page_size(right) {
        first == prefix_joined_hit(left, right, 0) && prior == prefix_joined_hit(left, right, rank - 1)
    } else { first is None && prior is None }),
))]
pub(super) fn prefix_head_matches(left: SlotHits, right: SlotHits, rank: usize, first: PrefixHit, prior: PrefixHit) -> bool {
    first == prefix_head_start(left, right, rank) && prior == prefix_previous(left, right, rank)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank + 1 < page_size(left) + page_size(right) {
        next == prefix_joined_hit(left, right, rank + 1)
            && last == prefix_joined_hit(left, right, page_size(left) + page_size(right) - 1)
    } else { next is None && last is None }),
))]
pub(super) fn prefix_tail_matches(left: SlotHits, right: SlotHits, rank: usize, next: PrefixHit, last: PrefixHit) -> bool {
    next == prefix_successor(left, right, rank) && last == prefix_tail_end(left, right, rank)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (read.0 == made && read.1 == retained),
))]
pub(super) fn prefix_edit_matches(read: (Option<u32>, Option<u32>), made: Option<u32>, retained: Option<u32>) -> bool {
    read == (made, retained)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (kept == retained && held == (retained is Some)),
))]
pub(super) fn prefix_sibling_matches(kept: Option<u32>, held: bool, retained: Option<u32>) -> bool {
    kept == retained && held == retained.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (1u32, key.1),
))]
pub(super) fn prefix_suffix_bound(key: PairKey) -> PairKey {
    (1, key.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == key.0, *out.1 == key.1,
))]
pub(super) fn prefix_borrow(key: &PairKey) -> (u32, &u32) {
    (key.0, &key.1)
}

// The predecessor of the minimum saturates. An exclusive cut can never return that key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if key.1 > 0 { (key.0, (key.1 - 1) as u32) }
        else if key.0 > 0 { ((key.0 - 1) as u32, u32::MAX) }
        else { (0u32, 0u32) }),
))]
pub(super) fn prefix_predecessor(key: PairKey) -> PairKey {
    if key.1 != 0 { (key.0, key.1 - 1) }
    else if key.0 != 0 { (key.0 - 1, u32::MAX) }
    else { key }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match hit {
        None => end,
        Some((key, _)) => if key.1 > 0 { (key.0, (key.1 - 1) as u32) }
            else if key.0 > 0 { ((key.0 - 1) as u32, u32::MAX) }
            else { (0u32, 0u32) },
    }),
))]
pub(super) fn prefix_gap_end(hit: PrefixHit, end: PairKey) -> PairKey {
    match hit { Some((key, _)) => prefix_predecessor(key), None => end }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed is None && (cut.0 < limit.0 || (cut.0 == limit.0 && cut.1 <= limit.1))),
))]
pub(super) fn prefix_gap(cut: PairKey, limit: PairKey, observed: PrefixHit) -> bool {
    observed.is_none() && !prefix_above(cut, limit)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (expected == observed && (expected is Some ==> expected->Some_0.0 == limit)),
))]
pub(super) fn prefix_singleton(limit: PairKey, expected: PrefixHit, observed: PrefixHit) -> bool {
    observed == expected && prefix_resume(limit, expected) == limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match previous {
        Some((key, _)) => rank > 0 && cut == key,
        None => rank == 0 && cut == start,
    }),
))]
pub(super) fn prefix_cut(start: PairKey, rank: usize, previous: PrefixHit, cut: PairKey) -> bool {
    previous.is_some() == (rank != 0) && cut == prefix_resume(start, previous)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == next && (current is None ==> next is None)),
))]
pub(super) fn prefix_restart(current: PrefixHit, next: PrefixHit, observed: PrefixHit) -> bool {
    observed == next && (current.is_some() || next.is_none())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank + 2 + remaining == size),
))]
pub(super) fn adjacency_residue(size: usize, rank: usize, remaining: usize) -> bool {
    rank < size && size - rank >= 2 && remaining == size - rank - 2
}

// Split (cut, end] at the final suffix of prefix zero, including cuts already in prefix one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if cut.0 == 0 { (0u32, u32::MAX) } else { cut }),
))]
pub(super) fn prefix_divider(cut: PairKey) -> PairKey {
    if cut.0 == 0 { (0, u32::MAX) } else { cut }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank < page_size(left) { tagged_at(0, left, rank as int) } else { None }),
))]
pub(super) fn prefix_left_hit(left: SlotHits, rank: usize) -> PrefixHit {
    if rank < slot_hit_count(left) { prefix_page_at(0, left, rank) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank > split { rank - split } else { 0int }),
))]
pub(super) fn prefix_right_rank(split: usize, rank: usize) -> usize {
    if rank > split { rank - split } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tagged_at(1, right, if rank > split { rank - split } else { 0int }),
))]
pub(super) fn prefix_right_hit(right: SlotHits, split: usize, rank: usize) -> PrefixHit {
    prefix_page_at(1, right, prefix_right_rank(split, rank))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match left { Some(_) => left, None => right }),
))]
pub(super) fn prefix_join(left: PrefixHit, right: PrefixHit) -> PrefixHit {
    if left.is_some() { left } else { right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((left is Some ==> left->Some_0.0.0 == 0)
        && (right is Some ==> right->Some_0.0.0 == 1)
        && whole == (match left { Some(_) => left, None => right })),
))]
pub(super) fn prefix_partition(left: PrefixHit, right: PrefixHit, whole: PrefixHit) -> bool {
    let lower = match left { None => true, Some((key, _)) => key.0 == 0 };
    let upper = match right { None => true, Some((key, _)) => key.0 == 1 };
    lower && upper && prefix_join(left, right) == whole
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rank + 2 <= size,
    ensures out + rank + 2 == size,
))]
pub(super) fn adjacent_back_skip(size: usize, rank: usize) -> usize {
    (size - rank) - 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == rank && has_prior == (rank > 0)),
))]
pub(super) fn adjacent_back_residue(rank: usize, left: usize, has_prior: bool) -> bool {
    left == rank && has_prior == (left != 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forward.0 is Some && forward.1 is Some
        && forward.0->Some_0.0 < forward.1->Some_0.0
        && backward == (forward.1, forward.0)),
))]
pub(super) fn mirrored_row_pair(forward: (SlotHit, SlotHit), backward: (SlotHit, SlotHit)) -> bool {
    match backward {
        (Some(row_hi), Some(row_lo)) => row_lo.0 < row_hi.0
            && forward.0 == Some(row_lo) && forward.1 == Some(row_hi),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forward.0 is Some && forward.1 is Some
        && forward.0->Some_0 < forward.1->Some_0
        && backward == (forward.1, forward.0)),
))]
pub(super) fn mirrored_member_pair(forward: (Option<u32>, Option<u32>), backward: (Option<u32>, Option<u32>)) -> bool {
    match backward {
        (Some(member_hi), Some(member_lo)) => member_lo < member_hi
            && forward.0 == Some(member_lo) && forward.1 == Some(member_hi),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forward.0 is Some && forward.1 is Some
        && forward.0->Some_0 < forward.1->Some_0
        && backward == (forward.1, forward.0)),
))]
pub(super) fn mirrored_threshold_pair(forward: (Option<i32>, Option<i32>), backward: (Option<i32>, Option<i32>)) -> bool {
    match backward {
        (Some(threshold_hi), Some(threshold_lo)) => threshold_lo < threshold_hi
            && forward.0 == Some(threshold_lo) && forward.1 == Some(threshold_hi),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forward.0 is Some && forward.1 is Some
        && forward.0->Some_0 < forward.1->Some_0
        && backward == (forward.1, forward.0)),
))]
pub(super) fn mirrored_instant_pair(forward: (Option<i64>, Option<i64>), backward: (Option<i64>, Option<i64>)) -> bool {
    match backward {
        (Some(instant_hi), Some(instant_lo)) => instant_lo < instant_hi
            && forward.0 == Some(instant_lo) && forward.1 == Some(instant_hi),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rank <= size,
    ensures out == (if rank < size { rank + 1 } else { size as int }),
))]
pub(super) fn prefix_inclusive_count(size: usize, rank: usize) -> usize {
    if rank == size { size } else { rank + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rank <= size,
    ensures out == (lower + upper == size && (if rank == size { upper == 0 } else { lower == rank + 1 })),
))]
pub(super) fn prefix_split_counts(size: usize, rank: usize, lower: usize, upper: usize) -> bool {
    let used = prefix_inclusive_count(size, rank);
    lower == used && upper == size - used
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == (if pivot is Some { pivot } else { last })),
))]
pub(super) fn prefix_split_max(pivot: PrefixHit, last: PrefixHit, observed: PrefixHit) -> bool {
    match pivot { Some(_) => pivot == observed, None => last == observed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == (if rank == 0 { None } else if pivot is Some { prior } else { penultimate })),
))]
pub(super) fn prefix_split_penultimate(
    rank: usize, pivot: PrefixHit, prior: PrefixHit, penultimate: PrefixHit, observed: PrefixHit,
) -> bool {
    if rank == 0 { observed.is_none() }
    else if pivot.is_none() { observed == penultimate }
    else { observed == prior }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == (if next is None { None } else { last })),
))]
pub(super) fn prefix_split_tail(next: PrefixHit, last: PrefixHit, observed: PrefixHit) -> bool {
    if next.is_some() { observed == last } else { observed.is_none() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (lower, upper) {
        (Some((a, _)), Some((b, _))) => a.0 < b.0 || (a.0 == b.0 && a.1 < b.1),
        (None, Some(_)) => false,
        (_, None) => true,
    }),
))]
pub(super) fn prefix_split_order(lower: PrefixHit, upper: PrefixHit) -> bool {
    upper.is_none() || prefix_precedes(lower, upper)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == clipped && suffix == next && first == (if lower is Some { lower } else { suffix })),
))]
pub(super) fn prefix_split_scan(
    first: PrefixHit, clipped: PrefixHit, lower: PrefixHit, suffix: PrefixHit, next: PrefixHit,
) -> bool {
    clipped == first && next == suffix && prefix_join(lower, suffix) == first
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows.1, rows.2, rows.0),
))]
pub(super) fn rotate_slots(rows: Slots) -> Slots {
    (rows.1, rows.2, rows.0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(map).held(0), old(map).held(1), old(map).held(u32::MAX)),
        forall|k: u32| #[trigger] final(map).held(k) ==
            (if k == 0 { out.1 } else if k == 1 { out.2 } else if k == u32::MAX { out.0 } else { old(map).held(k) }),
))]
pub(super) fn rotate_rows<M: Rows<u32, u32>>(map: &mut M) -> Slots {
    let front = swap_rows(map, 0, 1);
    let back = swap_rows(map, 1, u32::MAX);
    (front.0, front.1, back.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(set).has(0), old(set).has(1), old(set).has(u32::MAX)),
        forall|k: u32| #[trigger] final(set).has(k) ==
            (if k == 0 { out.1 } else if k == 1 { out.2 } else if k == u32::MAX { out.0 } else { old(set).has(k) }),
))]
pub(super) fn rotate_members<S: Members<u32>>(set: &mut S) -> (bool, bool, bool) {
    let front = swap_members(set, 0, 1);
    let back = swap_members(set, 1, u32::MAX);
    (front.0, front.1, back.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (local == (indexed(rows.0), indexed(rows.1), indexed(rows.2)) && local == shared),
))]
pub(super) fn rotation_record(rows: Slots, local: (bool, bool, bool), shared: (bool, bool, bool)) -> bool {
    shared == local && local == (
        odd_payload(rows.0).is_some(), odd_payload(rows.1).is_some(), odd_payload(rows.2).is_some(),
    )
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if key == 0 { 1u32 } else if key == 1 { u32::MAX } else if key == u32::MAX { 0u32 } else { key }),
))]
pub(super) fn rotation_source(key: u32) -> u32 {
    swap_key(swap_key(key, 1, u32::MAX), 0, 1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map.held(key) == prior.held(
        if key == 0 { 1u32 } else if key == 1 { u32::MAX } else if key == u32::MAX { 0u32 } else { key })),
))]
pub(super) fn rotated_read<M: Tables<u32, u32>, N: Tables<u32, u32>>(map: &M, prior: &N, key: u32) -> bool {
    read_value(map, key) == read_value(prior, rotation_source(key))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((forall|k: u32| !#[trigger] set.has(k)) ==
        (!indexed(rows.0) && !indexed(rows.1) && !indexed(rows.2))),
))]
pub(super) fn rotation_empty<S: EmptyGroup<u32>>(set: &S, rows: Slots) -> bool {
    let empty = odd_payload(rows.0).is_none() && odd_payload(rows.1).is_none() && odd_payload(rows.2).is_none();
    set.is_none() == empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_map == (rows.0 == rows.1 && rows.1 == rows.2)
        && same_local == (indexed(rows.0) == indexed(rows.1) && indexed(rows.1) == indexed(rows.2))
        && same_shared == same_local),
))]
pub(super) fn rotation_snapshot(rows: Slots, same_map: bool, same_local: bool, same_shared: bool) -> bool {
    let a = odd_payload(rows.0).is_some();
    let b = odd_payload(rows.1).is_some();
    let c = odd_payload(rows.2).is_some();
    same_map == (rotate_slots(rows) == rows) && same_shared == same_local && same_local == (a == b && a == c)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match first { Some((k, _)) => Some(k), None => after }),
))]
pub(super) fn rotation_cursor(after: Option<u32>, first: SlotHit) -> Option<u32> {
    match first { Some((key, _)) => Some(key), None => after }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (page == (first, second, third)
        && (second is Some ==> first is Some && first->Some_0.0 < second->Some_0.0)
        && (third is Some ==> second is Some && second->Some_0.0 < third->Some_0.0)),
))]
pub(super) fn rotation_page(page: SlotHits, first: SlotHit, second: SlotHit, third: SlotHit) -> bool {
    slot_order(page) && (first, second, third) == page
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == (match page.0 { Some((k, _)) => Some(k), None => None })
        && second == (match page.1 { Some((k, _)) => Some(k), None => None })),
))]
pub(super) fn rotation_front(page: SlotHits, first: Option<u32>, second: Option<u32>) -> bool {
    (row_key(page.0), row_key(page.1)) == (first, second)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (last == (match (page.2, page.1, page.0) {
        (Some((k, _)), _, _) => Some(k),
        (_, Some((k, _)), _) => Some(k),
        (_, _, Some((k, _))) => Some(k),
        _ => None,
    })),
))]
pub(super) fn rotation_back(page: SlotHits, last: Option<u32>) -> bool {
    row_key(first_slot(page.2, page.1, page.0)) == last
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn slot_at_key(rows: Slots, key: u32) -> Option<u32> {
        if key == 0 { rows.0 } else if key == 1 { rows.1 } else if key == u32::MAX { rows.2 } else { None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rows.0 is Some { Some((0u32, rows.0->Some_0)) }
        else if rows.1 is Some { Some((1u32, rows.1->Some_0)) }
        else if rows.2 is Some { Some((u32::MAX, rows.2->Some_0)) } else { None }),
))]
pub(super) fn sparse_front(rows: Slots) -> SlotHit {
    let (zero, one, maximum) = eligible_slots(rows, None, None, false);
    first_slot(zero, one, maximum)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rows.2 is Some { Some((u32::MAX, rows.2->Some_0)) }
        else if rows.1 is Some { Some((1u32, rows.1->Some_0)) }
        else if rows.0 is Some { Some((0u32, rows.0->Some_0)) } else { None }),
))]
pub(super) fn sparse_back(rows: Slots) -> SlotHit {
    let hits = eligible_slots(rows, None, None, false);
    first_slot(hits.2, hits.1, hits.0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        if hit is Some && hit->Some_0.0 == 0 { None } else { rows.0 },
        if hit is Some && hit->Some_0.0 == 1 { None } else { rows.1 },
        if hit is Some && hit->Some_0.0 == u32::MAX { None } else { rows.2 },
    ),
))]
pub(super) fn sparse_rest(rows: Slots, hit: SlotHit) -> Slots {
    match hit {
        Some((removed, _)) => slot_edit(rows, removed, None),
        None => rows,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (after == (if before == 0 { 0int } else { before - 1 })
        && (hit is Some) == (before > 0)),
))]
pub(super) fn sparse_step(before: usize, after: usize, hit: SlotHit) -> bool {
    match hit {
        Some(_) => before != 0 && after == before - 1,
        None => before == 0 && after == 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (plan % 2 == 1, plan % 4 >= 2, plan % 8 >= 4),
))]
pub(super) fn sparse_turns(plan: u8) -> (bool, bool, bool) {
    (plan % 2 != 0, plan % 4 > 1, plan % 8 > 3)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hint.0 <= size && (hint.1 is Some ==> size <= hint.1->Some_0)),
))]
pub(super) fn sparse_hint(size: usize, hint: (usize, Option<usize>)) -> bool {
    walk_hint(size, 0, hint)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows == (None, None, None) && front is None && back is None),
))]
pub(super) fn sparse_exhausted(rows: Slots, front: SlotHit, back: SlotHit) -> bool {
    slot_count(rows) == 0 && walk_exhausted(front, back)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (local == shared && local == (match hit { Some((k, _)) => Some(k), None => None })),
))]
pub(super) fn sparse_member(hit: SlotHit, local: Option<u32>, shared: Option<u32>) -> bool {
    row_key(hit) == shared && shared == local
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        if left == 0 { slot_at_key(rows, right) } else if right == 0 { slot_at_key(rows, left) } else { rows.0 },
        if left == 1 { slot_at_key(rows, right) } else if right == 1 { slot_at_key(rows, left) } else { rows.1 },
        if left == u32::MAX { slot_at_key(rows, right) } else if right == u32::MAX { slot_at_key(rows, left) } else { rows.2 },
    ),
))]
pub(super) fn sparse_swapped(rows: Slots, left: u32, right: u32) -> Slots {
    (
        slot_value(rows, swap_key(0, left, right)),
        slot_value(rows, swap_key(1, left, right)),
        slot_value(rows, swap_key(u32::MAX, left, right)),
    )
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (expected == observed && (prior is Some && observed is Some ==>
        if back { observed->Some_0.0 < prior->Some_0.0 } else { prior->Some_0.0 < observed->Some_0.0 })),
))]
pub(super) fn sparse_draw(expected: SlotHit, observed: SlotHit, prior: SlotHit, back: bool) -> bool {
    observed == expected && match (prior, observed) {
        (Some((old_key, _)), Some((key, _))) => if back { old_key > key } else { key > old_key },
        _ => true,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn drawn_endpoint(rows: Slots, back: bool) -> SlotHit {
        if back && rows.2 is Some { Some((u32::MAX, rows.2->Some_0)) }
        else if !back && rows.0 is Some { Some((0u32, rows.0->Some_0)) }
        else if rows.1 is Some { Some((1u32, rows.1->Some_0)) }
        else if rows.0 is Some { Some((0u32, rows.0->Some_0)) }
        else if rows.2 is Some { Some((u32::MAX, rows.2->Some_0)) } else { None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == drawn_endpoint(rows, back),
))]
pub(super) fn sparse_pick(rows: Slots, back: bool) -> SlotHit {
    if back { sparse_back(rows) } else { sparse_front(rows) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((hit is Some && low is Some ==> low->Some_0.0 < hit->Some_0.0)
        && (hit is Some && high is Some ==> hit->Some_0.0 < high->Some_0.0)),
))]
pub(super) fn sparse_inside(hit: SlotHit, low: SlotHit, high: SlotHit) -> bool {
    match hit {
        Some((key, _)) => rank_window(key, row_key(low), row_key(high), false),
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if hit is None { (low, high) } else if back { (low, hit) } else { (hit, high) }),
))]
pub(super) fn sparse_edges(low: SlotHit, high: SlotHit, hit: SlotHit, back: bool) -> (SlotHit, SlotHit) {
    match (back, hit) {
        (_, None) => (low, high),
        (true, Some(_)) => (low, hit),
        (false, Some(_)) => (hit, high),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((low is Some && high is Some ==> low->Some_0.0 < high->Some_0.0)
        && (rows.0 is Some ==> low is None && (high is Some ==> high->Some_0.0 > 0))
        && (rows.1 is Some ==> (low is Some ==> low->Some_0.0 < 1) && (high is Some ==> high->Some_0.0 > 1))
        && (rows.2 is Some ==> high is None && (low is Some ==> low->Some_0.0 < u32::MAX))),
))]
pub(super) fn sparse_remainder(rows: Slots, low: SlotHit, high: SlotHit) -> bool {
    let (first, middle, last) = eligible_slots(rows, None, None, false);
    sparse_inside(low, None, high) && sparse_inside(first, low, high)
        && sparse_inside(middle, low, high) && sparse_inside(last, low, high)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == {
        let n = (if rows.0 is Some { 1int } else { 0int }) + (if rows.1 is Some { 1int } else { 0int })
            + (if rows.2 is Some { 1int } else { 0int });
        local.0 <= n && shared.0 <= n && (local.1 is Some ==> n <= local.1->Some_0)
            && (shared.1 is Some ==> n <= shared.1->Some_0)
    },
))]
pub(super) fn sparse_member_hints(
    rows: Slots, local: (usize, Option<usize>), shared: (usize, Option<usize>),
) -> bool {
    walk_hints(slot_count(rows), 0, local, shared)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank + 2 <= size && upper && lower),
))]
pub(super) fn adjacent_presence(size: usize, rank: usize, upper: bool, lower: bool) -> bool {
    suffix_length(size, rank) >= 2 && upper && lower
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lower == (if rank < page_size(left) { tagged_at(0, left, rank as int) } else { None })
        && upper == tagged_at(1, right, if rank > page_size(left) { rank - page_size(left) } else { 0int })),
))]
pub(super) fn prefix_halves(
    left: SlotHits, right: SlotHits, rank: usize, lower: PrefixHit, upper: PrefixHit,
) -> bool {
    lower == prefix_left_hit(left, rank) && upper == prefix_right_hit(right, slot_hit_count(left), rank)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank <= size && suffix == minimum && (minimum is Some) == (rank + 1 < size)),
))]
pub(super) fn prefix_split_min(rank: usize, size: usize, suffix: PrefixHit, minimum: PrefixHit) -> bool {
    rank <= size && suffix == minimum && minimum.is_some() == (suffix_length(size, rank) > 1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (skip <= size && (first is Some) == (skip < size) && (last is Some) == (skip < size)
        && (skip + 1 == size ==> first == last) && (skip + 1 < size ==> first->Some_0 < last->Some_0)),
))]
pub(super) fn cursor_ends(size: usize, skip: usize, first: Option<u32>, last: Option<u32>) -> bool {
    if skip > size { return false; }
    match (first, last) {
        (None, None) => skip == size,
        (Some(lo), Some(hi)) => match size - skip { 0 => false, 1 => lo == hi, _ => lo < hi },
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((first is Some) == (skip + skip < size) && (last is Some) == (skip + skip < size)
        && (skip + skip + 1 == size ==> first == last)
        && (skip + skip + 1 < size ==> first->Some_0 < last->Some_0)),
))]
pub(super) fn cursor_middle(size: usize, skip: usize, first: Option<u32>, last: Option<u32>) -> bool {
    let inner = suffix_length(suffix_length(size, skip), skip);
    cursor_ends(inner, 0, first, last)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (through <= size && match hit {
        Some(row) => row.0 == key && through == lower + 1,
        None => lower == through,
    }),
))]
pub(super) fn probe_span(key: u32, size: usize, lower: usize, through: usize, hit: SlotHit) -> bool {
    through <= size && match row_key(hit) {
        Some(found) => found == key && lower < through && through - lower == 1,
        None => through == lower,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if hit is Some { floor == hit && ceiling == hit && hit->Some_0.0 == key }
        else { (floor is Some ==> floor->Some_0.0 < key) && (ceiling is Some ==> key < ceiling->Some_0.0) }),
))]
pub(super) fn probe_neighbors(key: u32, floor: SlotHit, ceiling: SlotHit, hit: SlotHit) -> bool {
    match hit {
        Some((k, _)) => k == key && floor == ceiling && ceiling == hit,
        None => rank_window(key, row_key(floor), row_key(ceiling), false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!alien && (one ==> size >= 1) && (two ==> size >= 1) && (one && two ==> size >= 2)),
))]
pub(super) fn borrowed_tag_column(one: bool, two: bool, alien: bool, size: usize) -> bool {
    !alien && match (one, two) {
        (true, true) => size > 1,
        (false, false) => true,
        _ => size != 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if lo >= hi { None } else if back { Some((hi - 1) as usize) } else { Some(lo) }),
))]
pub(super) fn sparse_rank(lo: usize, hi: usize, back: bool) -> Option<usize> {
    if lo < hi { Some(if back { hi - 1 } else { lo }) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if lo >= hi { (lo, hi) } else if back { (lo, (hi - 1) as usize) } else { ((lo + 1) as usize, hi) }),
))]
pub(super) fn sparse_bounds(lo: usize, hi: usize, back: bool) -> (usize, usize) {
    if hi <= lo { return (lo, hi); }
    if back { (lo, hi - 1) } else { (lo + 1, hi) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rank == Some(0usize) { page.0 } else if rank == Some(1usize) { page.1 }
        else if rank == Some(2usize) { page.2 } else { None }),
))]
pub(super) fn sparse_at(page: SlotHits, rank: Option<usize>) -> SlotHit {
    match rank {
        Some(0) => page.0,
        Some(1) => page.1,
        Some(2) => page.2,
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hi <= size && lo + remaining == hi),
))]
pub(super) fn sparse_span(lo: usize, hi: usize, size: usize, remaining: usize) -> bool {
    lo <= hi && hi <= size && hi - lo == remaining
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if back { high } else { low }),
))]
pub(super) fn sparse_prior(low: SlotHit, high: SlotHit, back: bool) -> SlotHit {
    match back { true => high, false => low }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank < usize::MAX && hint.0 <= rank + 1 && (hint.1 is Some ==> rank + 1 <= hint.1->Some_0)),
))]
pub(super) fn adjacent_upper_hint(rank: usize, hint: (usize, Option<usize>)) -> bool {
    rank != usize::MAX && sparse_hint(rank + 1, hint)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count == (if skip + skip < size { size - skip - skip } else { 0int })),
))]
pub(super) fn middle_count(size: usize, skip: usize, count: usize) -> bool {
    let after_front = suffix_length(size, skip);
    count == suffix_length(after_front, skip)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == reverse_last && last == reverse_first),
))]
pub(super) fn middle_mirror(first: Option<u32>, last: Option<u32>, reverse_first: Option<u32>, reverse_last: Option<u32>) -> bool {
    (reverse_last, reverse_first) == (first, last)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lower <= through && through <= lower + 1 && through + above == size),
))]
pub(super) fn probe_partition(size: usize, lower: usize, through: usize, above: usize) -> bool {
    through >= lower && through - lower <= 1 && size >= through && size - through == above
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank <= size && hint.0 <= (if rank == size { size as int } else { rank + 1 })
        && (hint.1 is Some ==> (if rank == size { size as int } else { rank + 1 }) <= hint.1->Some_0)),
))]
pub(super) fn prefix_lower_hint(size: usize, rank: usize, hint: (usize, Option<usize>)) -> bool {
    rank <= size && sparse_hint(prefix_inclusive_count(size, rank), hint)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank <= size && hint.0 <= (if rank < size { size - rank - 1 } else { 0int })
        && (hint.1 is Some ==> (if rank < size { size - rank - 1 } else { 0int }) <= hint.1->Some_0)),
))]
pub(super) fn prefix_upper_hint(size: usize, rank: usize, hint: (usize, Option<usize>)) -> bool {
    rank <= size && sparse_hint(size - prefix_inclusive_count(size, rank), hint)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank <= size && remaining == (if size > rank + 2 { size - rank - 2 } else { 0int })),
))]
pub(super) fn prefix_after_max(size: usize, rank: usize, remaining: usize) -> bool {
    rank <= size && remaining == suffix_length(suffix_length(size, rank), 2)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (original == alias && (original ==> size >= 1) && (sibling ==> size >= 1)
        && (original && sibling ==> size >= 2)),
))]
pub(super) fn borrowed_tag_row(original: bool, alias: bool, sibling: bool, size: usize) -> bool {
    original == alias && borrowed_tag_column(alias, sibling, false, size)
}

// A guarded edit can read the key it writes, or a different key in the same snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == actual, out@[1] == None, out@[2] == Some(0u32), out@[3] == Some(u32::MAX),
))]
pub(super) fn guard_cases(actual: Option<u32>) -> [Option<u32>; 4] {
    [actual, None, Some(0), Some(u32::MAX)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (slot_at_key(rows, guard) == expected),
))]
pub(super) fn guard_matches(rows: Slots, guard: u32, expected: Option<u32>) -> bool {
    slot_value(rows, guard) == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if allow && key == 0 { value } else { rows.0 }),
        out.1 == (if allow && key == 1 { value } else { rows.1 }),
        out.2 == (if allow && key == u32::MAX { value } else { rows.2 }),
))]
pub(super) fn guarded_slots(rows: Slots, allow: bool, key: u32, value: Option<u32>) -> Slots {
    if allow { slot_edit(rows, key, value) } else { rows }
}

// A refused edit has no receipt. An accepted insertion has a receipt with an absent prior value.
// Undo compares the installed payload again, even when both payloads have the same index parity.
pub(super) type EditReceipt = Option<(Option<u32>, bool)>;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if old(map).held(guard) == expected {
            Some((old(map).held(key), old(set).has(key) != indexed(value)))
        } else { None }),
        forall|k: u32| #[trigger] final(map).held(k) ==
            (if old(map).held(guard) == expected && k == key { value } else { old(map).held(k) }),
        forall|k: u32| #[trigger] final(set).has(k) ==
            (if old(map).held(guard) == expected && k == key { indexed(value) } else { old(set).has(k) }),
))]
pub(super) fn guarded_edit<M: Rows<u32, u32>, S: Members<u32>>(
    map: &mut M, set: &mut S, guard: u32, expected: Option<u32>, key: u32, value: Option<u32>,
) -> EditReceipt {
    if read_value(map, guard) != expected { return None; }
    Some(indexed_edit(map, set, key, value))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (allow && (indexed(prior) != indexed(value))),
))]
pub(super) fn guarded_change(prior: Option<u32>, value: Option<u32>, allow: bool) -> bool {
    allow && odd_payload(prior).is_some() != odd_payload(value).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reply == (if allow { Some((prior, indexed(prior) != indexed(value))) } else { None })),
))]
pub(super) fn guarded_reply(
    prior: Option<u32>, value: Option<u32>, allow: bool, reply: EditReceipt,
) -> bool {
    match reply {
        Some((old, changed)) => allow && old == prior && changed == guarded_change(prior, value, allow),
        None => !allow,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if allow && guard == key { value == expected } else { allow }),
))]
pub(super) fn guard_replay(guard: u32, key: u32, expected: Option<u32>, value: Option<u32>, allow: bool) -> bool {
    allow && (key != guard || expected == value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reply == (if replay { Some((value, false)) } else { None })),
))]
pub(super) fn replay_reply(value: Option<u32>, replay: bool, reply: EditReceipt) -> bool {
    match reply {
        None => !replay,
        Some((prior, changed)) => replay && prior == value && !changed,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (after + (if allow && prior is Some { 1int } else { 0int })
        == before + (if allow && value is Some { 1int } else { 0int })),
))]
pub(super) fn guarded_size(before: usize, after: usize, prior: Option<u32>, value: Option<u32>, allow: bool) -> bool {
    match (allow, prior, value) {
        (true, None, Some(_)) => after > before && after - before == 1,
        (true, Some(_), None) => before > after && before - after == 1,
        _ => before == after,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (after + (if allow && indexed(prior) { 1int } else { 0int })
        == before + (if allow && indexed(value) { 1int } else { 0int })),
))]
pub(super) fn guarded_index_size(before: usize, after: usize, prior: Option<u32>, value: Option<u32>, allow: bool) -> bool {
    guarded_size(before, after, odd_payload(prior), odd_payload(value), allow)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (original.held(probe) == prior && live.held(probe) ==
        (if allow && key == probe { value } else { prior })),
))]
pub(super) fn guarded_read<M: Tables<u32, u32>>(
    original: &M, live: &M, probe: u32, prior: Option<u32>, allow: bool, key: u32, value: Option<u32>,
) -> bool {
    let current = if allow && probe == key { value } else { prior };
    read_value(original, probe) == prior && read_value(live, probe) == current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (local.has(probe) == indexed(current) && saved == indexed(prior) && live == indexed(current)),
))]
pub(super) fn guarded_members<S: super::Asked<u32>>(
    local: &S, probe: u32, prior: Option<u32>, current: Option<u32>, saved: bool, live: bool,
) -> bool {
    saved == odd_payload(prior).is_some() && local.holds(&probe) == live && live == odd_payload(current).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found == expected && first == (match expected { Some((k, _)) => Some(k), None => None })),
))]
pub(super) fn guarded_scan(expected: SlotHit, found: SlotHit, first: Option<u32>) -> bool {
    found == expected && first == row_key(found)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (saved == (prior_count == 0) && local == (count == 0) && shared == (count == 0)),
))]
pub(super) fn guarded_empty(prior_count: usize, count: usize, saved: bool, local: bool, shared: bool) -> bool {
    saved == (prior_count == 0) && local == shared && shared == (count == 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let hits = prefix_slots(rows, None, None, false);
        out.0 == (if hits.0 is Some { hits.0 } else if hits.1 is Some { hits.1 } else { hits.2 })
        && out.1 == (if hits.0 is Some && hits.1 is Some { hits.1 }
            else if hits.0 is Some || hits.1 is Some { hits.2 } else { None })
        && out.2 == (if hits.0 is Some && hits.1 is Some { hits.2 } else { None })
    }),
))]
pub(super) fn sparse_page(rows: Slots) -> SlotHits {
    slot_page(eligible_slots(rows, None, None, false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if lo >= hi { None } else {
        let rank = if back { hi - 1 } else { lo as int };
        if rank == 0 { page.0 } else if rank == 1 { page.1 } else if rank == 2 { page.2 } else { None }
    }),
        out.1 == (if lo < hi && !back { lo + 1 } else { lo as int }),
        out.2 == (if lo < hi && back { hi - 1 } else { hi as int }),
))]
pub(super) fn sparse_advance(page: SlotHits, lo: usize, hi: usize, back: bool) -> (SlotHit, usize, usize) {
    let hit = sparse_at(page, sparse_rank(lo, hi, back));
    let (start, end) = sparse_bounds(lo, hi, back);
    (hit, start, end)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == ranked && ranked == expected
        && (observed is Some && low is Some ==> low->Some_0.0 < observed->Some_0.0)
        && (observed is Some && high is Some ==> observed->Some_0.0 < high->Some_0.0)),
))]
pub(super) fn sparse_row_matches(
    ranked: SlotHit, expected: SlotHit, observed: SlotHit, low: SlotHit, high: SlotHit, back: bool,
) -> bool {
    ranked == observed && sparse_draw(expected, observed, sparse_prior(low, high, back), back)
        && sparse_inside(observed, low, high)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ranked == hit && native == persistent
        && persistent == (match ranked { Some((k, _)) => Some(k), None => None })),
))]
pub(super) fn sparse_member_matches(ranked: SlotHit, hit: SlotHit, native: Option<u32>, persistent: Option<u32>) -> bool {
    ranked == hit && sparse_member(hit, native, persistent)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (end <= size && end == start + (if rest.0 is Some { 1int } else { 0int })
        + (if rest.1 is Some { 1int } else { 0int }) + (if rest.2 is Some { 1int } else { 0int })),
))]
pub(super) fn sparse_remaining(start: usize, end: usize, size: usize, rest: Slots) -> bool {
    sparse_span(start, end, size, slot_count(rest))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rest == (None, None, None) && front == (None, None) && back == (None, None)),
))]
pub(super) fn sparse_members_done(
    rest: Slots, front: (Option<u32>, Option<u32>), back: (Option<u32>, Option<u32>),
) -> bool {
    slot_count(rest) == 0 && sparse_member(None, front.0, front.1) && sparse_member(None, back.0, back.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank + 2 <= size && upper && lower && hint.0 <= rank
        && (hint.1 is Some ==> rank <= hint.1->Some_0)),
))]
pub(super) fn adjacent_draws(size: usize, rank: usize, upper: bool, lower: bool, hint: (usize, Option<usize>)) -> bool {
    adjacent_presence(size, rank, upper, lower) && sparse_hint(rank, hint)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank < usize::MAX && hint.0 <= rank + 1 && (hint.1 is Some ==> rank + 1 <= hint.1->Some_0)
        && left == rank && has_prior == (rank != 0)),
))]
pub(super) fn adjacent_prefix(rank: usize, hint: (usize, Option<usize>), left: usize, has_prior: bool) -> bool {
    adjacent_upper_hint(rank, hint) && adjacent_back_residue(rank, left, has_prior)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ({
        let a = slot_at_key(rows.0, suffix);
        let b = slot_at_key(rows.1, suffix);
        if a is Some && (!odd || a->Some_0 % 2 == 1) { Some(((0u32, suffix), a->Some_0)) }
        else if b is Some && (!odd || b->Some_0 % 2 == 1) { Some(((1u32, suffix), b->Some_0)) }
        else { None }
    }),
))]
pub(super) fn prefix_suffix_expected(rows: PrefixRows, suffix: u32, odd: bool) -> PrefixHit {
    prefix_suffix_first(suffix, slot_value(rows.0, suffix), slot_value(rows.1, suffix), odd)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (allow && (old(set).has(key) != indexed(value))),
        forall|k: u32| #[trigger] final(set).has(k) ==
            (if allow && k == key { indexed(value) } else { old(set).has(k) }),
))]
pub(super) fn guarded_sync<S: Members<u32>>(set: &mut S, key: u32, value: Option<u32>, allow: bool) -> bool {
    allow && sync_index(set, key, value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (shared == (indexed(rows.0), indexed(rows.1), indexed(rows.2))
        && shared == (local.has(0), local.has(1), local.has(u32::MAX))),
))]
pub(super) fn guarded_indexes<S: super::Asked<u32>>(rows: Slots, local: &S, shared: (bool, bool, bool)) -> bool {
    shared == slot_members(odd_slots(rows)) && held_slots(local) == shared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if row.0 == removed { Some(row) } else { None }),
))]
pub(super) fn detached_row(row: (u32, u32), removed: u32) -> SlotHit {
    replacement(removed, lookup(row, removed))
}

// Both traversals must identify the same adjacent entries, including payloads.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank + 2 + remaining == size && hint.0 <= remaining
        && (hint.1 is Some ==> remaining <= hint.1->Some_0)),
))]
pub(super) fn forward_pair_residue(
    size: usize, rank: usize, hint: (usize, Option<usize>), remaining: usize,
) -> bool {
    adjacency_residue(size, rank, remaining) && sparse_hint(remaining, hint)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_rows(low, first, row, pair)
        && backward == (pair.1, pair.0)),
))]
pub(super) fn row_scan_pair(
    low: SlotHit, first: SlotHit, row: (u32, u32), pair: (SlotHit, SlotHit),
    backward: (SlotHit, SlotHit),
) -> bool {
    row_adjacency(low, first, row, pair)
        && mirrored_row_pair(pair, backward)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pair.0 == Some(key) && pair.1 == reverse_limit(low, first)
        && pair.1 is Some && key < pair.1->Some_0 < target
        && backward == (pair.1, pair.0)),
))]
pub(super) fn threshold_scan_pair(
    low: Option<i32>, first: Option<i32>, key: i32, pair: (Option<i32>, Option<i32>),
    backward: (Option<i32>, Option<i32>), target: i32,
) -> bool {
    threshold_adjacency(low, first, key, pair, target)
        && mirrored_threshold_pair(pair, backward)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_rows(low, first, row, pair)
        && (odd ==> row.1 % 2 == 1 && pair.1->Some_0.1 % 2 == 1)
        && backward == (pair.1, pair.0)),
))]
pub(super) fn page_scan_pair(
    low: SlotHit, first: SlotHit, row: (u32, u32), pair: (SlotHit, SlotHit),
    backward: (SlotHit, SlotHit), odd: bool,
) -> bool {
    page_adjacency(low, first, row, pair, odd)
        && mirrored_row_pair(pair, backward)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows.0 is Some && rows.1 is Some && rows.0->Some_0.0 == key
        && Some(rows.1->Some_0.0) == reverse_limit(low, first) && key < rows.1->Some_0.0
        && rows.0->Some_0.1 % 2 == 1 && rows.1->Some_0.1 % 2 == 1
        && backward == (rows.1, rows.0)),
))]
pub(super) fn odd_scan_pair(
    low: Option<u32>, first: Option<u32>, key: u32, rows: (SlotHit, SlotHit),
    backward: (SlotHit, SlotHit),
) -> bool {
    odd_adjacency(low, first, key, rows)
        && mirrored_row_pair(rows, backward)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_members(low, first, key, pair) && cut < key
        && backward == (pair.1, pair.0)),
))]
pub(super) fn drain_scan_pair(
    low: Option<u32>, first: Option<u32>, key: u32, pair: (Option<u32>, Option<u32>),
    backward: (Option<u32>, Option<u32>), cut: u32,
) -> bool {
    drain_adjacency(low, first, key, pair, cut)
        && mirrored_member_pair(pair, backward)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_members(low, first, key, pair) && members == pair
        && backward == (pair.1, pair.0)),
))]
pub(super) fn transfer_scan_pair(
    low: Option<u32>, first: Option<u32>, key: u32, pair: (Option<u32>, Option<u32>),
    backward: (Option<u32>, Option<u32>), members: (Option<u32>, Option<u32>),
) -> bool {
    transfer_adjacency(low, first, key, pair, members)
        && mirrored_member_pair(pair, backward)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_rows(low, first, row, pair) && taken == low
        && backward == (pair.1, pair.0)),
))]
pub(super) fn fork_scan_pair(
    low: SlotHit, first: SlotHit, row: (u32, u32), pair: (SlotHit, SlotHit),
    backward: (SlotHit, SlotHit), taken: SlotHit,
) -> bool {
    fork_adjacency(low, first, row, pair, taken)
        && mirrored_row_pair(pair, backward)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_members(low, first, key, pair)
        && (if removing { pair.1->Some_0 < edited } else { pair.1->Some_0 <= edited })
        && backward == (pair.1, pair.0)),
))]
pub(super) fn edit_scan_pair(
    low: Option<u32>, first: Option<u32>, key: u32, pair: (Option<u32>, Option<u32>),
    backward: (Option<u32>, Option<u32>), edited: u32, removing: bool,
) -> bool {
    edit_adjacency(low, first, key, pair, edited, removing)
        && mirrored_member_pair(pair, backward)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_rows(low, first, row, pair) && first == Some(written) && row.0 < written.0
        && backward == (pair.1, pair.0)),
))]
pub(super) fn write_scan_pair(
    low: SlotHit, first: SlotHit, row: (u32, u32), pair: (SlotHit, SlotHit),
    backward: (SlotHit, SlotHit), written: (u32, u32),
) -> bool {
    write_adjacency(low, first, row, pair, written)
        && mirrored_row_pair(pair, backward)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (adjacent_rows(low, first, row, pair) && pair.1->Some_0.0 < removed
        && backward == (pair.1, pair.0)),
))]
pub(super) fn detached_scan_pair(
    low: SlotHit, first: SlotHit, row: (u32, u32), pair: (SlotHit, SlotHit),
    backward: (SlotHit, SlotHit), removed: u32,
) -> bool {
    detached_adjacency(low, first, row, pair, removed)
        && mirrored_row_pair(pair, backward)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pair.0 == Some(time) && pair.1 == reverse_limit(low, first)
        && pair.1 is Some && time < pair.1->Some_0 <= through
        && backward == (pair.1, pair.0)),
))]
pub(super) fn instant_scan_pair(
    low: Option<i64>, first: Option<i64>, time: i64, pair: (Option<i64>, Option<i64>),
    backward: (Option<i64>, Option<i64>), through: i64,
) -> bool {
    instant_adjacency(low, first, time, pair, through)
        && mirrored_instant_pair(pair, backward)
}

// Between the two draws the successor still contributes to the suffix length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank + 2 + remaining == size
        && middle.0 <= remaining + 1 && (middle.1 is Some ==> remaining + 1 <= middle.1->Some_0)
        && end.0 <= remaining && (end.1 is Some ==> remaining <= end.1->Some_0)),
))]
pub(super) fn forward_pair_hints(
    size: usize, rank: usize, middle: (usize, Option<usize>), end: (usize, Option<usize>), remaining: usize,
) -> bool {
    forward_pair_residue(size, rank, end, remaining) && adjacent_upper_hint(remaining, middle)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (adjacent_rows(*old(low), first, row, pair)
            && backward == (pair.1, pair.0)
            && valid_reverse_progress(position, (*old(low)) is Some)
            && valid_floor_descent(reverse_limit(*old(low), first), row, probe, expected)),
        *final(low) == (if out { Some(row) } else { *old(low) }),
))]
pub(super) fn floor_scan_step(
    low: &mut SlotHit, first: SlotHit, row: (u32, u32), probe: u32, expected: Option<u32>,
    position: (usize, usize, usize),
    pair: (SlotHit, SlotHit), backward: (SlotHit, SlotHit),
) -> bool {
    row_scan_pair(*low, first, row, pair, backward)
        && floor_reverse_step(low, first, row, probe, expected, position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (pair.0 == Some(key) && pair.1 == reverse_limit(*old(low), first)
            && pair.1 is Some && key < pair.1->Some_0 < target
            && backward == (pair.1, pair.0)
            && valid_reverse_progress(position, (*old(low)) is Some)
            && valid_threshold_descent(reverse_limit(*old(low), first), key, lo, hi, target)),
        *final(low) == (if out { Some(key) } else { *old(low) }),
))]
pub(super) fn threshold_scan_step(
    low: &mut Option<i32>, first: Option<i32>, key: i32, lo: i32, hi: i32, target: i32,
    position: (usize, usize, usize),
    pair: (Option<i32>, Option<i32>), backward: (Option<i32>, Option<i32>),
) -> bool {
    threshold_scan_pair(*low, first, key, pair, backward, target)
        && threshold_reverse_step(low, first, key, lo, hi, target, position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (adjacent_rows(*old(low), first, row, pair)
            && (odd ==> row.1 % 2 == 1 && pair.1->Some_0.1 % 2 == 1)
            && backward == (pair.1, pair.0)
            && valid_reverse_progress(position, (*old(low)) is Some)
            && valid_page_descent(reverse_limit(*old(low), first), row, after, through, odd)),
        *final(low) == (if out { Some(row) } else { *old(low) }),
))]
pub(super) fn page_scan_step(
    low: &mut SlotHit, first: SlotHit, row: (u32, u32), after: Option<u32>, through: Option<u32>, odd: bool,
    position: (usize, usize, usize),
    pair: (SlotHit, SlotHit), backward: (SlotHit, SlotHit),
) -> bool {
    page_scan_pair(*low, first, row, pair, backward, odd)
        && page_reverse_step(low, first, row, after, through, odd, position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (rows.0 is Some && rows.1 is Some && rows.0->Some_0.0 == key
            && Some(rows.1->Some_0.0) == reverse_limit(*old(low), first) && key < rows.1->Some_0.0
            && rows.0->Some_0.1 % 2 == 1 && rows.1->Some_0.1 % 2 == 1
            && backward == (rows.1, rows.0)
            && valid_reverse_progress(position, (*old(low)) is Some)
            && valid_odd_descent(reverse_limit(*old(low), first), key, payload)),
        *final(low) == (if out { Some(key) } else { *old(low) }),
))]
pub(super) fn odd_scan_step(
    low: &mut Option<u32>, first: Option<u32>, key: u32, payload: Option<u32>,
    position: (usize, usize, usize),
    rows: (SlotHit, SlotHit), backward: (SlotHit, SlotHit),
) -> bool {
    odd_scan_pair(*low, first, key, rows, backward)
        && odd_reverse_step(low, first, key, payload, position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (adjacent_members(*old(low), first, key, pair) && cut < key
            && backward == (pair.1, pair.0)
            && valid_reverse_progress(position, (*old(low)) is Some)
            && valid_drain_descent(reverse_limit(*old(low), first), key, cut, remaining)),
        *final(low) == (if out { Some(key) } else { *old(low) }),
))]
pub(super) fn drain_scan_step(
    low: &mut Option<u32>, first: Option<u32>, key: u32, cut: u32, remaining: bool,
    position: (usize, usize, usize),
    pair: (Option<u32>, Option<u32>), backward: (Option<u32>, Option<u32>),
) -> bool {
    drain_scan_pair(*low, first, key, pair, backward, cut)
        && drain_reverse_step(low, first, key, cut, remaining, position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (adjacent_members(*old(low), first, key, pair) && members == pair
            && backward == (pair.1, pair.0)
            && valid_reverse_progress(position, (*old(low)) is Some)
            && valid_transfer_descent(reverse_limit(*old(low), first), key, in_tree, in_set)),
        *final(low) == (if out { Some(key) } else { *old(low) }),
))]
pub(super) fn transfer_scan_step(
    low: &mut Option<u32>, first: Option<u32>, key: u32, in_tree: bool, in_set: bool,
    position: (usize, usize, usize),
    pair: (Option<u32>, Option<u32>), backward: (Option<u32>, Option<u32>),
    members: (Option<u32>, Option<u32>),
) -> bool {
    transfer_scan_pair(*low, first, key, pair, backward, members)
        && transfer_reverse_step(low, first, key, in_tree, in_set, position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (adjacent_rows(*old(low), first, row, pair) && branch == *old(low)
            && backward == (pair.1, pair.0)
            && valid_reverse_progress(position, (*old(low)) is Some)
            && valid_fork_descent(reverse_limit(*old(low), first), row, saved, taken)),
        *final(low) == (if out { Some(row) } else { *old(low) }),
))]
pub(super) fn fork_scan_step(
    low: &mut SlotHit, first: SlotHit, row: (u32, u32), saved: Option<u32>, taken: Option<u32>,
    position: (usize, usize, usize),
    pair: (SlotHit, SlotHit), backward: (SlotHit, SlotHit),
    branch: SlotHit,
) -> bool {
    fork_scan_pair(*low, first, row, pair, backward, branch)
        && fork_reverse_step(low, first, row, saved, taken, position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (adjacent_members(*old(low), first, key, pair)
            && (if removing { pair.1->Some_0 < edited } else { pair.1->Some_0 <= edited })
            && backward == (pair.1, pair.0)
            && valid_reverse_progress(position, (*old(low)) is Some)
            && valid_edit_descent(reverse_limit(*old(low), first), key, edited, saved, live)),
        *final(low) == (if out { Some(key) } else { *old(low) }),
))]
pub(super) fn edit_scan_step(
    low: &mut Option<u32>, first: Option<u32>, key: u32, edited: u32, saved: bool, live: bool,
    position: (usize, usize, usize),
    pair: (Option<u32>, Option<u32>), backward: (Option<u32>, Option<u32>),
    removing: bool,
) -> bool {
    edit_scan_pair(*low, first, key, pair, backward, edited, removing)
        && edit_reverse_step(low, first, key, edited, saved, live, position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (adjacent_rows(*old(low), first, row, pair) && first == Some((written, value)) && row.0 < written
            && backward == (pair.1, pair.0)
            && valid_reverse_progress(position, (*old(low)) is Some)
            && valid_write_descent(reverse_limit(*old(low), first), row, written, expected)),
        *final(low) == (if out { Some(row) } else { *old(low) }),
))]
pub(super) fn write_scan_step(
    low: &mut SlotHit, first: SlotHit, row: (u32, u32), written: u32, expected: Option<u32>,
    position: (usize, usize, usize),
    pair: (SlotHit, SlotHit), backward: (SlotHit, SlotHit),
    value: u32,
) -> bool {
    write_scan_pair(*low, first, row, pair, backward, (written, value))
        && write_reverse_step(low, first, row, written, expected, position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (adjacent_rows(*old(low), first, row, pair) && pair.1->Some_0.0 < removed
            && backward == (pair.1, pair.0)
            && valid_reverse_progress(position, (*old(low)) is Some)
            && valid_detached_descent(reverse_limit(*old(low), first), row, original, model)),
        *final(low) == (if out { Some(row) } else { *old(low) }),
))]
pub(super) fn detached_scan_step(
    low: &mut SlotHit, first: SlotHit, row: (u32, u32), original: Option<u32>, model: Option<u32>,
    position: (usize, usize, usize),
    pair: (SlotHit, SlotHit), backward: (SlotHit, SlotHit),
    removed: u32,
) -> bool {
    detached_scan_pair(*low, first, row, pair, backward, removed)
        && detached_reverse_step(low, first, row, original, model, position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (pair.0 == Some(time) && pair.1 == reverse_limit(*old(low), first)
            && pair.1 is Some && time < pair.1->Some_0 <= through
            && backward == (pair.1, pair.0)
            && valid_reverse_progress(position, (*old(low)) is Some)
            && valid_instant_descent(reverse_limit(*old(low), first), time, after, through)),
        *final(low) == (if out { Some(time) } else { *old(low) }),
))]
pub(super) fn instant_scan_step(
    low: &mut Option<i64>, first: Option<i64>, time: i64, after: Option<i64>, through: i64,
    position: (usize, usize, usize),
    pair: (Option<i64>, Option<i64>), backward: (Option<i64>, Option<i64>),
) -> bool {
    instant_scan_pair(*low, first, time, pair, backward, through)
        && instant_reverse_step(low, first, time, after, through, position)
}

// Half-open ranks in the joined pages after removing two lower maxima and one upper maximum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rank <= size,
    ensures out.0 == 0,
        out.1 == (if rank == size { if size > 2 { size - 2 } else { 0int } }
            else if rank > 0 { rank - 1 } else { 0int }),
))]
pub(super) fn prefix_lower_rest(size: usize, rank: usize) -> (usize, usize) {
    (0, suffix_length(prefix_inclusive_count(size, rank), 2))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rank <= size,
    ensures out.0 == (if rank < size { rank + 1 } else { size as int }),
        out.1 == (if rank + 1 < size { size - 1 } else { size as int }),
))]
pub(super) fn prefix_upper_rest(size: usize, rank: usize) -> (usize, usize) {
    let start = prefix_inclusive_count(size, rank);
    sparse_bounds(start, size, true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rest.0 < rest.1 { prefix_joined_hit(left, right, rest.0 as int) } else { None }),
))]
fn prefix_rest_first(left: SlotHits, right: SlotHits, rest: (usize, usize)) -> PrefixHit {
    if rest.0 < rest.1 { prefix_ranked(left, right, rest.0) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rest.0 < rest.1 { prefix_joined_hit(left, right, rest.1 - 1) } else { None }),
))]
fn prefix_rest_last(left: SlotHits, right: SlotHits, rest: (usize, usize)) -> PrefixHit {
    if rest.0 < rest.1 { prefix_ranked(left, right, rest.1 - 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rest.1 <= size && rest.0 + count == rest.1
        && hint.0 <= count && (hint.1 is Some ==> count <= hint.1->Some_0)),
))]
pub(super) fn prefix_rest_span(size: usize, rest: (usize, usize), count: usize, hint: (usize, Option<usize>)) -> bool {
    sparse_span(rest.0, rest.1, size, count) && sparse_hint(count, hint)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rest.0 < rest.1 {
        first == prefix_joined_hit(left, right, rest.0 as int) && last == prefix_joined_hit(left, right, rest.1 - 1)
    } else { first is None && last is None }),
))]
pub(super) fn prefix_rest_edges(
    left: SlotHits, right: SlotHits, rest: (usize, usize), first: PrefixHit, last: PrefixHit,
) -> bool {
    first == prefix_rest_first(left, right, rest) && last == prefix_rest_last(left, right, rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rest.0 >= rest.1 || rest.0 >= split { 0int }
        else if rest.1 <= split { rest.1 - rest.0 } else { split - rest.0 }),
))]
fn prefix_rest_left(split: usize, rest: (usize, usize)) -> usize {
    let end = if rest.1 < split { rest.1 } else { split };
    suffix_length(end, rest.0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if rest.1 <= rest.0 || rest.1 <= split { 0int }
        else if rest.0 >= split { rest.1 - rest.0 } else { rest.1 - split }),
))]
fn prefix_rest_right(split: usize, rest: (usize, usize)) -> usize {
    let start = if rest.0 > split { rest.0 } else { split };
    suffix_length(rest.1, start)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rest.0 + lower + upper == rest.1
        && lower == (if rest.0 >= split { 0int } else if rest.1 <= split { rest.1 - rest.0 } else { split - rest.0 })),
))]
pub(super) fn prefix_rest_counts(split: usize, rest: (usize, usize), lower: usize, upper: usize) -> bool {
    rest.0 <= rest.1 && lower == prefix_rest_left(split, rest) && upper == prefix_rest_right(split, rest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (draws.0 == first && draws.1 == (if count > 1 { last } else { None })),
))]
pub(super) fn prefix_rest_front(count: usize, first: PrefixHit, last: PrefixHit, draws: (PrefixHit, PrefixHit)) -> bool {
    draws == (first, if count >= 2 { last } else { None })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (draws.0 == last && draws.1 == (if count > 1 { first } else { None })),
))]
pub(super) fn prefix_rest_back(count: usize, first: PrefixHit, last: PrefixHit, draws: (PrefixHit, PrefixHit)) -> bool {
    draws == (last, if count >= 2 { first } else { None })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (front == back && front == (if count > 2 { count - 2 } else { 0int })),
))]
pub(super) fn prefix_rest_middle(count: usize, front: usize, back: usize) -> bool {
    front == suffix_length(count, 2) && back == front
}

// A draw must leave both the ranked interval and the iterator hints consistent with the residual slots.
#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn covers_count(hint: (usize, Option<usize>), n: int) -> bool {
        hint.0 <= n && (hint.1 is Some ==> n <= hint.1->Some_0)
    }

    pub(super) open spec fn consumed_slot(rows: Slots, hit: SlotHit) -> Slots {
        match hit { Some((k, _)) => edited_prefix_slots(rows, k, None), None => rows }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bounds.1 <= size && bounds.0 + prefix_size(rest) == bounds.1
        && covers_count(hint, prefix_size(rest))),
))]
pub(super) fn sparse_cursor(
    size: usize, bounds: (usize, usize), rest: Slots, hint: (usize, Option<usize>),
) -> bool {
    sparse_remaining(bounds.0, bounds.1, size, rest) && sparse_hint(slot_count(rest), hint)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if (hit is Some) == (prefix_size(rows) > 0)
        && prefix_size(consumed_slot(rows, hit)) == (if prefix_size(rows) > 0 { prefix_size(rows) - 1 } else { 0int })
        && (hit is Some ==> slot_at_key(rows, hit->Some_0.0) == Some(hit->Some_0.1))
        { Some(consumed_slot(rows, hit)) } else { None }),
))]
pub(super) fn consume_sparse_row(rows: Slots, hit: SlotHit) -> Option<Slots> {
    let remaining = sparse_rest(rows, hit);
    if let Some((key, value)) = hit {
        if slot_value(rows, key) != Some(value) { return None; }
    }
    if sparse_step(slot_count(rows), slot_count(remaining), hit) { Some(remaining) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bounds.1 <= size && bounds.0 + prefix_size(rest) == bounds.1
        && covers_count(local, prefix_size(rest)) && covers_count(shared, prefix_size(rest))),
))]
pub(super) fn sparse_member_cursors(
    size: usize, bounds: (usize, usize), rest: Slots, local: (usize, Option<usize>), shared: (usize, Option<usize>),
) -> bool {
    sparse_remaining(bounds.0, bounds.1, size, rest) && sparse_member_hints(rest, local, shared)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ranked == hit && native == shared
        && native == (match hit { Some((key, _)) => Some(key), None => None })
        && (hit is Some ==> slot_at_key(rows, hit->Some_0.0) == Some(hit->Some_0.1))
        && (hit is None ==> prefix_size(rows) == 0)),
))]
pub(super) fn sparse_member_draw(
    rows: Slots, ranked: SlotHit, hit: SlotHit, native: Option<u32>, shared: Option<u32>,
) -> bool {
    sparse_member_matches(ranked, hit, native, shared) && match hit {
        Some((k, v)) => slot_value(rows, k) == Some(v),
        None => slot_count(rows) == 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (turn < size && covers_count(left, size - turn - 1) && covers_count(right, size - turn - 1)),
))]
pub(super) fn mixed_draw_hints(
    size: usize, turn: usize, left: (usize, Option<usize>), right: (usize, Option<usize>),
) -> bool {
    turn < size && walk_hints(size, turn + 1, left, right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (front is None && back is None && covers_count(hint, 0)),
))]
pub(super) fn mixed_done<T>(front: Option<T>, back: Option<T>, hint: (usize, Option<usize>)) -> bool {
    walk_exhausted(front, back) && sparse_hint(0, hint)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires turn < front@.len(),
    ensures out == ({
        let low = (turn / 2) as int;
        let high = front@.len() - 1 - low;
        item == Some(front@[if turn % 2 == 0 { low } else { high }])
            && opposite == Some(front@[if turn % 2 == 0 { high } else { low }])
    }),
))]
pub(super) fn mixed_map_pair(
    front: &[(u32, u32)], turn: usize, item: SlotHit, opposite: SlotHit,
) -> bool {
    map_turn(front, turn, item) && mirror_map_turn(front, turn, opposite)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires turn < front@.len(),
    ensures out == ({
        let low = (turn / 2) as int;
        let high = front@.len() - 1 - low;
        item == Some(front@[if turn % 2 == 0 { low } else { high }])
            && opposite == Some(front@[if turn % 2 == 0 { high } else { low }])
    }),
))]
pub(super) fn mixed_set_pair(
    front: &[u32], turn: usize, item: Option<u32>, opposite: Option<u32>,
) -> bool {
    set_turn(front, turn, item) && mirror_set_turn(front, turn, opposite)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match slot_at_key(rows, key) { Some(v) => Some((key, v)), None => None }),
))]
pub(super) fn ordered_seed(rows: Slots, key: u32) -> SlotHit {
    replacement(key, slot_value(rows, key))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == persistent && observed.0 == slot_at_key(rows, src)
        && observed.1 == (if src == dst || observed.0 is None { None } else { slot_at_key(rows, dst) })),
))]
pub(super) fn ordered_transfer(
    rows: Slots, src: u32, dst: u32, observed: (Option<u32>, Option<u32>), persistent: (Option<u32>, Option<u32>),
) -> bool {
    observed == persistent && transfer_result(src == dst, slot_value(rows, src), slot_value(rows, dst), observed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if slot_at_key(rows, guard) == expected { Some((key, value)) } else { None }),
))]
pub(super) fn ordered_guard(
    rows: Slots, guard: u32, expected: Option<u32>, key: u32, value: Option<u32>,
) -> Option<(u32, Option<u32>)> {
    if guard_matches(rows, guard, expected) { Some((key, value)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reply == (if allow { Some((prior, indexed(prior) != indexed(value))) } else { None })
        && displaced == (if allow { Some(prior) } else { None })
        && changed == (allow && (indexed(prior) != indexed(value)))),
))]
pub(super) fn ordered_guard_reply(
    prior: Option<u32>, value: Option<u32>, allow: bool, reply: EditReceipt,
    displaced: Option<Option<u32>>, changed: bool,
) -> bool {
    guarded_reply(prior, value, allow, reply) && changed == guarded_change(prior, value, allow)
        && displaced == if allow { Some(prior) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if receipt is Some && old(map).held(key) == installed {
            Some((installed, old(set).has(key) != indexed(receipt->Some_0.0)))
        } else { None }),
        forall|k: u32| #[trigger] final(map).held(k) ==
            (if receipt is Some && old(map).held(key) == installed && k == key {
                receipt->Some_0.0
            } else { old(map).held(k) }),
        forall|k: u32| #[trigger] final(set).has(k) ==
            (if receipt is Some && old(map).held(key) == installed && k == key {
                indexed(receipt->Some_0.0)
            } else { old(set).has(k) }),
))]
pub(super) fn undo_guarded_edit<M: Rows<u32, u32>, S: Members<u32>>(
    map: &mut M, set: &mut S, key: u32, installed: Option<u32>, receipt: EditReceipt,
) -> EditReceipt {
    match receipt {
        Some((prior, _)) => guarded_edit(map, set, key, installed, key, prior),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if receipt is Some && current == installed { Some(receipt->Some_0.0) } else { None }),
))]
pub(super) fn ordered_undo(current: Option<u32>, installed: Option<u32>, receipt: EditReceipt) -> Option<Option<u32>> {
    match receipt {
        Some((prior, _)) if current == installed => Some(prior),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if accepted && current == installed { original }
        else { edited_prefix_slots(original, key, current) }),
))]
pub(super) fn undo_slots(
    original: Slots, key: u32, accepted: bool, installed: Option<u32>, current: Option<u32>,
) -> Slots {
    if accepted && installed == current { original } else { slot_edit(original, key, current) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first == (if accepted && current == installed {
            Some((current, indexed(current) != indexed(prior)))
        } else { None })
        && again == (if accepted && current == installed && prior == installed {
            Some((installed, false))
        } else { None })),
))]
pub(super) fn undo_replies(
    prior: Option<u32>, installed: Option<u32>, current: Option<u32>, accepted: bool,
    first: EditReceipt, again: EditReceipt,
) -> bool {
    let applied = accepted && current == installed;
    guarded_reply(current, prior, applied, first) && replay_reply(installed, applied && prior == installed, again)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (displaced == (match reply { Some((value, _)) => Some(value), None => None })
        && changed == (reply is Some && reply->Some_0.1)),
))]
pub(super) fn undo_displacement(reply: EditReceipt, displaced: Option<Option<u32>>, changed: bool) -> bool {
    match reply {
        Some((old, delta)) => displaced == Some(old) && changed == delta,
        None => displaced.is_none() && !changed,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ordered.held(probe) == slot_at_key(rows, probe) && shared.held(probe) == ordered.held(probe)),
))]
pub(super) fn undo_map_probe<A: Tables<u32, u32>, B: Tables<u32, u32>>(
    rows: Slots, probe: u32, ordered: &A, shared: &B,
) -> bool {
    let expected = slot_value(rows, probe);
    read_value(ordered, probe) == expected && read_value(shared, probe) == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (local.has(probe) == indexed(slot_at_key(rows, probe)) && persistent == local.has(probe)
        && payload == (if persistent { slot_at_key(rows, probe) } else { None })),
))]
pub(super) fn undo_member_probe<S: super::Asked<u32>>(
    rows: Slots, probe: u32, local: &S, persistent: bool, payload: Option<u32>,
) -> bool {
    let expected = odd_payload(slot_value(rows, probe));
    local.holds(&probe) == expected.is_some() && persistent == expected.is_some() && payload == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (sizes.0 == prefix_size(rows) && sizes.1 == sizes.0
        && (ordered.held(0), ordered.held(1), ordered.held(u32::MAX)) == rows
        && (shared.held(0), shared.held(1), shared.held(u32::MAX)) == rows),
))]
pub(super) fn undo_map_extent<A: Tables<u32, u32>, B: Tables<u32, u32>>(
    rows: Slots, ordered: &A, shared: &B, sizes: (usize, usize),
) -> bool {
    slot_map_state(ordered, rows, sizes.0) && slot_map_state(shared, rows, sizes.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (sizes.0 == (if indexed(rows.0) { 1int } else { 0int })
            + (if indexed(rows.1) { 1int } else { 0int }) + (if indexed(rows.2) { 1int } else { 0int })
        && sizes.1 == sizes.0
        && ((forall|k: u32| !#[trigger] local.has(k)) == (sizes.0 == 0))
        && ((forall|k: u32| !#[trigger] shared.has(k)) == (sizes.0 == 0))),
))]
pub(super) fn undo_group_extent<A: EmptyGroup<u32>, B: EmptyGroup<u32>>(
    rows: Slots, local: &A, shared: &B, sizes: (usize, usize),
) -> bool {
    index_extent(local, shared, sizes, slot_count(odd_slots(rows)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found == prefix_candidate(rows, after, through, true)
        && local == (match found { Some((key, _)) => Some(key), None => None }) && shared == local),
))]
pub(super) fn undo_scan(
    rows: Slots, after: Option<u32>, through: Option<u32>, found: SlotHit, local: Option<u32>, shared: Option<u32>,
) -> bool {
    guarded_scan(indexed_first(rows, after, through), found, local) && shared == local
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (maps.0 + (if key <= cut && restored is Some { 1int } else { 0int })
            == maps.1 + (if key <= cut && prior is Some { 1int } else { 0int })
        && sets.0 + (if key <= cut && indexed(restored) { 1int } else { 0int })
            == sets.1 + (if key <= cut && indexed(prior) { 1int } else { 0int })),
))]
pub(super) fn undo_prefixes(
    key: u32, cut: u32, prior: Option<u32>, restored: Option<u32>, maps: (usize, usize), sets: (usize, usize),
) -> bool {
    edit_prefix(key, cut, prior, restored, maps) && index_prefix(key, cut, prior, restored, sets)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_map == (prior == restored) && same_set == (indexed(prior) == indexed(restored))),
))]
pub(super) fn undo_snapshot(prior: Option<u32>, restored: Option<u32>, same_map: bool, same_set: bool) -> bool {
    same_map == (prior == restored) && same_set == (odd_payload(prior).is_some() == odd_payload(restored).is_some())
}

// A record keeps the displaced payload and whether the edit flipped membership.
// The old index can disagree with the old payload, so undo needs both fields.
pub(super) type IndexEdit = (u32, Option<u32>);
pub(super) type IndexRecord = (Option<u32>, bool);

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (old(map).held(first.0), old(set).has(first.0) != indexed(first.1)),
        out.1.0 == (if second.0 == first.0 { first.1 } else { old(map).held(second.0) }),
        out.1.1 == ((if second.0 == first.0 { indexed(first.1) } else { old(set).has(second.0) }) != indexed(second.1)),
        forall|k: u32| #[trigger] final(map).held(k) == (if k == second.0 { second.1 }
            else if k == first.0 { first.1 } else { old(map).held(k) }),
        forall|k: u32| #[trigger] final(set).has(k) == (if k == second.0 { indexed(second.1) }
            else if k == first.0 { indexed(first.1) } else { old(set).has(k) }),
))]
pub(super) fn paired_index_edits<M: Rows<u32, u32>, S: Members<u32>>(
    map: &mut M, set: &mut S, first: IndexEdit, second: IndexEdit,
) -> (IndexRecord, IndexRecord) {
    let a = indexed_edit(map, set, first.0, first.1);
    let b = indexed_edit(map, set, second.0, second.1);
    (a, b)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if changed { !indexed(installed) } else { indexed(installed) }),
))]
fn prior_member(installed: Option<u32>, changed: bool) -> bool {
    odd_payload(installed).is_some() != changed
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures only(*old(map), *final(map), edit.0, record.0),
        forall|k: u32| #[trigger] final(set).has(k) ==
            (if k == edit.0 { indexed(edit.1) != record.1 } else { old(set).has(k) }),
))]
fn revert_index_edit<M: Rows<u32, u32>, S: Members<u32>>(
    map: &mut M, set: &mut S, edit: IndexEdit, record: IndexRecord,
) {
    let _ = restore_value(map, edit.0, record.0);
    apply_membership(set, edit.0, !prior_member(edit.1, record.1));
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures forall|k: u32| #[trigger] final(map).held(k) == (if k == first.0 { records.0.0 }
            else if k == second.0 { records.1.0 } else { old(map).held(k) }),
        forall|k: u32| #[trigger] final(set).has(k) == (if k == first.0 { indexed(first.1) != records.0.1 }
            else if k == second.0 { indexed(second.1) != records.1.1 } else { old(set).has(k) }),
))]
pub(super) fn revert_index_pair<M: Rows<u32, u32>, S: Members<u32>>(
    map: &mut M, set: &mut S, first: IndexEdit, second: IndexEdit, records: (IndexRecord, IndexRecord),
) {
    revert_index_edit(map, set, second, records.1);
    revert_index_edit(map, set, first, records.0);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|k: u32| #[trigger] final(map).held(k) == old(map).held(k),
        forall|k: u32| #[trigger] final(set).has(k) == old(set).has(k),
        out.0 == (old(map).held(first.0), old(set).has(first.0) != indexed(first.1)),
        out.1 == (if first.0 == second.0 { (first.1, indexed(first.1) != indexed(second.1)) }
            else { (old(map).held(second.0), old(set).has(second.0) != indexed(second.1)) }),
))]
pub(super) fn index_pair_round_trip<M: Rows<u32, u32>, S: Members<u32>>(
    map: &mut M, set: &mut S, first: IndexEdit, second: IndexEdit,
) -> (IndexRecord, IndexRecord) {
    let records = paired_index_edits(map, set, first, second);
    revert_index_pair(map, set, first, second, records);
    records
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == edited_prefix_slots(edited_prefix_slots(rows, first.0, first.1), second.0, second.1),
        forall|k: u32| (k == 0 || k == 1 || k == u32::MAX) ==>
            #[trigger] slot_at_key(out, k) == (if k == second.0 { second.1 }
                else if k == first.0 { first.1 } else { slot_at_key(rows, k) }),
))]
pub(super) fn paired_slots(rows: Slots, first: IndexEdit, second: IndexEdit) -> Slots {
    let middle = slot_edit(rows, first.0, first.1);
    slot_edit(middle, second.0, second.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (records.0.0 == slot_at_key(rows, first.0)
        && records.1.0 == (if first.0 == second.0 { first.1 } else { slot_at_key(rows, second.0) })
        && records.0.1 == (members.0 != indexed(first.1))
        && records.1.1 == ((if first.0 == second.0 { indexed(first.1) } else { members.1 }) != indexed(second.1))),
))]
pub(super) fn pair_receipts(
    rows: Slots, members: (bool, bool), first: IndexEdit, second: IndexEdit, records: (IndexRecord, IndexRecord),
) -> bool {
    let prior = slot_value(rows, first.0);
    let next = value_after(second.0, first.0, slot_value(rows, second.0), first.1);
    let changes = paired_changes(members, (first.0, odd_payload(first.1).is_none()), (second.0, odd_payload(second.1).is_none()));
    records == ((prior, changes.0), (next, changes.1))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_map == (first.0 != second.0 || first.1 == second.1)
        && same_group == (first.0 != second.0 || indexed(first.1) == indexed(second.1))),
))]
pub(super) fn pair_order(first: IndexEdit, second: IndexEdit, same_map: bool, same_group: bool) -> bool {
    if first.0 == second.0 { undo_snapshot(first.1, second.1, same_map, same_group) }
    else { same_map && same_group }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tree == slot_at_key(rows, probe) && owned == tree && borrowed == tree
        && saved == slot_at_key(before, probe)),
))]
pub(super) fn pair_map_views(
    before: Slots, rows: Slots, probe: u32, tree: Option<u32>, owned: Option<u32>, borrowed: Option<u32>, saved: Option<u32>,
) -> bool {
    prefix_lookup(slot_value(rows, probe), tree, owned, borrowed) && saved == slot_value(before, probe)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (owned == indexed(slot_at_key(rows, probe)) && borrowed == owned && shared == owned
        && saved == indexed(slot_at_key(before, probe))),
))]
pub(super) fn pair_index_views(
    before: Slots, rows: Slots, probe: u32, owned: bool, borrowed: bool, shared: bool, saved: bool,
) -> bool {
    prefix_presence(odd_payload(slot_value(rows, probe)), owned, borrowed, shared)
        && saved == odd_payload(slot_value(before, probe)).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found == prefix_candidate(rows, after, through, true)
        && local == (match found { Some((k, _)) => Some(k), None => None })
        && shared == local && payload == (match found { Some((_, v)) => Some(v), None => None })),
))]
pub(super) fn pair_scan(
    rows: Slots, after: Option<u32>, through: Option<u32>, found: SlotHit,
    local: Option<u32>, shared: Option<u32>, payload: Option<u32>,
) -> bool {
    let expected = match found { Some((_, value)) => Some(value), None => None };
    undo_scan(rows, after, through, found, local, shared) && payload == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if first.0 == second.0 {
        records == ((second.1, indexed(first.1) != indexed(second.1)), (first.1, indexed(first.1) != indexed(second.1)))
    } else { records == ((first.1, false), (second.1, false)) }),
))]
pub(super) fn pair_replay(first: IndexEdit, second: IndexEdit, records: (IndexRecord, IndexRecord)) -> bool {
    if first.0 != second.0 { return records == ((first.1, false), (second.1, false)); }
    let flips = odd_payload(second.1).is_some() != odd_payload(first.1).is_some();
    records == ((second.1, flips), (first.1, flips))
}

// These checks take raw observations so they need no Tables, Members or EmptyGroup premises.
// A strictly ordered walk of the model's length cannot skip a row or repeat a key.
#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn map_image(model: Seq<(u32, u32)>, walk: Seq<(u32, u32)>) -> bool {
        walk.len() == model.len()
            && forall|i: int| 0 <= i < walk.len() ==> #[trigger] ordered_map_slot(walk, model, i)
    }

    pub(super) open spec fn set_image(model: Seq<u32>, walk: Seq<u32>) -> bool {
        walk.len() == model.len()
            && forall|i: int| 0 <= i < walk.len() ==> #[trigger] ordered_set_slot(walk, model, i)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == map_image(model@, walk@),
))]
fn matches_map_image(model: &[(u32, u32)], walk: &[(u32, u32)]) -> bool {
    walk.len() == model.len() && ordered_map_failure(walk, model).is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == set_image(model@, walk@),
))]
fn matches_set_image(model: &[u32], walk: &[u32]) -> bool {
    walk.len() == model.len() && ordered_set_failure(walk, model).is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures first_value(rows@, key, out.1),
        out.0 == (tree == out.1 && shared == out.1 && borrowed == out.1),
))]
pub(super) fn snapshot_reads(
    rows: &[(u32, u32)], key: u32, tree: Option<u32>, shared: Option<u32>, borrowed: Option<u32>,
) -> (bool, Option<u32>) {
    let expected = get(rows, key);
    (prefix_lookup(expected, tree, shared, borrowed), expected)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map_image(other_entries(before@, before@.len(), key).push((key, value)), live@)
        && saved@ == before@),
))]
pub(super) fn snapshot_write(
    before: &[(u32, u32)], key: u32, value: u32, live: &[(u32, u32)], saved: &[(u32, u32)],
) -> bool {
    let written = put(before, key, Some(value));
    matches_map_image(&written, live) && same_rows(before, saved)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures first_value(before@, key, out.1),
        out.0 == (taken == out.1 && map_image(other_entries(before@, before@.len(), key), live@)
            && saved@ == before@),
))]
pub(super) fn snapshot_take_rows(
    before: &[(u32, u32)], key: u32, taken: Option<u32>, live: &[(u32, u32)], saved: &[(u32, u32)],
) -> (bool, Option<u32>) {
    let prior = get(before, key);
    let kept = filter_entries(before, key);
    (taken == prior && matches_map_image(&kept, live) && same_rows(before, saved), prior)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left@ == right@),
))]
fn same_rows(left: &[(u32, u32)], right: &[(u32, u32)]) -> bool {
    if left.len() != right.len() { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= left@.len(), left@.len() == right@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] left@[i] == right@[i],
        decreases left@.len() - at,
    ))]
    while at < left.len() {
        if left[at] != right[at] { return false; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (owned == items@.contains(item) && borrowed == owned && shared == owned),
))]
pub(super) fn snapshot_holds(items: &[u32], item: u32, owned: bool, borrowed: bool, shared: bool) -> bool {
    let present = contains(items, item);
    owned == present && borrowed == present && shared == present
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (changed == !before@.contains(item)
        && set_image(other_items(before@, before@.len(), item).push(item), live@)
        && set_image(before@, saved@)),
))]
pub(super) fn snapshot_enter(before: &[u32], item: u32, changed: bool, live: &[u32], saved: &[u32]) -> bool {
    let mut entered = filter_items(before, item);
    entered.push(item);
    changed != contains(before, item) && matches_set_image(&entered, live) && matches_set_image(before, saved)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (changed == before@.contains(item)
        && set_image(other_items(before@, before@.len(), item), live@)
        && set_image(before@, saved@)),
))]
pub(super) fn snapshot_leave(before: &[u32], item: u32, changed: bool, live: &[u32], saved: &[u32]) -> bool {
    let remaining = filter_items(before, item);
    changed == contains(before, item) && matches_set_image(&remaining, live) && matches_set_image(before, saved)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (size == items@.len() && owned == (items@.len() == 0) && borrowed == owned),
))]
pub(super) fn snapshot_empty(items: &[u32], size: usize, owned: bool, borrowed: bool) -> bool {
    size == items.len() && owned == items.is_empty() && borrowed == items.is_empty()
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn visited_rows(
        rows: Seq<(u32, u32)>, n: nat, after: Option<u32>, through: Option<u32>, stop: SlotHit,
    ) -> Seq<(u32, u32)>
        recommends n <= rows.len(),
        decreases n,
    {
        if n == 0 { Seq::empty() } else {
            let prior = visited_rows(rows, (n - 1) as nat, after, through, stop);
            let row = rows[n - 1];
            if eligible(row, after, through, false) && (stop is Some ==> row.0 <= stop->Some_0.0) {
                prior.push(row)
            } else { prior }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == visited_rows(rows@, rows@.len(), after, through, stop),
))]
fn scan_visits(rows: &[(u32, u32)], after: Option<u32>, through: Option<u32>, stop: SlotHit) -> Vec<(u32, u32)> {
    let mut visits = Vec::new();
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= rows@.len(), visits@ == visited_rows(rows@, at as nat, after, through, stop),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let row = rows[at];
        let reached = match stop { Some((last, _)) => row.0 <= last, None => true };
        if reached && in_range(row.0, after, through) { visits.push(row); }
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal_with_fuel(visited_rows, 2);
            assert(visits@ == visited_rows(rows@, at as nat, after, through, stop));
        }
    }
    visits
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures minimum(rows@, rows@.len() as int, after, through, odd, out.1),
        out.0 == (found == out.1 && visits@ == visited_rows(rows@, rows@.len(), after, through, out.1)),
))]
pub(super) fn snapshot_scan(
    rows: &[(u32, u32)], after: Option<u32>, through: Option<u32>, odd: bool, found: SlotHit, visits: &[(u32, u32)],
) -> (bool, SlotHit) {
    let best = first(rows, after, through, odd);
    let expected = scan_visits(rows, after, through, best);
    (found == best && same_rows(&expected, visits), best)
}

// Observe adapter calls without taking the contracts of Tables, Members or EmptyGroup as premises.
// The three point reads and the exact size also rule out any unobserved fourth key.
pub(super) type MapSample = (Slots, usize);
pub(super) type GroupSample = ((bool, bool, bool), usize);
pub(super) type MemberSample = (bool, GroupSample, bool, GroupSample);

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn map_sample(rows: Slots, sample: MapSample) -> bool {
        sample.0 == rows && sample.1 == prefix_size(rows)
    }

    pub(super) open spec fn group_sample(rows: Slots, sample: GroupSample) -> bool {
        sample.0 == (rows.0 is Some, rows.1 is Some, rows.2 is Some) && sample.1 == prefix_size(rows)
    }

    pub(super) open spec fn member_sample(rows: Slots, item: u32, removing: bool, sample: MemberSample) -> bool {
        &&& sample.0 == (removing == (slot_at_key(rows, item) is Some))
        &&& group_sample(edited_prefix_slots(rows, item, if removing { None } else { Some(0u32) }), sample.1)
        &&& !sample.2
        &&& sample.3 == sample.1
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == map_sample(rows, sample),
))]
fn matches_map_sample(rows: Slots, sample: MapSample) -> bool {
    sample.0 == rows && sample.1 == slot_count(rows)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == group_sample(rows, sample),
))]
fn matches_group_sample(rows: Slots, sample: GroupSample) -> bool {
    sample.0 == slot_members(rows) && sample.1 == slot_count(rows)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(read, (key,)),
    ensures call_ensures(read, (key,), out.1),
        out.0 == (out.1.0 == slot_at_key(rows, key) && out.1.1 == prefix_size(rows)),
))]
pub(super) fn tree_get_call<F: FnOnce(u32) -> (Option<u32>, usize)>(rows: Slots, key: u32, read: F) -> (bool, (Option<u32>, usize)) {
    let (found, size) = read(key);
    (found == slot_value(rows, key) && size == slot_count(rows), (found, size))
}

type MapReads = (Option<u32>, Option<u32>, Option<u32>, Option<u32>);
type VersionReads = (Option<u32>, Option<u32>, Option<u32>);

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(read, (key,)),
    ensures call_ensures(read, (key,), out.1),
        out.0 == (out.1.0 == slot_at_key(rows, key) && out.1.1 == out.1.0 && out.1.2 == slot_at_key(saved, key)
            && out.1.3 == out.1.2),
))]
pub(super) fn shared_get_call<F: FnOnce(u32) -> MapReads>(
    rows: Slots, saved: Slots, key: u32, read: F,
) -> (bool, MapReads) {
    let hits = read(key);
    (hits.0 == slot_value(rows, key) && hits.1 == hits.0 && hits.2 == slot_value(saved, key) && hits.3 == hits.2, hits)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(scan, (after, through, odd)),
    ensures call_ensures(scan, (after, through, odd), out.1),
        out.0 == (out.1.0 == prefix_candidate(rows, after, through, odd)
            && out.1.1 == page_size(prefix_slots(rows, after,
                match out.1.0 { Some((key, _)) => Some(key), None => through }, false))),
))]
pub(super) fn first_where_call<F: FnOnce(Option<u32>, Option<u32>, bool) -> (SlotHit, usize)>(
    rows: Slots, after: Option<u32>, through: Option<u32>, odd: bool, scan: F,
) -> (bool, (SlotHit, usize)) {
    let (found, visits) = scan(after, through, odd);
    let (a, b, c) = eligible_slots(rows, after, through, odd);
    (found == first_slot(a, b, c) && visits == examined_rows(rows, after, through, found), (found, visits))
}

type MapVersions = (MapSample, (MapSample, MapSample), MapSample);

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key == 0 || key == 1 || key == u32::MAX, call_requires(write, (key, value)),
    ensures call_ensures(write, (key, value), out.1),
        out.0 == (map_sample(edited_prefix_slots(rows, key, Some(value)), out.1.0)
            && map_sample(saved, out.1.1.0) && out.1.1.1 == out.1.1.0
            && out.1.2 == out.1.0),
))]
pub(super) fn shared_set_call<F: FnOnce(u32, u32) -> MapVersions>(
    rows: Slots, saved: Slots, key: u32, value: u32, write: F,
) -> (bool, MapVersions) {
    let versions = write(key, value);
    let next = slot_edit(rows, key, Some(value));
    (matches_map_sample(next, versions.0) && matches_map_sample(saved, versions.1.0) && versions.1.1 == versions.1.0
        && versions.2 == versions.0, versions)
}

type Taken = (Option<u32>, MapSample, (MapSample, MapSample), Option<u32>, MapSample);

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(take, (key,)),
    ensures call_ensures(take, (key,), out.1),
        out.0 == (out.1.0 == slot_at_key(rows, key) && map_sample(edited_prefix_slots(rows, key, None), out.1.1)
            && map_sample(saved, out.1.2.0) && out.1.2.1 == out.1.2.0 && out.1.3 is None && out.1.4 == out.1.1),
))]
pub(super) fn shared_take_call<F: FnOnce(u32) -> Taken>(
    rows: Slots, saved: Slots, key: u32, take: F,
) -> (bool, Taken) {
    let taken = take(key);
    let next = slot_edit(rows, key, None);
    (taken.0 == slot_value(rows, key) && matches_map_sample(next, taken.1)
        && matches_map_sample(saved, taken.2.0) && taken.2.1 == taken.2.0
        && taken.3.is_none() && taken.4 == taken.1, taken)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(probe, (item,)),
    ensures call_ensures(probe, (item,), out.1),
        out.0 == (out.1.0 == (slot_at_key(rows, item) is Some) && out.1.1 == out.1.0
            && out.1.2 == prefix_size(rows)),
))]
pub(super) fn holds_call<F: FnOnce(u32) -> (bool, bool, usize)>(
    rows: Slots, item: u32, probe: F,
) -> (bool, (bool, bool, usize)) {
    let held = probe(item);
    (held.0 == slot_present(rows, item) && held.1 == held.0 && held.2 == slot_count(rows), held)
}

// The first call uses a borrowed name and the replay uses the owned name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires item == 0 || item == 1 || item == u32::MAX,
    ensures out == member_sample(rows, item, removing, sample),
))]
fn matches_member_sample(rows: Slots, item: u32, removing: bool, sample: MemberSample) -> bool {
    let (next, changed) = slot_member_plan(rows, item, removing);
    sample.0 == changed && matches_group_sample(next, sample.1) && !sample.2 && sample.3 == sample.1
}

type GroupVersions = (MemberSample, MemberSample, (GroupSample, GroupSample), (bool, bool));

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires item == 0 || item == 1 || item == u32::MAX, call_requires(enter, (item,)),
    ensures call_ensures(enter, (item,), out.1),
        out.0 == (member_sample(rows, item, false, out.1.0) && member_sample(rows, item, false, out.1.1)
            && group_sample(saved, out.1.2.0) && out.1.2.1 == out.1.2.0 && out.1.3 == (true, true)),
))]
pub(super) fn enter_call<F: FnOnce(u32) -> GroupVersions>(
    rows: Slots, saved: Slots, item: u32, enter: F,
) -> (bool, GroupVersions) {
    let entered = enter(item);
    (matches_member_sample(rows, item, false, entered.0) && matches_member_sample(rows, item, false, entered.1)
        && matches_group_sample(saved, entered.2.0) && entered.2.1 == entered.2.0 && entered.3 == (true, true), entered)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires item == 0 || item == 1 || item == u32::MAX, call_requires(leave, (item,)),
    ensures call_ensures(leave, (item,), out.1),
        out.0 == (member_sample(rows, item, true, out.1.0) && member_sample(rows, item, true, out.1.1)
            && group_sample(saved, out.1.2.0) && out.1.2.1 == out.1.2.0 && out.1.3 == (false, false)),
))]
pub(super) fn leave_call<F: FnOnce(u32) -> GroupVersions>(
    rows: Slots, saved: Slots, item: u32, leave: F,
) -> (bool, GroupVersions) {
    let left = leave(item);
    (matches_member_sample(rows, item, true, left.0) && matches_member_sample(rows, item, true, left.1)
        && matches_group_sample(saved, left.2.0) && left.2.1 == left.2.0 && left.3 == (false, false), left)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(create, ()),
    ensures call_ensures(create, (), out.1),
        out.0 == (out.1.0 == ((false, false, false), 0usize) && out.1.1 == out.1.0),
))]
pub(super) fn none_call<F: FnOnce() -> (GroupSample, GroupSample)>(create: F) -> (bool, (GroupSample, GroupSample)) {
    let (fresh, borrowed) = create();
    (matches_group_sample((None, None, None), fresh) && borrowed == fresh, (fresh, borrowed))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(inspect, ()),
    ensures call_ensures(inspect, (), out.1),
        out.0 == (out.1.0 == (prefix_size(rows) == 0) && out.1.1 == out.1.0 && out.1.2 == (prefix_size(saved) == 0)
            && out.1.3 == out.1.2),
))]
pub(super) fn is_none_call<F: FnOnce() -> (bool, bool, bool, bool)>(
    rows: Slots, saved: Slots, inspect: F,
) -> (bool, (bool, bool, bool, bool)) {
    let empty = inspect();
    (empty.0 == (slot_count(rows) == 0) && empty.1 == empty.0 && empty.2 == (slot_count(saved) == 0)
        && empty.3 == empty.2, empty)
}

// Replay a borrowed edit under the owned name, undo it temporarily, then repeat it.
// Report the first observation separately so a later repair cannot hide a missed edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(map).held(key), Some(value)),
        only(*old(map), *final(map), key, Some(value)),
))]
fn prefix_replay_write<M: Rows<PairKey, u32>>(
    map: &mut M, key: PairKey, value: u32,
) -> (Option<u32>, Option<u32>) {
    let prior = match map.get(&key) { Some(v) => Some(*v), None => None };
    map.set(key, value);
    let displaced = map.take(&key);
    map.set(key, value);
    (prior, displaced)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(map).held(key), Some(marker)),
        only(*old(map), *final(map), key, None::<u32>),
))]
fn prefix_replay_take<M: Rows<PairKey, u32>>(
    map: &mut M, key: PairKey, marker: u32,
) -> (Option<u32>, Option<u32>) {
    let prior = map.take(&key);
    map.set(key, marker);
    (prior, map.take(&key))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!old(set).has(key), true, true),
        forall|p: PairKey| #[trigger] final(set).has(p) == (p == key || old(set).has(p)),
))]
fn prefix_replay_enter<S: Members<PairKey>>(set: &mut S, key: PairKey) -> (bool, bool, bool) {
    let added = set.enter(key);
    let removed = set.leave(&key);
    (added, removed, set.enter(key))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(set).has(key), true, true),
        forall|p: PairKey| #[trigger] final(set).has(p) == (p != key && old(set).has(p)),
))]
fn prefix_replay_leave<S: Members<PairKey>>(set: &mut S, key: PairKey) -> (bool, bool, bool) {
    let removed = set.leave(&key);
    let added = set.enter(key);
    (removed, added, set.leave(&key))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (old(map).held(key) == made && old(local).has(key) == (made is Some)
            && old(shared).has(key) == (made is Some)),
        only(*old(map), *final(map), key, made),
        forall|p: PairKey| #[trigger] final(local).has(p) == (if p == key { made is Some } else { old(local).has(p) }),
        forall|p: PairKey| #[trigger] final(shared).has(p) == (if p == key { made is Some } else { old(shared).has(p) }),
))]
pub(super) fn prefix_replay<M: Rows<PairKey, u32>, A: Members<PairKey>, B: Members<PairKey>>(
    map: &mut M, local: &mut A, shared: &mut B, key: PairKey, made: Option<u32>,
) -> bool {
    let (reads, left, right, expected) = match made {
        Some(value) => (
            prefix_replay_write(map, key, value),
            prefix_replay_enter(local, key), prefix_replay_enter(shared, key), value,
        ),
        None => (
            prefix_replay_take(map, key, key.1),
            prefix_replay_leave(local, key), prefix_replay_leave(shared, key), key.1,
        ),
    };
    reads == (made, Some(expected)) && left == (false, true, true) && right == left
}

// Exercise both emptiness boundaries before using the group to seed a prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|p: PairKey| !#[trigger] out.0.has(p),
        out.1 == (true, true, false, true, true),
))]
pub(super) fn prefix_fresh_probe<S: EmptyGroup<PairKey> + Members<PairKey>>(
    key: PairKey,
) -> (S, (bool, bool, bool, bool, bool)) {
    let (mut set, empty) = new_group::<PairKey, S>();
    let added = set.enter(key);
    #[cfg(verus_keep_ghost)]
    proof! { assert(set.has(key)); }
    let occupied = set.is_none();
    let removed = set.leave(&key);
    #[cfg(verus_keep_ghost)]
    proof! { assert forall|p: PairKey| !#[trigger] set.has(p) by {} }
    let drained = set.is_none();
    (set, (empty, added, occupied, removed, drained))
}

// Compare the raw adapter answers to the independent two-prefix model.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live.0 == (prefix_size(rows.0) + prefix_size(rows.1) == 0)
        && live.1 == live.0 && live.2 == live.0 && live.3 == live.0
        && saved.0 == (prefix_size(before.0) + prefix_size(before.1) == 0) && saved.1 == saved.0),
))]
pub(super) fn prefix_empty_versions(
    before: PrefixRows, rows: PrefixRows, live: (bool, bool, bool, bool), saved: (bool, bool),
) -> bool {
    prefix_empty(rows, (live.0, live.1)) && prefix_empty(rows, (live.2, live.3)) && prefix_empty(before, saved)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed.0 == made && observed.1 == slot_at_key(selected_rows(before, peer.0), peer.1)
        && peer.0 != key.0 && peer.1 == key.1),
))]
pub(super) fn prefix_tree_probe(
    before: PrefixRows, key: PairKey, peer: PairKey, made: Option<u32>, observed: (Option<u32>, Option<u32>),
) -> bool {
    peer.0 != key.0 && peer.1 == key.1 && prefix_edit_matches(observed, made, prefix_value(before, peer))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live.0 == slot_at_key(selected_rows(rows, probe.0), probe.1)
        && live.1 == live.0 && live.2 == live.0
        && saved.0 == slot_at_key(selected_rows(before, probe.0), probe.1) && saved.1 == saved.0),
))]
pub(super) fn prefix_read_versions(
    before: PrefixRows, rows: PrefixRows, probe: PairKey, live: VersionReads, saved: (Option<u32>, Option<u32>),
) -> bool {
    prefix_lookup(prefix_value(rows, probe), live.0, live.1, live.2)
        && saved.0 == prefix_value(before, probe) && saved.1 == saved.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live.0 == (slot_at_key(selected_rows(rows, probe.0), probe.1) is Some)
        && live.1 == live.0 && live.2 == live.0
        && saved == (slot_at_key(selected_rows(before, probe.0), probe.1) is Some)),
))]
pub(super) fn prefix_member_versions(
    before: PrefixRows, rows: PrefixRows, probe: PairKey, live: (bool, bool, bool), saved: bool,
) -> bool {
    let expected = prefix_value(rows, probe);
    prefix_presence(expected, live.0, live.1, live.2)
        && prefix_fork_member(prefix_value(before, probe), expected, saved, live.2)
}

// A hit under tag zero stops the scan there. Otherwise all of tag zero and
// the inclusive prefix of tag one must be visited, even on a filtered miss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if first_tag {
        page_size(prefix_slots(rows.0, None, Some(suffix), false))
    } else {
        prefix_size(rows.0) + page_size(prefix_slots(rows.1, None, Some(suffix), false))
    }),
))]
fn prefix_visit_span(rows: PrefixRows, suffix: u32, first_tag: bool) -> usize {
    if first_tag {
        slot_hit_count(eligible_slots(rows.0, None, Some(suffix), false))
    } else {
        slot_count(rows.0) + slot_hit_count(eligible_slots(rows.1, None, Some(suffix), false))
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ({
        let a = slot_at_key(rows.0, suffix);
        let b = slot_at_key(rows.1, suffix);
        if a is Some && (!odd || a->Some_0 % 2 == 1) {
            found == Some(((0u32, suffix), a->Some_0))
                && visits == page_size(prefix_slots(rows.0, None, Some(suffix), false))
        } else {
            found == (if b is Some && (!odd || b->Some_0 % 2 == 1) { Some(((1u32, suffix), b->Some_0)) } else { None })
                && visits == prefix_size(rows.0) + page_size(prefix_slots(rows.1, None, Some(suffix), false))
        }
    }),
))]
pub(super) fn prefix_scan_result(rows: PrefixRows, suffix: u32, odd: bool, found: PrefixHit, visits: usize) -> bool {
    let best = prefix_suffix_expected(rows, suffix, odd);
    let first_tag = matches!(best, Some(((0, _), _)));
    found == best && visits == prefix_visit_span(rows, suffix, first_tag)
}

// A sparse draw consumes the endpoint selected by its direction, including its payload.
// A failed observation must not advance the model.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if ranked == drawn_endpoint(rows, back) && observed == ranked
        && (observed is Some && low is Some ==> low->Some_0.0 < observed->Some_0.0)
        && (observed is Some && high is Some ==> observed->Some_0.0 < high->Some_0.0)
        { Some((consumed_slot(rows, observed),
            if !back && observed is Some { observed } else { low },
            if back && observed is Some { observed } else { high })) }
        else { None }),
))]
pub(super) fn sparse_row_step(
    rows: Slots, ranked: SlotHit, observed: SlotHit, low: SlotHit, high: SlotHit, back: bool,
) -> Option<(Slots, SlotHit, SlotHit)> {
    if !sparse_row_matches(ranked, sparse_pick(rows, back), observed, low, high, back) { return None; }
    let Some(rest) = consume_sparse_row(rows, observed) else { return None };
    let (left, right) = sparse_edges(low, high, observed, back);
    Some((rest, left, right))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if ranked == drawn_endpoint(rows, back) && local == shared
        && local == (match ranked { Some((key, _)) => Some(key), None => None })
        { Some(consumed_slot(rows, ranked)) } else { None }),
))]
pub(super) fn sparse_member_step(
    rows: Slots, ranked: SlotHit, back: bool, local: Option<u32>, shared: Option<u32>,
) -> Option<Slots> {
    let hit = sparse_pick(rows, back);
    if sparse_member_draw(rows, ranked, hit, local, shared) { Some(sparse_rest(rows, hit)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (present.0 && present.1 && rank + 2 + remaining == size
        && covers_count(middle, remaining + 1) && covers_count(end, remaining as int)),
))]
pub(super) fn forward_pair_draws(
    size: usize, rank: usize, present: (bool, bool), middle: (usize, Option<usize>),
    end: (usize, Option<usize>), remaining: usize,
) -> bool {
    present.0 && present.1 && forward_pair_hints(size, rank, middle, end, remaining)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rank + 2 <= size && present.0 && present.1 && left == rank && prior == (rank > 0)
        && covers_count(middle, rank + 1) && covers_count(end, rank as int)),
))]
pub(super) fn reverse_pair_draws(
    size: usize, rank: usize, present: (bool, bool), middle: (usize, Option<usize>),
    end: (usize, Option<usize>), left: usize, prior: bool,
) -> bool {
    adjacent_draws(size, rank, present.0, present.1, end) && adjacent_prefix(rank, middle, left, prior)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (front.0 == first && back.0 == last
        && front.1 == (if count > 1 { last } else { None })
        && back.1 == (if count > 1 { first } else { None })
        && remaining.0 == remaining.1 && remaining.0 == (if count > 2 { count - 2 } else { 0int })),
))]
pub(super) fn prefix_double_draw(
    count: usize, first: PrefixHit, last: PrefixHit, front: (PrefixHit, PrefixHit), back: (PrefixHit, PrefixHit),
    remaining: (usize, usize),
) -> bool {
    prefix_rest_front(count, first, last, front) && prefix_rest_back(count, first, last, back)
        && prefix_rest_middle(count, remaining.0, remaining.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (match hit {
        Some(_) => before == rank && rank + remaining + 1 == size,
        None => rank == size && before == 0 && remaining == 0,
    }),
        out.1 == (match hit { Some((key, _)) => Some(key), None => None }),
))]
pub(super) fn prefix_progress(
    size: usize, rank: usize, hit: PrefixHit, before: usize, remaining: usize,
) -> (bool, Option<PairKey>) {
    let (valid, next) = prefix_advance(size, rank, hit, remaining);
    (valid && prefix_residue(size, rank, before, remaining), next)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (turn < size && covers_count(before.0, size - turn) && covers_count(before.1, size - turn)
        && covers_count(after.0, size - turn - 1) && covers_count(after.1, size - turn - 1)),
))]
pub(super) fn mixed_cursor_step(
    size: usize, turn: usize, before: ((usize, Option<usize>), (usize, Option<usize>)),
    after: ((usize, Option<usize>), (usize, Option<usize>)),
) -> bool {
    walk_hints(size, turn, before.0, before.1) && mixed_draw_hints(size, turn, after.0, after.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ranks.1 + ranks.2 == size
        && (floor is Some) == (ranks.1 > 0) && (ceiling is Some) == (ranks.0 < size)
        && (match hit {
            Some(row) => row.0 == key && ranks.1 == ranks.0 + 1 && floor == hit && ceiling == hit,
            None => ranks.0 == ranks.1 && (floor is Some ==> floor->Some_0.0 < key)
                && (ceiling is Some ==> key < ceiling->Some_0.0),
        })),
))]
pub(super) fn ranked_neighbors(
    key: u32, size: usize, ranks: (usize, usize, usize), hit: SlotHit, floor: SlotHit, ceiling: SlotHit,
) -> bool {
    let (lower, through, above) = ranks;
    probe_span(key, size, lower, through, hit) && probe_partition(size, lower, through, above)
        && probe_neighbors(key, floor, ceiling, hit)
        && floor.is_some() == (through > 0) && ceiling.is_some() == (lower < size)
}

// Count every examined payload through the first odd row, or the whole window on a miss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == page_size(prefix_slots(rows, after, match hit {
        Some((key, _)) => Some(key), None => through,
    }, false)),
))]
fn examined_rows(rows: Slots, after: Option<u32>, through: Option<u32>, hit: SlotHit) -> usize {
    let end = match hit { Some((key, _)) => Some(key), None => through };
    slot_hit_count(eligible_slots(rows, after, end, false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found == prefix_candidate(rows, cuts.0, cuts.1, true)
        && keys.0 == (match found { Some((key, _)) => Some(key), None => None })
        && keys.1 == keys.0 && payload == (match found { Some((_, v)) => Some(v), None => None })
        && visits == page_size(prefix_slots(rows, cuts.0,
            match found { Some((key, _)) => Some(key), None => cuts.1 }, false))),
))]
pub(super) fn index_scan_observation(
    rows: Slots, cuts: (Option<u32>, Option<u32>), found: SlotHit, keys: (Option<u32>, Option<u32>),
    payload: Option<u32>, visits: usize,
) -> bool {
    pair_scan(rows, cuts.0, cuts.1, found, keys.0, keys.1, payload)
        && visits == examined_rows(rows, cuts.0, cuts.1, found)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (maps.0 == slot_at_key(rows, key) && maps.1 == maps.0 && maps.2 == maps.0
        && maps.3 == slot_at_key(before, key) && members.0 == indexed(maps.0)
        && members.1 == members.0 && members.2 == members.0 && members.3 == indexed(maps.3)),
))]
pub(super) fn paired_views(
    before: Slots, rows: Slots, key: u32, maps: (Option<u32>, Option<u32>, Option<u32>, Option<u32>),
    members: (bool, bool, bool, bool),
) -> bool {
    pair_map_views(before, rows, key, maps.0, maps.1, maps.2, maps.3)
        && pair_index_views(before, rows, key, members.0, members.1, members.2, members.3)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (record == ordered && record.1 == (indexed(record.0) != indexed(value))
        && read == value && member == indexed(value)),
))]
pub(super) fn paired_write(
    value: Option<u32>, record: IndexRecord, ordered: IndexRecord, read: Option<u32>, member: bool,
) -> bool {
    indexed_result(ordered.0, value, record, ordered.1) && read == value && member == odd_payload(value).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (flipped && current.0 != original.0
        && current.1 == (if first == second { !original.1 } else { original.1 })),
))]
pub(super) fn disturbed_index(
    first: u32, second: u32, original: (bool, bool), flipped: bool, current: (bool, bool),
) -> bool {
    flipped && current.0 != original.0 && (current.1 != original.1) == (first == second)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (map_equal && set_equal && restored == prior && membership == members),
))]
pub(super) fn pair_restored(
    prior: (Option<u32>, Option<u32>), members: (bool, bool), restored: (Option<u32>, Option<u32>),
    membership: (bool, bool), map_equal: bool, set_equal: bool,
) -> bool {
    map_equal && set_equal && (restored, membership) == (prior, members)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (maps.0 + (if key <= cut && slot_at_key(rows, key) is Some { 1int } else { 0int })
            == maps.1 + (if key <= cut && prior is Some { 1int } else { 0int })
        && sets.0 + (if key <= cut && indexed(slot_at_key(rows, key)) { 1int } else { 0int })
            == sets.1 + (if key <= cut && indexed(prior) { 1int } else { 0int })
        && maps.1 == page_size(prefix_slots(rows, None, Some(cut), false))
        && sets.1 == page_size(prefix_slots(rows, None, Some(cut), true))),
))]
pub(super) fn restored_prefixes(
    rows: Slots, key: u32, cut: u32, prior: Option<u32>, maps: (usize, usize), sets: (usize, usize),
) -> bool {
    undo_prefixes(key, cut, prior, slot_value(rows, key), maps, sets)
        && maps.1 == slot_hit_count(eligible_slots(rows, None, Some(cut), false))
        && sets.1 == slot_hit_count(eligible_slots(rows, None, Some(cut), true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (read == (if accepted && current == installed { prior } else { current })
        && same.0 == (current == read) && same.1 == (indexed(current) == indexed(read))),
))]
pub(super) fn undo_effect(
    prior: Option<u32>, installed: Option<u32>, current: Option<u32>, accepted: bool,
    read: Option<u32>, same: (bool, bool),
) -> bool {
    let restored = if accepted && current == installed { prior } else { current };
    read == restored && undo_snapshot(current, restored, same.0, same.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (replies.0 == (if accepted && current == installed {
            Some((current, indexed(current) != indexed(prior)))
        } else { None })
        && replies.1 == (if accepted && current == installed && prior == installed {
            Some((installed, false))
        } else { None }) && same.0 && same.1),
))]
pub(super) fn undo_replay_effect(
    prior: Option<u32>, installed: Option<u32>, current: Option<u32>, accepted: bool,
    replies: (EditReceipt, EditReceipt), same: (bool, bool),
) -> bool {
    undo_replies(prior, installed, current, accepted, replies.0, replies.1) && same.0 && same.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reply == (if allow && (guard.0 != edit.0 || guard.1 == edit.1) {
            Some((edit.1, false))
        } else { None }) && same.0 && same.1),
))]
pub(super) fn guarded_replay_effect(
    guard: IndexEdit, edit: IndexEdit, allow: bool, reply: EditReceipt, same: (bool, bool),
) -> bool {
    let replay = guard_replay(guard.0, edit.0, guard.1, edit.1, allow);
    replay_reply(edit.1, replay, reply) && same.0 && same.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (after.0 + (if allow && prior is Some { 1int } else { 0int })
            == before.0 + (if allow && value is Some { 1int } else { 0int })
        && after.1 + (if allow && indexed(prior) { 1int } else { 0int })
            == before.1 + (if allow && indexed(value) { 1int } else { 0int })
        && before.1 <= before.0 && after.1 <= after.0),
))]
pub(super) fn guarded_extents(
    before: (usize, usize), after: (usize, usize), prior: Option<u32>, value: Option<u32>, allow: bool,
) -> bool {
    before.1 <= before.0 && after.1 <= after.0
        && guarded_size(before.0, after.0, prior, value, allow)
        && guarded_index_size(before.1, after.1, prior, value, allow)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 60, probe <= 11,
    ensures out == (saved == present_before(step, probe) && live == present_before((step + 1) as u32, probe)
        && live == (if probe == (step * 5) % 11 { step % 3 != 0 } else { saved })),
))]
pub(super) fn set_snapshot_probe(step: u32, probe: u32, saved: bool, live: bool) -> bool {
    let item = set_item(step);
    set_fork_probe(step, probe, saved, live) && set_frame(item, probe, saved, live)
        && (probe != item || live != set_removal(step))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (aliases == originals && !unknown.0 && !unknown.1 && !siblings.1
        && size == (if aliases.0 { 1int } else { 0int }) + (if aliases.1 { 1int } else { 0int })
            + (if siblings.0 { 1int } else { 0int })),
))]
pub(super) fn borrowed_tag_extent(
    size: usize, aliases: (bool, bool), originals: (bool, bool), siblings: (bool, bool), unknown: (bool, bool),
) -> bool {
    borrowed_tag_row(originals.0, aliases.0, siblings.0, size)
        && borrowed_tag_row(originals.1, aliases.1, siblings.1, size)
        && borrowed_tag_column(aliases.0, aliases.1, unknown.0, size)
        && borrowed_tag_column(siblings.0, siblings.1, unknown.1, size)
        && tagged_members(size, aliases, originals, siblings.0, unknown.0, siblings.1)
}

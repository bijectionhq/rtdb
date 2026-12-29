//! Independent list oracle and workload schedules for the keyed collection tests.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if entry.0 == key { Some(entry.1) } else { None }),
))]
pub(super) fn lookup(entry: (u32, u32), key: u32) -> Option<u32> {
    if entry.0 == key { Some(entry.1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match value { Some(v) => Some((key, v)), None => None }),
))]
pub(super) fn replacement(key: u32, value: Option<u32>) -> Option<(u32, u32)> {
    match value { Some(v) => Some((key, v)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((after is Some ==> after->Some_0 < key)
        && (through is Some ==> key <= through->Some_0)),
))]
pub(super) fn in_range(key: u32, after: Option<u32>, through: Option<u32>) -> bool {
    let above = match after { Some(lo) => lo < key, None => true };
    let within = match through { Some(hi) => key <= hi, None => true };
    above && within
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!odd_only || value % 2 == 1),
))]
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
pub(super) fn retain_other(existing: u32, removed: u32) -> bool {
    existing != removed
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn eligible(entry: (u32, u32), after: Option<u32>, through: Option<u32>, odd: bool) -> bool {
        &&& (after is Some ==> after->Some_0 < entry.0)
        &&& (through is Some ==> entry.0 <= through->Some_0)
        &&& (!odd || entry.1 % 2 == 1)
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
pub(super) fn membership_changes(present: bool, removing: bool) -> bool {
    if removing { present } else { !present }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if probe == edited { written } else { previous }),
))]
pub(super) fn value_after(probe: u32, edited: u32, previous: Option<u32>, written: Option<u32>) -> Option<u32> {
    if probe == edited { written } else { previous }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((probe == edited && !removing) || (probe != edited && previous)),
))]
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

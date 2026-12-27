//! Which pools a reclamation visits next, which receipts of a page it judges, and when a sweep has nothing to do.
//!
//! `verification/verus/w17_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a sweep does at the next receipt of a page.
#[derive(Clone, Copy)]
pub(super) enum Visit {
    /// It was issued after the watermark, and so was each one behind it.
    Past,
    /// The page has deleted all that it may.
    Full,
    Judge,
}

/// How the walk over the pools of a cell stands after a batch.
#[derive(Clone, Copy)]
pub(super) struct Cycle {
    /// Whether the walk still owes a pool of this cycle another visit.
    pub(super) owes: bool,
    /// Whether another batch follows at once.
    pub(super) more: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn raises_watermark_rule(held: Option<i64>, through: i64) -> bool {
    held is None || (held matches Some(at) && at < through)
}

/// The letter is a decimal digit.
pub(super) open spec fn digit(letter: u8) -> bool { 48 <= letter <= 57 }

/// The microseconds before a claim is tried again: twice as many each time, up to the seventh.
pub(super) open spec fn pause_of(attempt: int) -> int {
    if attempt <= 0 { 100 }
    else if attempt == 1 { 200 }
    else if attempt == 2 { 400 }
    else if attempt == 3 { 800 }
    else if attempt == 4 { 1_600 }
    else if attempt == 5 { 3_200 }
    else { 6_400 }
}

}

/// How many of the `asked` rows one step takes. It is never more than `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= asked, out <= most, out == asked || out == most,
))]
pub(super) fn bounded(asked: usize, most: usize) -> usize { if asked < most { asked } else { most } }

/// Whether a step can do anything with a page of `rows` rows of which it may delete `deletes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> rows == 0 || deletes == 0))]
pub(super) fn has_room(rows: usize, deletes: usize) -> bool { rows > 0 && deletes > 0 }

/// Whether the first part of a receipt's name spells a time: twenty digits, by which the names have the order of the times.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> name@.len() == 20 && forall|i: int| 0 <= i < name@.len() ==> digit(#[trigger] name@[i]),
))]
pub(super) fn spells_time(name: &[u8]) -> bool {
    if name.len() != 20 { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= name@.len(),
            forall|i: int| 0 <= i < at ==> digit(#[trigger] name@[i]),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if name[at] < 48 || name[at] > 57 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!digit(name@[at as int])); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether the walk over the pools stands where a cycle begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !first_source || inside))]
pub(super) fn begins_cycle(first_source: bool, inside: bool) -> bool { first_source && !inside }

/// How many pools a batch still asks for, after `visited` of the three sources. `None` ends the batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> selected >= limit || visited >= 3,
        out is Some ==> out->0 + selected == limit,
))]
pub(super) fn still_asks(selected: usize, limit: usize, visited: usize) -> Option<usize> {
    if selected < limit && visited < 3 { Some(limit - selected) } else { None }
}

/// Whether a key of a listing names a pool of tenants. A longer key names something of a pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> empty || nested || control))]
pub(super) fn names_pool(empty: bool, nested: bool, control: bool) -> bool { !empty && !nested && !control }

/// How the walk stands after a batch that `wrapped` a cycle or did not. `owed` is what an earlier batch of the cycle reported.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.owes <==> !wrapped && owed,
        out.more <==> !wrapped || owed,
))]
pub(super) fn cycle_after(wrapped: bool, owed: bool) -> Cycle {
    Cycle { owes: !wrapped && owed, more: !wrapped || owed }
}

/// Whether the stored place of the walk is already the next one. A place that was never stored is the `initial` one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        stored is Some ==> out == stored->0,
        stored is None ==> out == initial,
))]
pub(super) fn is_stored(stored: Option<bool>, initial: bool) -> bool {
    match stored { Some(same) => same, None => initial }
}

/// How long a claim waits after its `attempt` lost, in microseconds. The last of `attempts` waits for nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> attempt + 1 >= attempts,
        out is Some ==> out->0 == pause_of(attempt as int),
))]
pub(super) fn pause_after(attempt: usize, attempts: usize) -> Option<u64> {
    if attempts == 0 || attempt >= attempts - 1 { return None; }
    Some(match attempt { 0 => 100, 1 => 200, 2 => 400, 3 => 800, 4 => 1_600, 5 => 3_200, _ => 6_400 })
}

/// Whether the stored sweep is still the one that a lease was given for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !tag || !write || !tenure))]
pub(super) fn holds_lease(tag: bool, write: bool, tenure: bool) -> bool { tag && write && tenure }

/// What a sweep does at a receipt that was issued at `issued`, after `deleted` others. The names have the order of the times.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Past <==> issued > watermark,
        out is Judge <==> issued <= watermark && deleted < most,
))]
pub(super) fn visit(issued: i64, watermark: i64, deleted: usize, most: usize) -> Visit {
    if issued > watermark { Visit::Past } else if deleted >= most { Visit::Full } else { Visit::Judge }
}

/// The time that the name of a receipt spells. A name has no sign, so a time before the epoch is spelled as zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 0, out >= stated, out == stated || out == 0,
))]
pub(super) fn spelled(stated: i64) -> i64 { if stated > 0 { stated } else { 0 } }

/// Whether the policy that a sweep needs is wider than the one that its row records. `covered` is `None` where it records none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> required && covered != Some(true)))]
pub(super) fn policy_widened(required: bool, covered: Option<bool>) -> bool {
    match covered {
        Some(covered) => required && !covered,
        None => required,
    }
}

/// Whether a pool can be left alone: it is swept to its watermark, under a policy that still holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> widened || !swept))]
pub(super) fn is_idle(widened: bool, swept: bool) -> bool { !widened && swept }

/// Publishing an equal watermark would needlessly require a live leadership check and a write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == raises_watermark_rule(held, through),
))]
pub(super) fn raises_watermark(held: Option<i64>, through: i64) -> bool {
    match held {
        None => true,
        Some(at) => at < through,
    }
}

/// A competing sweep can finish between the idle check and the claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> skip_if_idle && !has_work))]
pub(super) fn visit_claimed(skip_if_idle: bool, has_work: bool) -> bool {
    !skip_if_idle || has_work
}

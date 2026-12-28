//! Scalar steps of the pin register fold. The caller projects one real register member at a time.
#![allow(unexpected_cfgs)]

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use rtdb_storage_encoding::budget;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::budget;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: pin_charge = RTDB.Core.PinCharge.replayGrant
pub open spec fn replay_enrollment_spec(held: Option<u64>, asked: u64, generation: Option<u64>, started: bool, early: bool) -> Option<u64> {
    match held {
        Some(cursor) => if started && early && cursor == asked { generation } else { None },
        None => None,
    }
}

// lean-link: pin_charge = RTDB.Core.PinCharge.charged
pub open spec fn charged_spec(live: bool, placement: bool, releases: bool) -> bool {
    live && !(placement && releases)
}

// lean-link: pin_charge = RTDB.Core.PinCharge.countStep
pub open spec fn count_step_spec(count: usize, selected: bool, charged: bool) -> int {
    count as int + if selected && charged { 1int } else { 0int }
}

// lean-link: pin_charge = RTDB.Core.PinCharge.surviving
pub open spec fn surviving_spec(placements: usize, releases: usize) -> usize {
    if placements > releases { placements } else { releases }
}

// lean-link: pin_charge = RTDB.Core.PinCharge.defaultSlots
pub open spec fn default_slots_spec(durable: bool) -> usize {
    if durable { 192 } else { 64 }
}

pub open spec fn stands_until_spec(expires: i64, held: Option<i64>, fence: Option<i64>) -> i64 {
    let first = match held { Some(held) => if held < expires { held } else { expires }, None => expires };
    match fence { Some(fence) => if fence < first { fence } else { first }, None => first }
}

/// Whether a pin that ends at `end` still holds under the witness `lo`.
pub open spec fn stands_spec(end: i64, lo: Option<i64>) -> bool {
    lo matches Some(lo) ==> lo < end
}
}

/// Only a repeat of the enrolled cursor before its warning can reuse the original generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == replay_enrollment_spec(held, asked, generation, started, early),
    out is Some <==> (started && early && held == Some(asked) && generation is Some),
    out is Some ==> out == generation,
))]
pub fn replay_enrollment(held: Option<u64>, asked: u64, generation: Option<u64>, started: bool, early: bool) -> Option<u64> {
    let at = held?;
    if at != asked || !started || !early { return None; }
    generation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == default_slots_spec(durable)))]
pub const fn default_slots(durable: bool) -> usize {
    if durable { 192 } else { 64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == charged_spec(live, placement, releases)))]
pub fn charged(live: bool, placement: bool, releases: bool) -> bool {
    live && !(placement && releases)
}

/// Before processing a member, the count cannot exceed the number of preceding members.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count < usize::MAX,
    ensures out as int == count_step_spec(count, selected, charged),
))]
pub fn count_step(count: usize, selected: bool, charged: bool) -> usize {
    if selected && charged { count + 1 } else { count }
}

/// A single receipt decides every arming of the same request, including a batch of replacements.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == surviving_spec(placements, releases)))]
pub fn surviving(placements: usize, releases: usize) -> usize {
    if placements > releases { placements } else { releases }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (count as int + 1 <= limit as int)))]
pub fn admits(count: usize, limit: usize) -> bool {
    budget::count_admits_one(count, limit)
}

/// The first witness under which a replay may judge a placement otherwise than its writer did: the placement's own expiry,
/// the expiry of the live pin that it renews, or the earliest fence of an arming that its admission counts on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stands_until_spec(expires, held, fence)))]
pub fn stands_until(expires: i64, held: Option<i64>, fence: Option<i64>) -> i64 {
    let first = match held { Some(held) => if held < expires { held } else { expires }, None => expires };
    match fence { Some(fence) => if fence < first { fence } else { first }, None => first }
}

/// The earliest end that the witness admits, after the end `refused` that it did not. No instant lies after the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        refused < i64::MAX ==> refused < out,
        (witnessed matches Some(lo) ==> lo < i64::MAX) && refused < i64::MAX ==> stands_spec(out, witnessed),
        forall|end: i64| refused < end && #[trigger] stands_spec(end, witnessed) ==> out <= end,
))]
pub fn earliest_end(refused: i64, witnessed: Option<i64>) -> i64 {
    let passed = match witnessed { Some(lo) => if refused < lo { lo } else { refused }, None => refused };
    if passed < i64::MAX { passed + 1 } else { passed }
}

/// The slots of a class a new key can still take: zero when occupancy has reached or exceeded `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if used < limit { (limit - used) as usize } else { 0usize },
))]
pub const fn free_slots(limit: usize, used: usize) -> usize {
    if used < limit { limit - used } else { 0 }
}

/// Whether `count` entries fit within an inclusive capacity `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (count <= limit)))]
pub const fn fits_capacity(count: usize, limit: usize) -> bool {
    count <= limit
}

/// Whether an enrollment window starting at `now` still leaves positive time before its warning at `warn_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (now < warn_at)))]
pub const fn window_warns_after(now: i64, warn_at: i64) -> bool {
    now < warn_at
}

/// Whether a pin's requested expiry `expires` is not strictly after the pinned cut `time`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (expires <= time)))]
pub const fn window_early(expires: i64, time: i64) -> bool {
    expires <= time
}

/// Whether a pin arming is already past its request fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (has_arm && past)))]
pub const fn arm_fence_active(has_arm: bool, past: bool) -> bool {
    has_arm && past
}

/// Whether a held schema digest matches the required schema digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match held { Some(id) => id@ == expected@, None => false },
))]
pub fn schema_id_matches(held: Option<&[u8; 32]>, expected: &[u8; 32]) -> bool {
    match held {
        Some(id) => {
            let same = *id == *expected;
            #[cfg(verus_keep_ghost)]
            proof! {
                if id@ == expected@ { assert(*id =~= *expected); }
                if vstd::std_specs::cmp::PartialEqSpec::eq_spec(id, expected) { assert(id@ =~= expected@); }
            }
            same
        }
        None => false,
    }
}

/// Whether a cursor enrollment's witnessed clock bounds and notice leave positive progress time before warning.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bounds_valid && notice_ok && before_warn)))]
pub const fn enrollment_notice_valid(bounds_valid: bool, notice_ok: bool, before_warn: bool) -> bool {
    bounds_valid && notice_ok && before_warn
}

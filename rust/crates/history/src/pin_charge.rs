//! Scalar steps of the pin register fold. The caller projects one real register member at a time.
#![allow(unexpected_cfgs)]

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use rtdb_value::budget;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::budget;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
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

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == default_slots_spec(durable)))]
pub const fn default_slots(durable: bool) -> usize {
    if durable { 192 } else { 64 }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == charged_spec(live, placement, releases)))]
pub fn charged(live: bool, placement: bool, releases: bool) -> bool {
    live && !(placement && releases)
}

/// Before processing a member, the count cannot exceed the number of preceding members.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires count < usize::MAX,
    ensures out as int == count_step_spec(count, selected, charged),
))]
pub fn count_step(count: usize, selected: bool, charged: bool) -> usize {
    if selected && charged { count + 1 } else { count }
}

/// A single receipt decides every arming of the same request, including a batch of replacements.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == surviving_spec(placements, releases)))]
pub fn surviving(placements: usize, releases: usize) -> usize {
    if placements > releases { placements } else { releases }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == budget::count_admits_one_spec(count, limit)))]
pub fn admits(count: usize, limit: usize) -> bool {
    budget::count_admits_one(count, limit)
}

/// The first witness under which a replay may judge a placement otherwise than its writer did: the placement's own expiry,
/// the expiry of the live pin that it renews, or the earliest fence of an arming that its admission counts on.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == stands_until_spec(expires, held, fence)))]
pub fn stands_until(expires: i64, held: Option<i64>, fence: Option<i64>) -> i64 {
    let first = match held { Some(held) => if held < expires { held } else { expires }, None => expires };
    match fence { Some(fence) => if fence < first { fence } else { first }, None => first }
}

/// The earliest end that the witness admits, after the end `refused` that it did not. No instant lies after the last one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        refused < i64::MAX ==> refused < out,
        (witnessed matches Some(lo) ==> lo < i64::MAX) && refused < i64::MAX ==> stands_spec(out, witnessed),
        forall|end: i64| refused < end && #[trigger] stands_spec(end, witnessed) ==> out <= end,
))]
pub fn earliest_end(refused: i64, witnessed: Option<i64>) -> i64 {
    let passed = match witnessed { Some(lo) => if refused < lo { lo } else { refused }, None => refused };
    if passed < i64::MAX { passed + 1 } else { passed }
}

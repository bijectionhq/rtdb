//! The arithmetic of the writer's flow estimates.
//!
//! The estimates only shape the size of a group and the moment of a cut. The unpublished budget still admits every byte.
//! `verification/verus/flow_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn margin_of(budget: u64, per_write: u64) -> u64 {
    let write = if per_write < budget / 4 { per_write } else { budget / 4 };
    if write < budget / 8 { budget / 8 } else { write }
}

pub open spec fn capped(value: int) -> u64 {
    if value <= u64::MAX { value as u64 } else { u64::MAX }
}

/// `total / parts`, rounded up.
pub open spec fn ceiled(total: int, parts: int) -> int {
    if total % parts == 0 { total / parts } else { total / parts + 1 }
}

/// Whether a cut begins before the usual size: never without a free place, and always where every place is free.
pub open spec fn cuts_early(above: int, span: int, taken: u32, limit: u32) -> bool {
    taken == 0 || (taken < limit && above * limit >= span * taken)
}

proof fn product_fits(bytes: int, places: int)
    requires 0 <= bytes <= 0xffff_ffff_ffff_ffff, 0 <= places <= 0xffff_ffff,
    ensures 0 <= bytes * places <= 0xffff_ffff_ffff_ffff * 0xffff_ffff,
{
    assert(0 <= bytes * places <= 0xffff_ffff_ffff_ffff * 0xffff_ffff) by (nonlinear_arith)
        requires 0 <= bytes <= 0xffff_ffff_ffff_ffff, 0 <= places <= 0xffff_ffff;
}

} // verus!

/// The estimate after one more observation. It takes a rise at once and closes a quarter of a fall.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        observed <= out,
        observed >= previous ==> out == observed,
        observed < previous ==> out < previous,
        observed < previous ==> 4 * (previous - out) >= previous - observed,
        observed < previous ==> 4 * (previous - out) <= previous - observed + 3,
))]
pub(super) fn sampled(previous: u64, observed: u64) -> u64 {
    if observed >= previous { return observed; }
    let fall = previous - observed;
    let quarter = if fall % 4 == 0 { fall / 4 } else { fall / 4 + 1 };
    previous - quarter
}

/// The bytes that a new group may still take of `budget`, beside a margin for reads and for refreshes already accepted.
/// The margin holds one write of the usual size, and at least an eighth and at most a quarter of the budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if used <= budget - margin_of(budget, per_write) { budget - margin_of(budget, per_write) - used } else { 0 },
))]
pub(super) fn free_room(budget: u64, used: u64, per_write: u64) -> u64 {
    let eighth = budget / 8;
    let quarter = budget / 4;
    let write = if per_write < quarter { per_write } else { quarter };
    let margin = if write < eighth { eighth } else { write };
    let open = budget - margin;
    if used <= open { open - used } else { 0 }
}

/// How many writes a group of at most `slots` may hold in `room`. Before the first estimate a write counts as 64 KiB, and
/// a group holds one to 32 of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= slots,
        room == 0 ==> out == 0,
        room > 0 && per_write == 0 ==> out <= 32 && (slots > 0 ==> out > 0),
        room > 0 && per_write > 0 ==> out <= room / per_write && (out == slots || out == room / per_write),
))]
pub(super) fn group_window(room: u64, per_write: u64, slots: u64) -> u64 {
    if room == 0 { return 0; }
    let fits = if per_write > 0 {
        room / per_write
    } else {
        let guess = room / 65536;
        if guess < 1 { 1 } else if guess > 32 { 32 } else { guess }
    };
    if fits < slots { fits } else { slots }
}

/// The unpublished bytes at which a cut begins, where `arriving` more are expected while it publishes. It lies between half
/// of `normal`, so that one stalled store cannot force ever smaller files, and `normal`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= normal,
        normal <= 2 * out,
        arriving <= normal ==> out == normal,
        arriving > normal ==> out == normal - normal / 2 || out == normal - (arriving - normal),
))]
pub(super) fn cut_threshold(normal: u64, arriving: u64) -> u64 {
    if arriving <= normal { return normal; }
    let excess = arriving - normal;
    let half = normal / 2;
    if excess < half { normal - excess } else { normal - half }
}

/// The estimate of what one of `items` takes, after they took `total` together. Nothing observed changes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    total == 0 || items == 0 ==> out == previous,
    total > 0 && items > 0 ==> out >= capped(ceiled(total as int, items as int)),
    total > 0 && items > 0 && previous <= capped(ceiled(total as int, items as int)) ==> out == capped(ceiled(total as int, items as int)),
    total > 0 && items > 0 && previous > capped(ceiled(total as int, items as int)) ==> out < previous,
))]
pub(super) fn averaged(previous: u64, total: u128, items: u64) -> u64 {
    if total == 0 || items == 0 { return previous; }
    let each = total / items as u128;
    let each = if each >= u64::MAX as u128 { u64::MAX }
        else if total % items as u128 == 0 { each as u64 }
        else { each as u64 + 1 };
    sampled(previous, each)
}

/// The estimate of the bytes that arrive in a second, after `bytes` arrived in `nanos`. No time changes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    nanos == 0 ==> out == previous,
    nanos > 0 ==> out >= capped(bytes * 1_000_000_000 / (nanos as int)),
    nanos > 0 && previous <= capped(bytes * 1_000_000_000 / (nanos as int)) ==> out == capped(bytes * 1_000_000_000 / (nanos as int)),
))]
pub(super) fn rated(previous: u64, bytes: u64, nanos: u128) -> u64 {
    if nanos == 0 { return previous; }
    let rate = bytes as u128 * 1_000_000_000 / nanos;
    sampled(previous, if rate <= u64::MAX as u128 { rate as u64 } else { u64::MAX })
}

/// How many of a thing that takes `each` fit in `target`, and at least one. Without an estimate there is no limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= 1,
    each == 0 ==> out == u64::MAX,
    each > 0 && target / each >= 1 ==> out == target / each,
    each > 0 && target / each < 1 ==> out == 1,
))]
pub(super) fn how_many(target: u64, each: u64) -> u64 {
    if each == 0 { return u64::MAX; }
    let fit = target / each;
    if fit < 1 { 1 } else { fit }
}

/// The bytes that arrive in `nanos` at `per_second`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    per_second * nanos <= u128::MAX ==> out == capped(per_second * nanos / 1_000_000_000),
    per_second * nanos > u128::MAX ==> out == u64::MAX,
))]
pub(super) fn arriving(per_second: u64, nanos: u128) -> u64 {
    let bytes = (per_second as u128).saturating_mul(nanos) / 1_000_000_000;
    if bytes <= u64::MAX as u128 { bytes as u64 } else { u64::MAX }
}

/// Whether `above` of `span` bytes are at least the share that `taken` of `limit` places have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (above * limit >= span * taken)))]
fn reaches_share(above: u64, span: u64, taken: u32, limit: u32) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        product_fits(above as int, limit as int);
        product_fits(span as int, taken as int);
    }
    above as u128 * limit as u128 >= span as u128 * taken as u128
}

/// Whether `live` unpublished bytes start a cut. They always do at `normal`. From `early` on they do too, but later the fewer
/// of the `limit` places for new files are free. `debt` gives the places taken, and is asked only where it matters.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(debt, ()),
    ensures
        live >= normal ==> out,
        live < normal && (live < early || limit == 0) ==> !out,
        early <= live < normal && limit > 0 ==> exists|taken: u32| #[trigger] call_ensures(debt, (), taken)
            && out == cuts_early(live - early, normal - early, taken, limit),
))]
pub(super) fn cut_due<F: FnOnce() -> u32>(normal: u64, early: u64, live: u64, limit: u32, debt: F) -> bool {
    if live >= normal { return true; }
    if live < early || limit == 0 { return false; }
    let taken = debt();
    if taken == 0 { return true; }
    if taken >= limit { return false; }
    reaches_share(live - early, normal - early, taken, limit)
}

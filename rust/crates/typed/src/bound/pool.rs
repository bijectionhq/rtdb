//! The amounts that an escrowed bound moves between its parent and a block, and what every movement keeps.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// `room` is the maximum less what the blocks hold. The parent has it free, or owes it, and never both.
    pub open spec fn holds(room: int, free: u64, debt: u64) -> bool {
        &&& free == 0 || debt == 0
        &&& free - debt == room
    }

    pub open spec fn conserves(max: u64, blocks: u64, free: u64, debt: u64) -> bool {
        holds(max - blocks, free, debt)
    }
}

/// `blocks + free == max + debt`, and nothing is free while something is owed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> conserves(max, blocks, free, debt),
        !out ==> !conserves(max, blocks, free, debt) || blocks + free > u64::MAX,
))]
pub(super) fn conserved(max: u64, blocks: u64, free: u64, debt: u64) -> bool {
    if free != 0 && debt != 0 { return false; }
    match (blocks.checked_add(free), max.checked_add(debt)) {
        (Some(held), Some(owed)) => held == owed,
        _ => false,
    }
}

/// What is free and owed once `amount` is back in the parent: it pays the debt first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (free == 0 || debt == 0) && free - debt + amount <= u64::MAX ==> holds(free - debt + amount, out.0, out.1),
))]
pub(super) fn returned(free: u64, debt: u64, amount: u64) -> (u64, u64) {
    if amount <= debt { return (free, debt - amount); }
    let rest = amount - debt;
    (if free <= u64::MAX - rest { free + rest } else { u64::MAX }, 0)
}

/// What is free and owed once `amount` leaves the parent: free pays it first. None when the debt has no representation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(after) ==> (free == 0 || debt == 0 ==> holds(free - debt - amount, after.0, after.1)),
        out is None ==> debt + amount - free > u64::MAX,
))]
pub(super) fn taken(free: u64, debt: u64, amount: u64) -> Option<(u64, u64)> {
    if amount <= free { return Some((free - amount, debt)); }
    let debt = debt.checked_add(amount - free)?;
    Some((0, debt))
}

/// What is free and owed under the maximum `next`: a raise comes back to the parent, and a cut leaves it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|blocks: u64| #[trigger] conserves(max, blocks, free, debt) ==> conserves(next, blocks, out.0, out.1),
))]
pub(super) fn resized(max: u64, free: u64, debt: u64, next: u64) -> (u64, u64) {
    if next >= max { return returned(free, debt, next - max); }
    match taken(free, debt, max - next) {
        Some(after) => after,
        None => (0, u64::MAX),
    }
}

/// What a parent lends for a spend of `need`: half of what is free, and never less than the need. None when free cannot cover it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(amount) ==> need <= amount <= free && amount >= free / 2 && (amount == need || amount == free / 2),
        out is None ==> free < need,
))]
pub(super) fn lent(free: u64, need: u64) -> Option<u64> {
    if free < need { return None; }
    Some(if need < free / 2 { free / 2 } else { need })
}

/// How much a signed change moves, whichever way.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures delta < 0 ==> out == -delta, delta >= 0 ==> out == delta))]
pub(super) fn size(delta: i64) -> u64 {
    if delta >= 0 { delta as u64 } else { (-(delta + 1)) as u64 + 1 }
}

/// A block's spent amount and headroom after `back` returns. Only what was spent can return.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == if back <= spent { spent - back } else { 0 },
        spent + headroom <= u64::MAX ==> out.0 + out.1 == spent + headroom,
))]
pub(super) fn refunded(spent: u64, headroom: u64, back: u64) -> (u64, u64) {
    let back = if back <= spent { back } else { spent };
    (spent - back, if headroom <= u64::MAX - back { headroom + back } else { u64::MAX })
}

/// A block's spent amount and headroom after it spends `add` of the `live` part of its headroom, or what it lacks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(after) ==> add <= live && add <= headroom && after.1 == headroom - add
            && (spent + add <= u64::MAX ==> after.0 == spent + add),
        out matches Err(missing) ==> missing > 0 && (live <= headroom ==> missing == add - live),
))]
pub(super) fn charged(spent: u64, headroom: u64, live: u64, add: u64) -> Result<(u64, u64), u64> {
    let live = if live <= headroom { live } else { headroom };
    if add > live { return Err(add - live); }
    Ok((if spent <= u64::MAX - add { spent + add } else { u64::MAX }, headroom - add))
}

/// Whether a block that holds this has a row. A parent lists every row there is and lists no empty block. None when the parent
/// lists another amount than the block holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> spent + headroom != listed,
        out matches Some(row) ==> row == (listed != 0),
))]
pub(super) fn stored(spent: u64, headroom: u64, listed: u64) -> Option<bool> {
    match spent.checked_add(headroom) {
        Some(held) if held == listed => Some(held != 0),
        _ => None,
    }
}

/// Whether an account may be deleted: every block holds headroom alone, no owner has a credit, and no lease still counts on
/// the headroom. `blocks` is what the parent lists and `headroom` what the blocks that were read hold, so a block that was not
/// read keeps the account.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> !leased && !credited && blocks == headroom && conserves(max, blocks, free, debt),
        !out ==> leased || credited || blocks != headroom || !conserves(max, blocks, free, debt) || blocks + free > u64::MAX,
))]
pub(super) fn emptied(max: u64, blocks: u64, headroom: u64, free: u64, debt: u64, credited: bool, leased: bool) -> bool {
    !leased && !credited && blocks == headroom && conserved(max, blocks, free, debt)
}

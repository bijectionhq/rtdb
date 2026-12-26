//! Which counters of the register a row adds to.
//!
//! The commit that puts a row and the replay of that commit ask here. A restore takes a list of slots only if it ascends.
//! The Verus area `census_rows` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn ascending(slots: Seq<u8>) -> bool {
    forall|i: int, j: int| 0 <= i < j < slots.len() ==> (#[trigger] slots[i]) < (#[trigger] slots[j])
}

}

/// A binary id with no signed amount still names its counters.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if binary { Some(match value { Some(n) => n, None => 0i64 }) } else { None },
))]
pub(super) fn amount(binary: bool, value: Option<i64>) -> Option<i64> {
    if !binary { return None; }
    Some(match value { Some(n) => n, None => 0 })
}

/// Keep every named slot even at zero. A row outside the register contributes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        count <= 256,
        forall|slot: usize| slot < count ==> #[trigger] call_requires(names, (slot,)),
    ensures
        ascending(out.0@),
        value is None ==> out.0@.len() == 0,
        out.0@.len() == 0 ==> out.1 == 0,
        out.0@.len() > 0 ==> value == Some(out.1),
        forall|k: int| 0 <= k < out.0@.len() ==> (#[trigger] out.0@[k]) < count
            && call_ensures(names, (out.0@[k] as usize,), true),
        forall|slot: usize| value is Some && slot < count && !#[trigger] out.0@.contains(slot as u8)
            ==> call_ensures(names, (slot,), false),
))]
pub(super) fn contribution<Names: Fn(usize) -> bool>(value: Option<i64>, count: usize, names: Names) -> (Vec<u8>, i64) {
    let Some(n) = value else { return (Vec::new(), 0); };
    let matched = slots(count, names);
    let total = if matched.is_empty() { 0 } else { n };
    (matched, total)
}

/// The slots below `count` whose counter `names` the row, in ascending order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        count <= 256,
        forall|slot: usize| slot < count ==> #[trigger] call_requires(names, (slot,)),
    ensures
        ascending(out@),
        forall|k: int| 0 <= k < out@.len() ==> (#[trigger] out@[k]) < count && call_ensures(names, (out@[k] as usize,), true),
        forall|slot: usize| slot < count && !#[trigger] out@.contains(slot as u8) ==> call_ensures(names, (slot,), false),
))]
pub(super) fn slots<Names: Fn(usize) -> bool>(count: usize, names: Names) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::new();
    let mut slot: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            slot <= count, count <= 256,
            forall|slot: usize| slot < count ==> #[trigger] call_requires(names, (slot,)),
            ascending(out@),
            forall|k: int| 0 <= k < out@.len() ==> (#[trigger] out@[k]) < slot && call_ensures(names, (out@[k] as usize,), true),
            forall|before: usize| before < slot && !#[trigger] out@.contains(before as u8) ==> call_ensures(names, (before,), false),
        decreases count - slot,
    ))]
    while slot < count {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = out@; }
        if names(slot) {
            out.push(slot as u8);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(out@[held.len() as int] == slot as u8);
                assert((slot as u8) as usize == slot);
                assert forall|before: usize| before < slot + 1 && !#[trigger] out@.contains(before as u8)
                    implies call_ensures(names, (before,), false) by {
                    if before == slot { assert(out@.contains(slot as u8)); }
                    if held.contains(before as u8) {
                        let k = choose|k: int| 0 <= k < held.len() && held[k] == before as u8;
                        assert(out@[k] == before as u8);
                    }
                }
            }
        }
        slot += 1;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{amount, contribution, slots};

    #[test]
    fn a_zero_counter_keeps_its_slots_but_a_nonbinary_id_has_none() {
        assert_eq!(contribution(amount(true, None), 3, |i| i != 1), (vec![0, 2], 0));
        assert_eq!(contribution(amount(true, Some(i64::MIN)), 256, |i| i == 255), (vec![255], i64::MIN));
        assert_eq!(contribution(amount(true, Some(7)), 1, |_| false), (vec![], 0));
        assert_eq!(contribution(amount(false, Some(7)), 1, |_| true), (vec![], 0));
    }

    #[test]
    fn the_slots_of_a_row_ascend_and_leave_none_out() {
        assert_eq!(slots(6, |slot| slot % 2 == 1), [1, 3, 5]);
        assert!(slots(6, |_| false).is_empty() && slots(0, |_| true).is_empty());
        assert_eq!(slots(64, |slot| slot == 63), [63]);
    }
}

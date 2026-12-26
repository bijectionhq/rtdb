//! What a journaled clock record carries, and which of them a replay installs.
//!
//! `verification/verus/w25_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The decision that a control record states.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Control {
    Register,
    Firing,
    Collection,
    Clock,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The byte that names a control in its record.
pub(super) open spec fn code(control: Control) -> u8 {
    match control {
        Control::Register => 1,
        Control::Firing => 2,
        Control::Collection => 3,
        Control::Clock => 4,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == code(control)))]
pub(super) fn control_code(control: Control) -> u8 {
    match control {
        Control::Register => 1,
        Control::Firing => 2,
        Control::Collection => 3,
        Control::Clock => 4,
    }
}

/// The lower bound that a clock record installs. Nothing where it would not move the witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> advances,
    out matches Some(time) ==> time == offered,
))]
pub(super) fn clock_move(advances: bool, offered: i64) -> Option<i64> {
    if advances { Some(offered) } else { None }
}

/// Whether a clock record carries the register: only where the instant lapsed a hold or changed a fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !same_register))]
pub(super) fn carries_register(same_register: bool) -> bool {
    !same_register
}

/// Whether every receipt that a clock record retires is held. `held` has one answer for each.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> forall|i: int| 0 <= i < held@.len() ==> #[trigger] held@[i],
))]
pub(super) fn all_held(held: &[bool]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= held@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] held@[i],
        decreases held@.len() - at,
    ))]
    while at < held.len() {
        if !held[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!held@[at as int]); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether the register in a clock record was witnessed at the instant of that record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> witnessed == Some(time)))]
pub(super) fn register_of_clock(witnessed: Option<i64>, time: i64) -> bool {
    match witnessed {
        Some(at) => at == time,
        None => false,
    }
}

/// Whether deadlines of a database may still fire. A terminal one fires none and replays none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !terminal))]
pub(super) fn may_fire(terminal: bool) -> bool {
    !terminal
}

/// The cut at which a register is published. A stationary one has no position and is published nowhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> position is Some && time is Some,
    out matches Some(cut) ==> position == Some(cut.0) && time == Some(cut.1),
))]
pub(super) fn published_at<P, T>(position: Option<P>, time: Option<T>) -> Option<(P, T)> {
    match (position, time) {
        (Some(position), Some(time)) => Some((position, time)),
        _ => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_clock_record_only_moves_the_witness_on() {
        assert_eq!((clock_move(true, i64::MIN), clock_move(false, 5)), (Some(i64::MIN), None));
        assert!(all_held(&[]) && all_held(&[true, true]) && !all_held(&[true, false]));
        assert!(register_of_clock(Some(5), 5) && !register_of_clock(None, 5));
        assert_eq!((published_at(Some(1), Some(2)), published_at(Some(1), None::<u8>)), (Some((1, 2)), None));
    }
}

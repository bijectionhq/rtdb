//! Whether a held seat takes one more use.
//!
//! A seat held only to erase under a suspension refuses every other use as suspended. That answer comes before the ones that
//! say the seat is not held here, because a caller told so would look for the database elsewhere. The Verus area
//! `entry_step` proves the rule, and the link area of the same name binds it to Lean `RTDB.Writer.SuspensionKind.enter`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: entry_step
pub(crate) enum Entry {
    NotHeld,
    Suspended,
    Entered,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `erase_only` says that the held seat serves only erasure, `erasure` that the use is one, `handed_off` that the seat
/// passed to another node, and `serving` that it takes requests.
// lean-link: entry_step = RTDB.Writer.SuspensionKind.enter
pub(crate) open spec fn entry(erase_only: bool, erasure: bool, handed_off: bool, serving: bool) -> Entry {
    if erase_only && !erasure {
        Entry::Suspended
    } else if handed_off || !serving {
        Entry::NotHeld
    } else {
        Entry::Entered
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == entry(erase_only, erasure, handed_off, serving)))]
pub(crate) fn judge_entry(erase_only: bool, erasure: bool, handed_off: bool, serving: bool) -> Entry {
    if erase_only && !erasure { return Entry::Suspended; }
    if serving && !handed_off { Entry::Entered } else { Entry::NotHeld }
}

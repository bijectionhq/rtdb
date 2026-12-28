//! Admission for one slot or a charge of any size, in machine counts and fixed-width units.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: pin_charge = Logkeeper.Budget.slots
pub open spec fn count_admits_one_spec(held: usize, limit: usize) -> bool {
    held as int + 1 <= limit as int
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == count_admits_one_spec(held, limit)))]
pub fn count_admits_one(held: usize, limit: usize) -> bool { held < limit }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held + ask <= limit)))]
pub fn count_admits(held: usize, ask: usize, limit: usize) -> bool {
    ask <= limit && held <= limit - ask
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held + ask <= limit)))]
pub fn budget_admits(held: u64, ask: u64, limit: u64) -> bool {
    held <= limit && ask <= limit - held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held < limit)))]
pub fn slot_admits(held: u64, limit: u64) -> bool { held < limit }

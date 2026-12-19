//! The pin register's admission as the catalog's Budget shape (Logkeeper `Logkeeper.Budget`): a new key asks one
//! slot beside what its class, or its quota account, already holds.
//!
//! - One class is `Budget.slots limit`, and the class partition (`PinLimits`) is `Budget.classes`: beside a register
//!   whose every class fits, a class admits by its own count alone (`Budget.classes_admit_one`), so a full class never
//!   refuses for another (R45 `PinRegisterBudget`).
//! - A quota account is `Budget.slots quota`.
//! - What a class or an account holds is the count of its pins [`crate::history_pin::charged`] against the asking pin:
//!   every live pin but one the asking pin's own request hands over (G18). A count of live pins instead would refuse a
//!   handover into a full class, which `charged` admits and settlement brings back within the budget (`settle_pin`).
//!
//! [`slot_admits`] is the one admission decision: `history_pin::admit_new_pin` (each class) and `history_pin::fold_pin`
//! (each account) decide through it. Verus checks it against `slot_admits_spec`, the transliteration of
//! `(Budget.slots limit).admit held 1` (`verification/verus/pin_budget`); the RTDB Link area `pin_budget` proves that
//! spec equal to the Lean admission through `Budget.slots_admit_one`, and the class partition's through
//! `Budget.classes_admit_one`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `(Logkeeper.Budget.slots limit).admit held 1`: one slot beside `held` fits under `limit`.
pub open spec fn slot_admits_spec(held: u64, limit: u64) -> bool {
    held as int + 1 <= limit as int
}

}

/// Whether one more slot fits beside `held` charged slots under `limit` (`Budget.slots limit`, `admit held 1`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == slot_admits_spec(held, limit)))]
pub fn slot_admits(held: u64, limit: u64) -> bool {
    held < limit
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// `Budget.slots_admit_one`: one slot fits exactly while the held count is below the limit.
    #[test]
    fn one_slot_fits_exactly_below_the_limit() {
        assert!(slot_admits(0, 1));
        assert!(!slot_admits(1, 1));
        assert!(!slot_admits(0, 0));
        assert!(!slot_admits(u64::MAX, u64::MAX));
    }
}

//! The catalog's Budget shape (Logkeeper `Logkeeper.Budget`) as RTDB's one admission rule for every internal limit: a
//! holder asks a charge beside what is already held, and it is admitted exactly when the sum stays within the limit.
//!
//! The shared admission rule (`logkeeper_primitives`, Verus area `budget`: each function ensures the Lean
//! `(Budget.slots limit).admit held ask`, with `slots_admit_iff`, `slots_admit_one`, `admit_antitone` and
//! `quotas_compose` proved over it) is named here as `rtdb_domain::lapse` names the WitnessedTime rules, so every RTDB crate
//! reaches it through its foundation dependency. There is no RTDB copy.
//!
//! - A count or a byte total under a limit is `Budget.slots limit`: [`budget_admits`] decides `admit held ask`,
//!   [`slot_admits`] the one-slot case, and [`count_admits`] and [`count_admits_one`] the same over `usize` counts.
//! - A class partition (the pin register's `PinLimits`) is `Budget.classes`: beside a register whose every class fits, a
//!   class admits by its own count alone (`Budget.classes_admit_one`), so each class decides by [`count_admits_one`] on
//!   its own count (R45 `PinRegisterBudget`).
//! - A quota inside an installed total (a pin account inside its class, a scoped-hold owner inside its database, a child
//!   memory budget inside its parent, a traffic lane inside the gate) is a `slots` of its own, and the holder is admitted
//!   only when every level admits. Quotas whose sum fits the installed total never let their uses exceed it
//!   (`Budget.quotas_compose`), so a holder that sizes its quotas within the total is never refused by the total while
//!   within its quota.
//! - What a register holds is the owner's own count (`Budget.usage`, a Fold of its holders' charges): the rule decides on
//!   a count, it never counts.
//!
//! Each limit has one owner, which states its instance and level beside its constant (`spec/rtdb.allium`, the Budget
//! primitive).
//!
//! Where one task holds the count, it holds a [`Budget`] and not two numbers: the count, its limit and its unit in one
//! value, whose type invariant keeps the one within the other (Lean `Logkeeper.Spending`). [`Fuel`] is the turns of a
//! loop, and [`BoundedVec`] a queue with its capacity in its type. A budget is not `Copy`, since a copy would be spent
//! twice. A count that several threads charge ([`count_admits`] in `rtdb_budget::memory`) or that may pass its limit
//! once stays a number.

#![allow(unexpected_cfgs)]

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub use logkeeper_primitives::{BoundedVec, Budget, ByteBudget, Fuel, budget_admits, count_admits, count_admits_one, slot_admits};

// Foreign contracts logkeeper-count-admits-one and logkeeper-count-admits. Only the standalone proof
// harness needs the models. Cargo always calls the pinned Logkeeper rules.
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
// lean-link: pin_charge = Logkeeper.Budget.slots
pub open spec fn count_admits_one_spec(held: usize, limit: usize) -> bool {
    held as int + 1 <= limit as int
}

pub fn count_admits_one(held: usize, limit: usize) -> (out: bool)
    ensures out == count_admits_one_spec(held, limit),
{
    held < limit
}

pub fn count_admits(held: usize, ask: usize, limit: usize) -> (out: bool)
    ensures out == (held + ask <= limit),
{
    ask <= limit && held <= limit - ask
}
}

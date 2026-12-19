//! The catalog's Budget shape (Logkeeper `Logkeeper.Budget`) as RTDB's one admission rule for every internal limit: a
//! holder asks a charge beside what is already held, and it is admitted exactly when the sum stays within the limit.
//!
//! The rule is Logkeeper's (`logkeeper_law::budget`, Verus area `budget`: each function ensures the Lean
//! `(Budget.slots limit).admit held ask`, with `slots_admit_iff`, `slots_admit_one`, `admit_antitone` and
//! `quotas_compose` proved over it), named here as [`crate::lapse`] names the WitnessedTime rules, so every RTDB crate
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

pub use logkeeper_law::{budget_admits, count_admits, count_admits_one, slot_admits};

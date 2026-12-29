//! Whether a writer may still park for what it was asked, and what the record takes of its end.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an idle park ends beside the tenure of its writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Transient {
    No,
    /// The writer woke for an erase alone. The database stays suspended at its new end.
    Erase,
    /// The writer restored the database, which ends the suspension.
    Restored,
}

/// `transient` says that the writer was admitted under a suspension, and `restored` that its log holds a restore above the cut of
/// that suspension.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is No <==> !(idle && transient),
    out is Restored <==> idle && transient && restored,
))]
pub(super) fn transient_end(idle: bool, transient: bool, restored: bool) -> Transient {
    match (idle && transient, restored) {
        (false, _) => Transient::No,
        (true, true) => Transient::Restored,
        (true, false) => Transient::Erase,
    }
}

/// Whether the receipt of a packet that ends at `end` is that of a log that is parked at `through`. Position zero has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (through > 0 && end == through)))]
pub(super) fn is_of_end(end: u64, through: u64) -> bool {
    through > 0 && end == through
}

/// Whether a parked database needs a pass that comes back: it is suspended, or stays so after an erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !suspends && !erases))]
pub(super) fn arms_pass(suspends: bool, erases: bool) -> bool {
    suspends || erases
}

//! Which quarantine an ordered Drop may end, and what a Drop does with a head that did not park. Verus area `drop_park_step`.
//!
//! Whoever orders the Drop of a quarantined database read its legal holds after the quarantine, and shows it by naming the
//! quarantine. A Drop ends a parked head. Ending a head straight from `Open` is final for a writer that could still park it, so it needs
//! that no writer can: neither the one that this node holds, nor one on another node.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AfterFailedPark {
    /// The caller gets the refusal of the park and orders the Drop again.
    Refuse,
    /// The head ends from `Open` once the writer on the other node is proved gone.
    ProveWriterGone,
    EndFromHot,
}

/// `held` says that this node holds a writer of the database, and `lasting` that its park fails on every retry. `ends_from_hot`
/// says that the head was read and no writer can park it, and `elsewhere` that it names a writer on another node.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refuse <==> (held && !lasting) || !ends_from_hot,
    out is ProveWriterGone ==> elsewhere,
    out is EndFromHot ==> !elsewhere && ends_from_hot,
))]
pub(super) fn after_failed_park(held: bool, lasting: bool, ends_from_hot: bool, elsewhere: bool) -> AfterFailedPark {
    if (held && !lasting) || !ends_from_hot {
        AfterFailedPark::Refuse
    } else if elsewhere {
        AfterFailedPark::ProveWriterGone
    } else {
        AfterFailedPark::EndFromHot
    }
}

/// What the scope of an operator's Drop is.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum OrderedScope {
    /// The head ended. The order repeats one whose answer was lost, and ends nothing more.
    Repetition,
    /// The order goes for the head as it was read.
    AsRead,
    /// A quarantine stands that the order does not name.
    Unnamed,
    /// The order names a quarantine, and none stands.
    NoneStands,
}

/// `named` says that the order names a quarantine, and `names_it` that it names the one that stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Repetition <==> ended,
    !ended && quarantined ==> (names_it ==> out is AsRead) && (!names_it ==> out is Unnamed),
    !ended && !quarantined ==> (named ==> out is NoneStands) && (!named ==> out is AsRead),
))]
pub(super) fn ordered_scope(ended: bool, quarantined: bool, named: bool, names_it: bool) -> OrderedScope {
    if ended {
        OrderedScope::Repetition
    } else if quarantined {
        if names_it { OrderedScope::AsRead } else { OrderedScope::Unnamed }
    } else if named {
        OrderedScope::NoneStands
    } else {
        OrderedScope::AsRead
    }
}

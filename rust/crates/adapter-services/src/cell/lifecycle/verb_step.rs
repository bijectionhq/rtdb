//! Which access each hosted lifecycle verb needs, and what a grant gets that holds it.
//!
//! The Verus area `cell_call_access` proves over the access table of `rtdb-trust` that a verb is served without a further check
//! only under its access and over its database, that a grant that only reads and writes orders nothing, and that the list of
//! forks has a right of its own.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_trust::access::AccessVerb;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Verb {
    Create,
    Drop,
    Fork,
    DiscardFork,
    Attach,
    Restore,
    SealTerminal,
    Split,
    Suspend,
    ReadSuspension,
    ListForks,
    Resume,
}

/// What the grant of a caller gets for a verb.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Gate {
    Admitted,
    /// The grant shapes, but it does not recover. It copies a database only with the Export right over the parent, which is
    /// still to be checked.
    AtParent,
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The verbs that copy a database, or take such a copy back. An Attach that keeps the audience of its source is none: it
/// only narrows that audience.
pub(super) open spec fn copies(verb: Verb) -> bool {
    verb is Fork || verb is DiscardFork
}

} // verus!

/// Split access cannot authorize a bare terminal seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if children > 0 { Verb::Split } else { Verb::SealTerminal }),
))]
pub(super) fn terminal(children: usize) -> Verb {
    if children == 0 { Verb::SealTerminal } else { Verb::Split }
}

/// The access that `verb` needs, or `None` for a verb that nobody gets.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns needed(verb)))]
pub(super) fn needed(verb: Verb) -> Option<AccessVerb> {
    match verb {
        Verb::Create => Some(AccessVerb::Create),
        Verb::Fork | Verb::DiscardFork | Verb::Attach => Some(AccessVerb::Fork),
        Verb::Restore => Some(AccessVerb::Restore),
        Verb::Drop => Some(AccessVerb::Drop),
        Verb::Split => Some(AccessVerb::Split),
        Verb::Suspend => Some(AccessVerb::Suspend),
        // The list serves the Drop of the parent, as the read of its suspension does. The right to drop alone does not bring it.
        Verb::ReadSuspension | Verb::ListForks => Some(AccessVerb::ReadSuspension),
        Verb::Resume => Some(AccessVerb::Resume),
        // A Drop ends a database and carries the decision about its legal holds, and this order carries none.
        Verb::SealTerminal => None,
    }
}

/// `covers` says that the grant admits the access of `verb` over what it covers, and `holds` that its rights and its
/// access field alone do.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Admitted == covers,
        out is AtParent == (!covers && copies(verb) && holds),
))]
pub(super) fn gate(verb: Verb, covers: bool, holds: bool) -> Gate {
    if covers {
        return Gate::Admitted;
    }
    match verb {
        Verb::Fork | Verb::DiscardFork => if holds { Gate::AtParent } else { Gate::Refused },
        _ => Gate::Refused,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_copy_needs_the_parent_and_a_split_needs_children() {
    assert_eq!(gate(Verb::Fork, false, true), Gate::AtParent);
    assert_eq!(gate(Verb::Attach, false, true), Gate::Refused);
    assert_eq!(needed(terminal(0)), None);
    assert_eq!(needed(terminal(1)), Some(AccessVerb::Split));
}

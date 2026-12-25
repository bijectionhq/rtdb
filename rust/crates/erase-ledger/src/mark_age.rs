//! How old the masking mark is that a refresh takes, for each database of the chain.
//!
//! An erase is acknowledged only after its database's mark was raised. So a mark that is read after that has the erase, and a
//! mark that this node read earlier can lack it. A database's own mark is always read. An ancestor's may come from an earlier
//! reading, but not where an answer is cleared.
//! `verification/verus/mark_age` mounts this file.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a refresh reads an ancestor's masking mark.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AncestorMarks {
    /// As this node read it within [`L_KEY`](rtdb_unit_store::keyrings::L_KEY): a writer's own reading of the chain, which clears no answer.
    Leased,
    /// Afresh: what clears an answer, a flush cut's and a root's, so no object written holds a version an acknowledged erase
    /// hides, and a pass a due item drives, which nothing re-arms if it misses the masking it was armed for.
    Fresh,
}

/// Where a mark comes from.
#[derive(Clone, Copy)]
pub(crate) enum MarkSource {
    /// The database's own register.
    Own,
    /// What this node holds of an ancestor's register, or the register where it holds nothing in force.
    Held,
    /// An ancestor's register.
    Register,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A mark that a refresh took from `source` at `now` has every erase that was acknowledged by this time. `lease` is how long a
/// node goes by an earlier reading, which counts from before that reading was sent.
pub(crate) open spec fn known_through(source: MarkSource, now: int, lease: nat) -> int {
    if source is Held { now - lease } else { now }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Own <==> own,
        out is Held <==> !own && ancestors is Leased,
))]
pub(crate) fn source(own: bool, ancestors: AncestorMarks) -> MarkSource {
    if own { return MarkSource::Own; }
    match ancestors {
        AncestorMarks::Leased => MarkSource::Held,
        AncestorMarks::Fresh => MarkSource::Register,
    }
}

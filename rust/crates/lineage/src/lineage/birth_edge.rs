//! What the records of a birth say to a walk that asks who else reads a file: from the owner of a catalog down to the children
//! born on it, and from a child up to that owner.
//!
//! Four records speak of one birth. The register of the child is the last word. The reference under the owner and the entry in
//! the owner's list of children only lead to the child, and either of them is enough. The birth record names the family. A record
//! that is not found never says that nobody reads: an absent record isn't one that nobody needs.
//!
//! `verification/verus/fork_keeps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the register of a child says of its birth. `R` names a root of a catalog.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Recorded<R> {
    /// The id is spent or the birth was refused for good, so nothing reads through the birth.
    pub over: bool,
    /// A parent is recorded. Without one, no attempt was admitted yet, or the register was lost.
    pub born: bool,
    /// The catalog of another database that the child was born on. A child with a catalog of its own has none.
    pub borrowed: Option<R>,
}

/// What the owner of a catalog is told of one child.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Below<R> {
    /// The child reads no catalog that this owner has to ask about.
    Nothing,
    On(R),
    /// The child reads one, and no record says which. It is asked whatever file the walk is about.
    Unknown,
}

/// What a child is told of the owner of the catalog that it was born on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Above<R> {
    /// The database founded its family, was imported, or no attempt bore it yet.
    Nobody,
    On(R),
    /// The register names no catalog. A reference under an ancestor may.
    AskReferences,
    /// The database was born of another one here, and its register was lost. Nobody can tell whose files it shares.
    Lost,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The owner's walk hears of the child.
pub open spec fn heard_below<R>(recorded: Recorded<R>, linked: bool, written: Option<R>, listed: bool) -> bool {
    !recorded.over && if recorded.born { linked && (recorded.borrowed is Some || written is Some) } else { written is Some || listed }
}

pub open spec fn lost_register<R>(recorded: Recorded<R>, member: bool, rooted: bool) -> bool {
    !recorded.over && !recorded.born && member && rooted
}

}

/// `linked`: the recorded birth leads to this owner, or may. `written`: the root in the reference under the owner. `listed`: the
/// child stands in the owner's list of children, which an attempt enters only after its register names the parent.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Nothing <==> !heard_below(recorded, linked, written, listed),
    out matches Below::On(root) ==> if recorded.born && recorded.borrowed is Some { recorded.borrowed == Some(root) } else { written == Some(root) },
    out is Unknown ==> !recorded.born && listed && written is None,
))]
pub fn below<R>(recorded: Recorded<R>, linked: bool, written: Option<R>, listed: bool) -> Below<R> {
    if recorded.over { return Below::Nothing; }
    if recorded.born {
        if !linked { return Below::Nothing; }
        return match (recorded.borrowed, written) {
            (Some(root), _) | (None, Some(root)) => Below::On(root),
            (None, None) => Below::Nothing,
        };
    }
    match written {
        Some(root) => Below::On(root),
        None => if listed { Below::Unknown } else { Below::Nothing },
    }
}

/// `member`: the birth record says that another database of this storage domain bore the child. `rooted`: a root object of the
/// child is stored, which is written only after the register names the parent.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Lost <==> lost_register(recorded, member, rooted),
    out is Nobody ==> !recorded.over && !recorded.born && !(member && rooted),
    out matches Above::On(root) ==> !recorded.over && recorded.born && recorded.borrowed == Some(root),
    out is AskReferences ==> recorded.over || (recorded.born && recorded.borrowed is None),
))]
pub fn above<R>(recorded: Recorded<R>, member: bool, rooted: bool) -> Above<R> {
    if recorded.over { return Above::AskReferences; }
    if recorded.born {
        return match recorded.borrowed {
            Some(root) => Above::On(root),
            None => Above::AskReferences,
        };
    }
    if member && rooted { Above::Lost } else { Above::Nobody }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OPEN: Recorded<u8> = Recorded { over: false, born: false, borrowed: None };
    const BORN: Recorded<u8> = Recorded { born: true, borrowed: Some(7), ..OPEN };

    #[test]
    fn a_child_that_lost_one_record_is_still_heard_of() {
        for (written, listed) in [(Some(7), true), (Some(7), false), (None, true)] {
            assert_eq!(below(BORN, true, written, listed), Below::On(7), "{written:?} {listed}");
            assert_ne!(below(OPEN, false, written, listed), Below::Nothing, "{written:?} {listed}");
        }
        assert_eq!(below(OPEN, false, None, true), Below::Unknown);
        assert_eq!(below(BORN, true, Some(5), true), Below::On(7), "the register is the last word");
    }

    #[test]
    fn a_child_that_ended_or_was_born_elsewhere_is_left_out() {
        for recorded in [OPEN, BORN] {
            assert_eq!(below(Recorded { over: true, ..recorded }, true, Some(7), true), Below::Nothing);
            assert_eq!(above(Recorded { over: true, ..recorded }, true, true), Above::AskReferences);
        }
        assert_eq!(below(BORN, false, Some(5), true), Below::Nothing);
        assert_eq!(below(Recorded { borrowed: None, ..BORN }, true, None, true), Below::Nothing, "it has a catalog of its own");
    }

    #[test]
    fn a_child_without_its_register_does_not_pass_for_a_founder() {
        assert_eq!(above(BORN, true, true), Above::On(7));
        assert_eq!(above(OPEN, true, true), Above::Lost);
        assert_eq!(above(OPEN, true, false), Above::Nobody, "no attempt bore it yet");
        assert_eq!(above(OPEN, false, true), Above::Nobody, "a founder");
    }
}

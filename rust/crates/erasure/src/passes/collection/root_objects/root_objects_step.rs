//! Which superseded roots a pass may take, and which births still protect the root that they were born on.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a recorded reference to a birth root still stands for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Reference {
    /// The child reads through it.
    Read,
    /// The child was born and lost both of its records. It still reads through the reference, and no pass can release it.
    Orphaned,
    /// Nobody reads through it.
    Unread,
}

/// No record names the root that a child was born on, so any root could be its own.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Unnamed;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn protects(reference: Reference) -> bool {
    !(reference is Unread)
}

/// `refusal` is the answer to the refusal of a birth without records, and `None` where the child has one.
pub(crate) open spec fn reference_says(refusal: Option<bool>, replaced: bool) -> Reference {
    if replaced || refusal == Some(true) { Reference::Unread }
    else if refusal is None { Reference::Read }
    else { Reference::Orphaned }
}

pub(crate) open spec fn in_pass(before: Option<u64>, at: Option<u64>) -> bool {
    before matches Some(before) ==> (at matches Some(at) && at < before)
}

} // verus!

/// Whether a pass that takes only roots below `before` may take the one that its name puts at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> in_pass(before, at),
))]
pub(crate) fn below_cut(before: Option<u64>, at: Option<u64>) -> bool {
    match before {
        None => true,
        Some(before) => match at {
            Some(at) => at < before,
            None => false,
        },
    }
}

/// Whether the checkpoint at `held` is the root published at `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held == through && same_root,
))]
pub(crate) fn is_checkpoint(held: u64, through: u64, same_root: bool) -> bool {
    held == through && same_root
}

/// What the reference of a child stands for. `replaced` says that the child has published a root of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reference_says(refusal, replaced),
))]
pub(crate) fn reference_of(refusal: Option<bool>, replaced: bool) -> Reference {
    if replaced {
        return Reference::Unread;
    }
    match refusal {
        None => Reference::Read,
        Some(true) => Reference::Unread,
        Some(false) => Reference::Orphaned,
    }
}

/// The root of this database that a child without a reference still reads. `named` is the root that its register names, and
/// whether this database owns it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Err(_) => !replaced && named is None,
        Ok(Some(root)) => !replaced && named == Some((true, root)),
        Ok(None) => replaced || (named matches Some((owned, _)) && !owned),
    },
))]
pub(crate) fn unreferenced_root<R>(replaced: bool, named: Option<(bool, R)>) -> Result<Option<R>, Unnamed> {
    if replaced {
        return Ok(None);
    }
    match named {
        None => Err(Unnamed),
        Some((owned, root)) => if owned { Ok(Some(root)) } else { Ok(None) },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (protects(reference))))]
pub(super) fn keeps_birth_root(reference: Reference) -> bool {
    match reference { Reference::Read | Reference::Orphaned => true, Reference::Unread => false }
}

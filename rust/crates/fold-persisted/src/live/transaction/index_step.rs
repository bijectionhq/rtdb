//! What the index edits of a transaction leave, and which edit can follow another.
//!
//! A transaction keeps the edits of an index in the order of its statements, and the writer runs them one after another. Its
//! own later statements read what the edits before them leave ([`standing`]). A preparation changes no installed index, so the
//! edits on both sides of it still count. The Verus area `index_edit` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Edit {
    Install,
    Prepare,
    Drop,
}

/// The index that a name has after the edits.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Standing {
    /// The one that it had before the transaction, if any.
    Base,
    Dropped,
    /// The one that the edit at this place declares.
    Installed(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the first `count` edits leave, run one after another.
pub(super) open spec fn run(edits: Seq<Edit>, count: int) -> Standing
    decreases count,
{
    if count <= 0 {
        Standing::Base
    } else {
        match edits[count - 1] {
            Edit::Install => Standing::Installed((count - 1) as usize),
            Edit::Drop => Standing::Dropped,
            Edit::Prepare => run(edits, count - 1),
        }
    }
}

}

/// `edits` are those of one name, in the order of the statements.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == run(edits@, edits@.len() as int)))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the differences in range.")]
pub(super) fn standing(edits: &[Edit]) -> Standing {
    let mut at = edits.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= edits@.len(),
            run(edits@, edits@.len() as int) == run(edits@, at as int),
        decreases at,
    ))]
    while at > 0 {
        match edits[at - 1] {
            Edit::Install => return Standing::Installed(at - 1),
            Edit::Drop => return Standing::Dropped,
            Edit::Prepare => at -= 1,
        }
    }
    Standing::Base
}

/// Whether `next` can follow `held`, the edit of the name just before it. A name that is being prepared has no index to drop
/// and one owner's lease, so only its declaration can follow, which installs what was prepared.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (held == Some(Edit::Prepare) ==> next is Install),
))]
pub(super) fn follows(held: Option<Edit>, next: Edit) -> bool {
    match held {
        Some(Edit::Prepare) => match next { Edit::Install => true, Edit::Prepare | Edit::Drop => false },
        Some(Edit::Install | Edit::Drop) | None => true,
    }
}

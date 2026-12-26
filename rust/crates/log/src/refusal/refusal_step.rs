//! How a refusal is read by its code alone: whether two names are one, what a code says for good, which row a judge's code
//! has, and where a denied request names its object.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The index stays below the length that both names have.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::word::Word;

/// The row of a judge's code.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Judged {
    /// The database is moving, and the detail names the move.
    Moving,
    /// A code that this build knows.
    Known,
    /// This build doesn't know the code, so it can't tell that something is damaged.
    Unknown,
}

/// The part of an error's context that names the object of a denied request.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Naming {
    Object,
    Key,
    Path,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The first of the groups that a code is in decides what it says.
pub(crate) open spec fn coded(lost: bool, retired: bool, ended: bool, damaged: bool) -> Word {
    if lost { Word::Lost }
    else if retired { Word::Retired }
    else if ended { Word::Ended }
    else if damaged { Word::Damaged }
    else { Word::NotKnown }
}

}

/// Whether two names are the same bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left@ == right@))]
pub(crate) fn same_name(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= left@.len(), left@.len() == right@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] left@[i] == right@[i],
        decreases left@.len() - at,
    ))]
    while at < left.len() {
        if left[at] != right[at] {
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

/// What a code says for good, by the groups that name it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == coded(lost, retired, ended, damaged)))]
pub(crate) fn said_by_groups(lost: bool, retired: bool, ended: bool, damaged: bool) -> Word {
    if lost {
        Word::Lost
    } else if retired {
        Word::Retired
    } else if ended {
        Word::Ended
    } else if damaged {
        Word::Damaged
    } else {
        Word::NotKnown
    }
}

/// What an anomaly says for good: one of a gone database says that it ended, whatever its code says.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    gone ==> out is Ended,
    !gone ==> out == code,
))]
pub(crate) fn carried(gone: bool, code: Word) -> Word {
    if gone { Word::Ended } else { code }
}

/// Whether something else than the record has to be repaired first: the key home, the inventory or a stopped task.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!key_home && !inventory && !task)))]
pub(crate) fn beside_record(key_home: bool, inventory: bool, task: bool) -> bool {
    key_home || inventory || task
}

/// The row of a judge's code. A move is read before the known codes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Moving <==> moving,
    out is Known <==> !moving && known,
    out is Unknown <==> !moving && !known,
))]
pub(crate) fn judged(moving: bool, known: bool) -> Judged {
    if moving {
        Judged::Moving
    } else if known {
        Judged::Known
    } else {
        Judged::Unknown
    }
}

/// Where a denial names its object: by Logkeeper's word before the key of our own store, and by a path last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Object <==> object,
    out is Key <==> !object && key,
    out is Path <==> !object && !key,
))]
pub(crate) fn naming(object: bool, key: bool) -> Naming {
    if object {
        Naming::Object
    } else if key {
        Naming::Key
    } else {
        Naming::Path
    }
}

/// Whether evidence that did not verify is told as damaged. Sound evidence that another node can judge never is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !read_elsewhere))]
pub(crate) fn told_as_damaged(read_elsewhere: bool) -> bool {
    !read_elsewhere
}

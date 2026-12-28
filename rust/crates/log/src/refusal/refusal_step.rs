//! How a refusal is read by its code alone: whether two names are one, what a code says for good, and where a
//! denied request names its object.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The index stays below the length that both names have.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::word::Word;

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

/// A closed head with a segment or a held batch cannot be an unborn retirement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !last && !held && memo@ == marker@,
))]
pub(super) fn retired_before_birth(last: bool, held: bool, memo: &[u8], marker: &[u8]) -> bool {
    !last && !held && same_name(memo, marker)
}

/// Only a definite failure carries a refusal. An unknown outcome carries its own evidence.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FailedWrite<R, U> {
    Definite(R),
    Unknown(U),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R, U> FailedWrite<R, U> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None <==> *self is Unknown,
        out matches Some(refusal) ==> *self == Self::Definite(*refusal),
    ))]
    pub fn definite(&self) -> Option<&R> {
        match self {
            Self::Definite(refusal) => Some(refusal),
            Self::Unknown(_) => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> *self is Unknown))]
    pub fn is_unknown(&self) -> bool {
        self.definite().is_none()
    }
}

/// A definite refusal can reach the caller as the ruling or as its Logkeeper translation.
pub(super) enum WriteReply {
    Quarantined,
    NotWriter,
    OtherRefusal,
    Unknown,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> reply is Quarantined || reply is NotWriter,
))]
pub(super) fn quarantine(reply: WriteReply) -> bool {
    match reply {
        WriteReply::Quarantined | WriteReply::NotWriter => true,
        WriteReply::OtherRefusal | WriteReply::Unknown => false,
    }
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

/// Keep the selected object itself, including an explicit empty name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if object is Some { object } else if key is Some { key } else { path },
))]
pub(super) fn denied_object<T>(object: Option<T>, key: Option<T>, path: Option<T>) -> Option<T> {
    match naming(object.is_some(), key.is_some()) {
        Naming::Object => object,
        Naming::Key => key,
        Naming::Path => path,
    }
}

/// Whether evidence that did not verify is told as damaged. Sound evidence that another node can judge never is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !read_elsewhere))]
pub(crate) fn told_as_damaged(read_elsewhere: bool) -> bool {
    !read_elsewhere
}

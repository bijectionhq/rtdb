//! What the manifest of a family decides about one record: whether an edit changes it, what its key says it holds, and
//! whether it still fits; and whether the records of a history are all there.
//!
//! `verification/verus/w28_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::family_step;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The kind of the record that holds the controls of one member. Its key names no position.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const CONTROL: u8 = 1;
/// The kind of a retained cut of one member.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const CUT: u8 = 2;
/// The kind of the evidence that the host left at one position.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const HOST: u8 = 3;

/// What an edit does to the record under its key.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Edit<T> {
    /// The record is already as the edit wants it, so the root and the changed keys stay as they are.
    Keep,
    Put(T),
    Drop,
}

/// What a record holds.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Role {
    Controls,
    Cut,
    Host,
    Unknown,
}

/// What a reader does with the next record.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Turn {
    Drop,
    /// The record may decode to at most so many bytes.
    Decode(usize),
    /// Not even an empty record fits.
    Full,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn edited<T>(present: bool, same: bool, next: Option<T>) -> Edit<T> {
    match next {
        Some(data) => if present && same { Edit::Keep } else { Edit::Put(data) },
        None => if present { Edit::Drop } else { Edit::Keep },
    }
}

pub(crate) open spec fn role(kind: u8, at: u64) -> Role {
    if kind == CONTROL && at == 0 { Role::Controls }
    else if kind == CUT { Role::Cut }
    else if kind == HOST { Role::Host }
    else { Role::Unknown }
}

/// Only a change can say that a record is gone. A checkpoint with an empty body holds an empty record.
pub(crate) open spec fn removes(edit: bool, encoded: usize) -> bool { edit && encoded == 0 }

}

/// `present` says that the manifest holds the record, and `same` that it equals `next`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == edited(present, same, next)))]
pub(crate) fn edit_of<T>(present: bool, same: bool, next: Option<T>) -> Edit<T> {
    match next {
        Some(data) => if same && present { Edit::Keep } else { Edit::Put(data) },
        None => if !present { Edit::Keep } else { Edit::Drop },
    }
}

/// What the record under a key of this `kind` and position holds. Controls at a position are of no known kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == role(kind, at)))]
pub(crate) fn role_of(kind: u8, at: u64) -> Role {
    if kind == CUT {
        Role::Cut
    } else if kind == HOST {
        Role::Host
    } else if kind == CONTROL && at == 0 {
        Role::Controls
    } else {
        Role::Unknown
    }
}

/// What becomes of the next record where `room` bytes are left. Its key and length word are charged before it is decoded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Drop) == removes(edit, encoded),
    (out is Full) == (!removes(edit, encoded) && room < 29),
    out matches Turn::Decode(left) ==> left as nat + 29 == room as nat,
))]
pub(crate) fn record_turn(edit: bool, encoded: usize, room: usize) -> Turn {
    if family_step::drops_record(edit, encoded) { return Turn::Drop; }
    match family_step::manifest_space(room, 0) {
        Some(left) => Turn::Decode(left),
        None => Turn::Full,
    }
}

/// Whether a member has exactly its `expected` cuts. `spanned` lie between its floor and its head, and `held` anywhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (spanned == expected && held == expected)))]
pub(crate) fn history_is_whole(spanned: usize, held: usize, expected: usize) -> bool {
    held == expected && spanned == expected
}

/// Whether the members read every cut that the records hold. A cut that none of them read belongs to no history.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stored == read))]
pub(crate) fn cuts_are_read(stored: usize, read: usize) -> bool {
    read == stored
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_record_is_charged_and_named_before_it_is_decoded() {
    assert!(matches!(record_turn(true, 0, 0), Turn::Drop));
    assert!(matches!(record_turn(false, 0, 28), Turn::Full));
    assert!(matches!(record_turn(false, 0, 29), Turn::Decode(0)));
    assert!(matches!(record_turn(true, 1, 40), Turn::Decode(11)));
    assert!(matches!(role_of(CONTROL, 0), Role::Controls));
    assert!(matches!(role_of(CONTROL, 1), Role::Unknown));
    assert!(matches!(role_of(CUT, 0), Role::Cut));
    assert!(matches!(role_of(HOST, u64::MAX), Role::Host));
    assert!(matches!(role_of(0, 0), Role::Unknown));
}

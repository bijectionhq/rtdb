//! What a refusal carries beside its kind: which fields its diagnostics have on a wire, and how its context is written.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A form that names no fields must have all of them.
pub open spec fn told(names_fields: bool, doubted: bool) -> bool {
    names_fields ==> doubted
}

}

/// Whether the diagnostics carry the doubt about an earlier use of the key. A form that names its fields leaves it out where
/// there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == told(names_fields, doubted),
))]
pub(super) fn carries_doubt(names_fields: bool, doubted: bool) -> bool {
    !names_fields || doubted
}

/// The fields that the diagnostics have: the wait, and the doubt where they carry it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    carries_doubt ==> out == 2,
    !carries_doubt ==> out == 1,
))]
pub(super) fn diagnostic_fields(carries_doubt: bool) -> usize {
    if carries_doubt { 2 } else { 1 }
}

/// Whether each value of the context travels as its JSON text, since the form does not describe itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !describes_itself,
))]
pub(super) fn context_as_text(describes_itself: bool) -> bool {
    !describes_itself
}

/// The heap bytes of the name that a peer sent, where one is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    name is None ==> out == 0,
    name matches Some(bytes) ==> out == bytes,
))]
pub(super) fn name_bytes(name: Option<usize>) -> usize {
    match name {
        None => 0,
        Some(bytes) => bytes,
    }
}

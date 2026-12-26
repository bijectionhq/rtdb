//! Recovery claim union and the evidence required for a whole root copy.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn added<T>(candidate: Option<(T, bool)>) -> Option<T> {
    match candidate { Some((root, false)) => Some(root), _ => None }
}

pub open spec fn fetched<T, E>(read: Result<T, E>, missing: bool) -> Result<Option<T>, E> {
    match read { Ok(bytes) => Ok(Some(bytes)), Err(e) => if missing { Ok(None) } else { Err(e) } }
}

pub open spec fn retained<T>(object: T, whole: bool) -> Option<T> {
    if whole { Some(object) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if present { None } else { Some(root) },
))]
pub(crate) fn unlisted<T>(root: T, present: bool) -> Option<T> {
    if present { None } else { Some(root) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == added(candidate),
))]
pub(crate) fn additional_root<T>(candidate: Option<(T, bool)>) -> Option<T> {
    match candidate { Some((root, present)) => unlisted(root, present), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if missing { Ok(None) } else { Err(error) },
))]
pub(crate) fn read_error<T, E>(error: E, missing: bool) -> Result<Option<T>, E> {
    if missing { Ok(None) } else { Err(error) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fetched(read, missing),
))]
pub(crate) fn read_bytes<T, E>(read: Result<T, E>, missing: bool) -> Result<Option<T>, E> {
    match read { Ok(bytes) => Ok(Some(bytes)), Err(e) => read_error(e, missing) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (checked is Ok),
))]
pub(crate) fn root_valid<C, E>(checked: Result<C, E>) -> bool {
    match checked { Ok(_) => true, Err(_) => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if checked is Ok { Some(bytes) } else { None },
))]
pub(crate) fn validated_bytes<T, C, E>(bytes: T, checked: Result<C, E>) -> Option<T> {
    if root_valid(checked) { Some(bytes) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retained(object, whole),
))]
pub(crate) fn complete_copy<T>(object: T, whole: bool) -> Option<T> {
    if !whole { None } else { Some(object) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match answer { Ok(whole) => Ok(retained(object, whole)), Err(e) => Err(e) },
))]
pub(crate) fn history_answer<T, E>(object: T, answer: Result<bool, E>) -> Result<Option<T>, E> {
    match answer { Ok(whole) => Ok(complete_copy(object, whole)), Err(e) => Err(e) }
}

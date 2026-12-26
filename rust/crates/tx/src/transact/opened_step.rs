//! Opening a recorded decision, from lazy decoding to receipt and floor agreement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn needs_request(framed: bool, retired: bool) -> bool {
    framed || retired
}

pub(crate) open spec fn opens_agree(receipt: bool, floors: bool) -> bool {
    receipt && floors
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !empty,
))]
pub(crate) fn keep_counts(empty: bool) -> bool {
    !empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> cached is None,
))]
pub(crate) fn decode_needed<T>(cached: Option<T>) -> bool {
    cached.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures decoded is None ==> out == Ok(None),
        decoded matches Some(Ok(frame)) ==> out == Ok(Some(frame)),
        decoded matches Some(Err(error)) ==> out == Err(error),
))]
pub(crate) fn frame_result<T, E>(decoded: Option<Result<T, E>>) -> Result<Option<T>, E> {
    match decoded {
        None => Ok(None),
        Some(Ok(frame)) => Ok(Some(frame)),
        Some(Err(error)) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures body matches Some(bytes) ==> out == Ok(bytes),
        body is None ==> out == Err(()),
))]
pub(crate) fn request_body<T>(body: Option<T>) -> Result<T, ()> {
    match body {
        Some(bytes) => Ok(bytes),
        None => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires framed ==> call_requires(read, ()),
    ensures out is Some <==> framed,
        framed ==> call_ensures(read, (), out->Some_0),
))]
pub(crate) fn erase_source<T, F: FnOnce() -> T>(framed: bool, read: F) -> Option<T> {
    if framed { Some(read()) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (delete || end || fold),
))]
pub(crate) fn sweep_write(delete: bool, end: bool, fold: bool) -> bool {
    delete || end || fold
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == needs_request(framed, retired),
))]
pub(crate) fn open_request(framed: bool, retired: bool) -> bool {
    framed || retired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if empty { None } else { Some(floors) },
))]
pub(crate) fn expected_floors<T>(empty: bool, floors: T) -> Option<T> {
    if empty { None } else { Some(floors) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == opens_agree(receipt, floors),
))]
pub(crate) fn agrees(receipt: bool, floors: bool) -> bool {
    receipt && floors
}

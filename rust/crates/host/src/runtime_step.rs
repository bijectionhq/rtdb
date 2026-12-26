//! Endpoint selection and shutdown decisions for the server driver.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Exit<N, L> {
    Requested,
    Node(N),
    Listener(L),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn include_uri(eligible: bool, seen: bool) -> bool {
    eligible && !seen
}

pub open spec fn records_failure(failed: bool, interrupted: bool) -> bool {
    !failed && !interrupted
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count != 0,
))]
pub(crate) fn has_slices(count: u32) -> bool {
    count > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> include_uri(eligible, seen),
))]
pub(crate) fn include_endpoint(eligible: bool, seen: bool) -> bool {
    !seen && eligible
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> include_uri(true, seen),
))]
pub(crate) fn include_static(seen: bool) -> bool {
    !seen
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> active > 0,
))]
pub(crate) fn listen(active: usize) -> bool {
    active != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !((*exit) is Node),
))]
pub(crate) fn join_node<N, L>(exit: &Exit<N, L>) -> bool {
    !matches!(exit, Exit::Node(_))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> records_failure(failed, interrupted),
))]
pub(crate) fn keep_error(failed: bool, interrupted: bool) -> bool {
    !interrupted && !failed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures failure matches Some(error) ==> out == Err::<(), E>(error),
        failure is None ==> out == Ok::<(), E>(()),
))]
pub(crate) fn finish<E>(failure: Option<E>) -> Result<(), E> {
    match failure {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures joined matches Ok(result) ==> out == result,
        joined matches Err(error) ==> out == Err::<(), E>(error),
))]
pub(crate) fn task_result<E>(joined: Result<Result<(), E>, E>) -> Result<(), E> {
    match joined {
        Ok(result) => result,
        Err(error) => Err(error),
    }
}

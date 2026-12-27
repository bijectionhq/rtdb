//! A manifest read either lost its mark or supplies the exact stage to show or release.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum MarkAction<T> {
    Retry,
    Show(T),
    Release(T),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn action_for<T>(read: Option<(bool, T)>) -> MarkAction<T> {
    match read {
        None => MarkAction::Retry,
        Some((closed, stage)) => if closed { MarkAction::Release(stage) } else { MarkAction::Show(stage) },
    }
}

}

/// The flag belongs to the stage read under this mark. Only a closed stage returns its base.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == action_for(read),
))]
pub(super) fn on_mark<T>(read: Option<(bool, T)>) -> MarkAction<T> {
    match read {
        None => MarkAction::Retry,
        Some((true, stage)) => MarkAction::Release(stage),
        Some((false, stage)) => MarkAction::Show(stage),
    }
}

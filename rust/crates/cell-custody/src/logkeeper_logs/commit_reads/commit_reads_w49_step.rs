//! Where a completed page leaves the pass over the pool's heads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Progress<T> {
    Continue(T),
    End(bool),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn progress<T>(last: Option<T>, more: bool, missed: bool) -> Progress<T> {
    match last {
        Some(db) if more => Progress::Continue(db),
        _ => Progress::End(!more && !missed),
    }
}

}

/// An empty page cannot advance a cursor, even when it promises another page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == progress(last, more, missed),
))]
pub(super) fn advance<T>(last: Option<T>, more: bool, missed: bool) -> Progress<T> {
    if more {
        match last {
            Some(db) => Progress::Continue(db),
            None => Progress::End(false),
        }
    } else {
        Progress::End(!missed)
    }
}

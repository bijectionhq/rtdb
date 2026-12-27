//! An unread end warrants a warning but supplies no timestamp for expiry review.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::ShownEnd;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn evidence(end: ShownEnd) -> Option<i64> {
    match end {
        ShownEnd::At(at) => Some(at),
        ShownEnd::Never | ShownEnd::Unread => None,
    }
}

pub(super) open spec fn unread(end: ShownEnd) -> bool {
    end is Unread
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == evidence(end)))]
pub(super) fn recorded_end(end: ShownEnd) -> Option<i64> {
    match end {
        ShownEnd::At(at) => Some(at),
        ShownEnd::Never => None,
        ShownEnd::Unread => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unread(end)))]
pub(super) fn is_unread(end: ShownEnd) -> bool {
    matches!(end, ShownEnd::Unread)
}

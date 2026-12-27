//! What becomes of a row whose decoder refused a cell: the mark it carries, and whether that mark ends the work.
//!
//! `verification/verus/w28_c09_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_reclaim::row_fate::{RowFate, RowRead};

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn kept_mark<M>(mark: Option<M>, needed: bool) -> Option<M> {
    if needed { mark } else { None }
}

pub(crate) open spec fn read_with<M, E>(mark: Option<M>) -> RowRead<M, E> {
    match mark {
        Some(place) => RowRead::Unread(place),
        None => RowRead::Whole,
    }
}

} // verus!

/// A row read again without its damaged cell, marked by that cell and the first refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == found.0, out.1 == Some((found.1, found.2))))]
pub(crate) fn damaged<T, C, E>(found: (T, C, E)) -> (T, Option<(C, E)>) {
    let (row, cell, refusal) = found;
    (row, Some((cell, refusal)))
}

/// The mark stays only while the judged row needs the document that was not read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kept_mark(mark, needed)))]
pub(crate) fn kept<M>(mark: Option<M>, needed: bool) -> Option<M> {
    if needed { mark } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == read_with::<M, E>(mark)))]
pub(crate) fn as_read<M, E>(mark: Option<M>) -> RowRead<M, E> {
    match mark {
        Some(place) => RowRead::Unread(place),
        None => RowRead::Whole,
    }
}

/// The place that ends the work, none if the judged row goes on. A read without an answer is an error of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    fate matches RowFate::Again(why) ==> out == Err::<Option<M>, E>(why),
    fate matches RowFate::Refused(place) ==> out == Ok::<Option<M>, E>(Some(place)),
    fate is Taken || fate is Hidden ==> out == Ok::<Option<M>, E>(None),
))]
pub(crate) fn ending<M, E>(fate: RowFate<M, E>) -> Result<Option<M>, E> {
    match fate {
        RowFate::Taken | RowFate::Hidden => Ok(None),
        RowFate::Refused(place) => Ok(Some(place)),
        RowFate::Again(why) => Err(why),
    }
}

/// The page as the place of a cell states it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(page as u64)))]
pub(crate) fn on_page_number(page: usize) -> Option<u64> {
    Some(page as u64)
}

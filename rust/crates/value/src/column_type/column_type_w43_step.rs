//! A dictionary or run-end column keeps the exact width of its index column.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{ColumnKind, column_type_step};

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn dictionary_of(key: ColumnKind, result: Option<ColumnKind>) -> bool {
    match result {
        Some(ColumnKind::Dictionary(width)) => column_type_step::kind_of_key(width) == key,
        None => !column_type_step::is_integer(key),
        _ => false,
    }
}

pub(super) open spec fn runs_of(end: ColumnKind, result: Option<ColumnKind>) -> bool {
    match result {
        Some(ColumnKind::RunEnds(width)) => column_type_step::kind_of_end(width) == end,
        None => !(end is Int16 || end is Int32 || end is Int64),
        _ => false,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures dictionary_of(key, out)))]
pub(super) fn dictionary(key: ColumnKind) -> Option<ColumnKind> {
    Some(ColumnKind::Dictionary(column_type_step::dictionary_keys(key)?))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures runs_of(end, out)))]
pub(super) fn runs(end: ColumnKind) -> Option<ColumnKind> {
    Some(ColumnKind::RunEnds(column_type_step::run_ends(end)?))
}

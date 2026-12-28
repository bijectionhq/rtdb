//! The physical reader a flat sort may use for a declared scalar.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::key_kind::{self, KeyKind};
use rtdb_storage_encoding::logical::ScalarType;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SortKind {
    Key(KeyKind),
    I32,
    F64,
    F32,
    FixedSizeBinary,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn sortable(scalar: ScalarType) -> Option<SortKind> {
    match key_kind::keyed(scalar) {
        Some(kind) => Some(SortKind::Key(kind)),
        None => match scalar {
            ScalarType::I32 => Some(SortKind::I32),
            ScalarType::F32 => Some(SortKind::F32),
            ScalarType::F64 => Some(SortKind::F64),
            ScalarType::FixedSizeBinary(_) => Some(SortKind::FixedSizeBinary),
            _ => None,
        },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sortable(*scalar)))]
pub(super) fn sort_kind(scalar: &ScalarType) -> Option<SortKind> {
    match scalar {
        ScalarType::I32 => Some(SortKind::I32),
        ScalarType::F64 => Some(SortKind::F64),
        ScalarType::F32 => Some(SortKind::F32),
        ScalarType::FixedSizeBinary(_) => Some(SortKind::FixedSizeBinary),
        other => match key_kind::of_type(other) {
            Some(kind) => Some(SortKind::Key(kind)),
            None => None,
        },
    }
}

//! A flat key's physical representation and the word used to find its group.

#![allow(unexpected_cfgs)]

use super::flat_keys_step::fixed_hash;
use crate::slot_table::{bytes_hash, word_hash};
#[cfg(verus_keep_ghost)]
use crate::slot_table::{folded, mixed, prefix_hash};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum KeyCell<'a> {
    Null,
    I64(i64),
    Bool(bool),
    Bytes(&'a [u8]),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn cell_hash(cell: KeyCell<'_>) -> u64 {
    match cell {
        KeyCell::Null => 0x9e37_79b9_7f4a_7c15u64,
        KeyCell::I64(value) => mixed(value as u64),
        KeyCell::Bool(truth) => if truth { 0x243f_6a88_85a3_08d3u64 } else { 0x1319_8a2e_0370_7344u64 },
        KeyCell::Bytes(bytes) => folded(prefix_hash(bytes@, bytes@.len() as int)),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl KeyCell<'_> {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cell_hash(self)))]
    pub(crate) fn hash(self) -> u64 {
        match self {
            Self::Null => fixed_hash(None),
            Self::I64(value) => word_hash(value as u64),
            Self::Bool(truth) => fixed_hash(Some(truth)),
            Self::Bytes(bytes) => bytes_hash(bytes),
        }
    }
}

//! When the media of a storage domain may move, and which destroyed store an operator signs for.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !same_registers,
))]
pub(crate) fn refuse_move(same_registers: bool) -> bool {
    !same_registers
}

/// What one statement of a destroyed store names: the cell, the storage domain, the keeper and the store that it kept.
pub(crate) struct Destroyed<'a> {
    pub cell: &'a str,
    pub domain: &'a str,
    pub source: u128,
    pub store: u128,
}

/// Whether the operator's word for `declared` is the word that is `asked` for. It differs in no coordinate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (declared.cell@ == asked.cell@ && declared.domain@ == asked.domain@
        && declared.source == asked.source && declared.store == asked.store),
))]
pub(crate) fn signs_for(declared: Destroyed<'_>, asked: Destroyed<'_>) -> bool {
    declared.cell == asked.cell && declared.domain == asked.domain
        && declared.source == asked.source && declared.store == asked.store
}

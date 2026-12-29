//! Partial blocks need individual entries. A restricted reader must check a whole block first.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BlockUse { Entries, Sum, Check }

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn plan(whole: bool, unmasked: bool, unrestricted: bool) -> BlockUse {
    if !whole { BlockUse::Entries }
    else if unmasked && unrestricted { BlockUse::Sum }
    else { BlockUse::Check }
}

pub(super) open spec fn uses_sum(action: BlockUse, selected_admitted: bool) -> bool {
    match action {
        BlockUse::Entries => false,
        BlockUse::Sum => true,
        BlockUse::Check => selected_admitted,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == plan(whole, unmasked, unrestricted),
))]
pub(super) fn block_use(whole: bool, unmasked: bool, unrestricted: bool) -> BlockUse {
    if !whole { return BlockUse::Entries; }
    if unmasked && unrestricted { BlockUse::Sum } else { BlockUse::Check }
}

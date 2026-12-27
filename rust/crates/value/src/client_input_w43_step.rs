//! Bit width named by an unsigned input refusal.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::coercion::Width;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn width_bits(width: Width) -> u8 {
    if width is W8 { 8 }
    else if width is W16 { 16 }
    else if width is W32 { 32 }
    else { 64 }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == width_bits(width)))]
pub(super) fn unsigned_bits(width: Width) -> u8 {
    match width {
        Width::W8 => 8,
        Width::W16 => 16,
        Width::W32 => 32,
        Width::W64 => 64,
    }
}

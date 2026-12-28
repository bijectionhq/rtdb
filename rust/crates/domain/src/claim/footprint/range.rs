//! A raw range can already require whole-table coverage.
//! A candidate that survives still pays for its actual JSON encoding.

#![allow(unexpected_cfgs)]

use super::{claim_step, limits};
use rtdb_scalar::lex;
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Check { Coarsen, Measure }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bound_bytes(bound: Option<&[u8]>) -> nat {
    match bound { Some(bytes) => bytes@.len(), None => 0 }
}

pub open spec fn reversed(lower: Option<&[u8]>, upper: Option<&[u8]>) -> bool {
    match (lower, upper) {
        (Some(lo), Some(hi)) => lex::precedes(hi@, lo@),
        _ => false,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bound_bytes(bound)))]
fn charge(bound: Option<&[u8]>) -> usize {
    let length = match bound { Some(bytes) => Some(bytes.len()), None => None };
    claim_step::bound_size(length)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Coarsen) == (index + bound_bytes(lower) + bound_bytes(upper) > 1024 || reversed(lower, upper)),
    (out is Measure) == (index + bound_bytes(lower) + bound_bytes(upper) <= 1024 && !reversed(lower, upper)),
))]
pub(super) fn range_check(index: usize, lower: Option<&[u8]>, upper: Option<&[u8]>) -> Check {
    let fits = limits::region_fits(index, charge(lower), charge(upper));
    let backwards = match (lower, upper) {
        (Some(lo), Some(hi)) if fits => {
            #[cfg(verus_keep_ghost)]
            proof! { lex::before_is_precedes(hi@, lo@); }
            Some(matches!(lex::compare(lo, hi), Ordering::Greater))
        }
        _ => None,
    };
    if claim_step::bad_range(fits, backwards) { Check::Coarsen } else { Check::Measure }
}

/// Only a successful measurement can show an oversized region.
/// The enclosing footprint must itself be measured successfully before it can be returned.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (length matches Some(bytes) && bytes > 1024),
))]
pub(super) fn encoded_too_large(length: Option<usize>) -> bool {
    let fits = match length {
        Some(bytes) => Some(limits::region_fits(bytes, 0, 0)),
        None => None,
    };
    claim_step::oversized(fits)
}

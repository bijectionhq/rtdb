//! FSST dictionary training and longest-first probing.

#![allow(unexpected_cfgs)]

use super::stream::{Symbol, WIDTH};

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::bits::{axiom_u8_leading_zeros, u8_leading_zeros}};

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const SAMPLE: usize = 2048;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= available, out <= budget, out == available || out == budget,
))]
pub(super) fn sample_size(available: usize, budget: usize) -> usize {
    if available < budget { available } else { budget }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if taken < budget { budget - taken } else { 0int },
))]
pub(super) fn unspent(budget: usize, taken: usize) -> usize {
    if taken < budget { budget - taken } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count >= 2))]
pub(super) fn repeated(count: usize) -> bool {
    count > 1
}

/// Each additional occurrence replaces two bytes per literal by one dictionary code.
/// Even the widest symbol repeated at every start in the sample has a representable score.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> count >= 2 && (2 * symbol.contents().len() - 1) * (count - 1) <= usize::MAX,
    out matches Some(points) ==> points == (2 * symbol.contents().len() - 1) * (count - 1),
    2 <= count <= SAMPLE ==> out is Some,
))]
pub(super) fn score(symbol: &Symbol, count: usize) -> Option<usize> {
    if !repeated(count) { return None; }
    let savings = 2 * symbol.slice().len() - 1;
    #[cfg(verus_keep_ghost)]
    proof! {
        if count <= SAMPLE {
            assert(0 <= savings * (count - 1) <= 15 * 2047) by (nonlinear_arith)
                requires 1 <= savings <= 15, 2 <= count <= 2048;
        }
    }
    savings.checked_mul(count - 1)
}

/// Register exactly the new symbol width under its first byte, retaining every earlier candidate.
#[allow(clippy::indexing_slicing, reason = "The symbol is non-empty and every byte indexes the length table.")]
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    1 <= symbol.contents().len() <= WIDTH,
    final(lengths)@ == old(lengths)@.update(symbol.contents()[0] as int,
        old(lengths)@[symbol.contents()[0] as int] | (1u8 << ((symbol.contents().len() - 1) as u8))),
))]
pub(super) fn register(lengths: &mut [u8; 256], symbol: &Symbol) {
    let bytes = symbol.slice();
    let first = bytes[0] as usize;
    let bit = (bytes.len() - 1) as u8;
    let prior = lengths[first];
    lengths[first] = prior | (1u8 << bit);
}

/// Mark the next row boundary at the end of the bytes already written.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(offsets)@ == old(offsets)@.push(data@.len() as usize),
))]
pub(super) fn mark(offsets: &mut Vec<usize>, data: &[u8]) {
    offsets.push(data.len());
}

/// Charge the retained capacities and the fixed dictionary allowance without wrapping.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if offsets * word + data + 32768 <= usize::MAX {
        offsets * word + data + 32768
    } else { usize::MAX as int },
))]
pub(super) fn retained_bytes(data: usize, offsets: usize, word: usize) -> usize {
    offsets.saturating_mul(word).saturating_add(data).saturating_add(32768)
}

/// Remove only the highest set bit. A failed dictionary probe retries strictly shorter lengths.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> mask == 0,
    out matches Some((n, rest)) ==> 1 <= n <= WIDTH && n == 8 - u8_leading_zeros(mask)
        && rest < mask && rest == (mask ^ (1u8 << ((n - 1) as u8))),
))]
pub(super) fn longest(mask: u8) -> Option<(usize, u8)> {
    if mask == 0 { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { axiom_u8_leading_zeros(mask); }
    let bit = 7u8 - mask.leading_zeros() as u8;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((mask ^ (1u8 << bit)) < mask) by (bit_vector)
            requires bit < 8, (mask >> bit) & 1u8 != 0u8;
    }
    Some((bit as usize + 1, mask ^ (1u8 << bit)))
}

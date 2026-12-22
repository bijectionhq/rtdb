//! Checkpoint register pages. The eight-byte little-endian length is
//! the format-27 encoding of a one-field byte vector. Each slot has a
//! unique extent so a fork can rename an object without changing its bytes.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{bytes::{spec_u64_to_le_bytes as little, spec_u64_to_le_bytes_to_open}, prelude::*};

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const INLINE: usize = if cfg!(test) { 16 } else { 65_536 };
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const WIDTH: usize = if cfg!(test) { 32 } else { 262_144 };

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn slots(n: int) -> int {
        if n <= INLINE { 0 } else { 1 + (n - 1) / WIDTH as int }
    }

    pub(super) open spec fn part(bytes: Seq<u8>, i: int) -> Seq<u8> {
        let start = i * WIDTH;
        bytes.subrange(start, if (i + 1) * WIDTH <= bytes.len() { (i + 1) * WIDTH } else { bytes.len() as int })
    }

    pub(super) open spec fn frame(bytes: Seq<u8>) -> Seq<u8> {
        little(bytes.len() as u64) + bytes
    }

    pub(super) open spec fn valid(input: Seq<u8>, i: int, total: int) -> bool {
        &&& 0 <= i < total
        &&& 8 < input.len() <= 8 + WIDTH
        &&& i + 1 != total ==> input.len() == 8 + WIDTH
        &&& total == 1 ==> input.len() > 8 + INLINE
        &&& input.take(8) == little((input.len() - 8) as u64)
    }

    pub(super) proof fn bounds(n: int)
        requires n >= 0,
        ensures
            INLINE == 65536, WIDTH == 262144,
            slots(n) >= 0, (slots(n) == 0) == (n <= INLINE),
            slots(n) > 0 ==> (slots(n) - 1) * WIDTH < n <= slots(n) * WIDTH,
    {}
}

/// Number of child objects. An empty register set has no children.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == slots(size as int),))]
pub(super) fn count(size: usize) -> usize {
    if size <= INLINE { 0 } else { 1 + (size - 1) / WIDTH }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == little(size as u64),))]
fn length(size: usize) -> [u8; 8] {
    let n = size as u64;
    let bytes = [
        (n & 255) as u8, ((n >> 8) & 255) as u8, ((n >> 16) & 255) as u8, ((n >> 24) & 255) as u8,
        ((n >> 32) & 255) as u8, ((n >> 40) & 255) as u8, ((n >> 48) & 255) as u8, ((n >> 56) & 255) as u8,
    ];
    #[cfg(verus_keep_ghost)]
    proof! {
        spec_u64_to_le_bytes_to_open(n);
        assert(bytes@ =~= little(n));
    }
    bytes
}

/// Both the object name and the published bytes use this encoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (slot < slots(bytes@.len() as int)),
    out matches Some(raw) ==> {
        let body = part(bytes@, slot as int);
        &&& raw@ == frame(body)
        &&& raw@.skip(8) == body
        &&& raw@.len() == 8 + body.len()
        &&& valid(raw@, slot as int, slots(bytes@.len() as int))
    },
))]
pub(super) fn page(bytes: &[u8], slot: usize) -> Option<Vec<u8>> {
    if slot >= count(bytes.len()) { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { bounds(bytes@.len() as int); }
    let start = slot * WIDTH;
    let len = (bytes.len() - start).min(WIDTH);
    let mut raw = Vec::with_capacity(8 + len);
    raw.extend_from_slice(&length(len));
    raw.extend_from_slice(&bytes[start..start + len]);
    #[cfg(verus_keep_ghost)]
    proof! {
        let body = part(bytes@, slot as int);
        assert(raw@ =~= frame(body));
        assert(raw@.take(8) =~= little(len as u64));
        assert(raw@.skip(8) =~= body);
    }
    Some(raw)
}

/// Check the entire child object. Only the last slot can be short.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == valid(input@, slot as int, total as int),
    out matches Some(bytes) ==> bytes@ == input@.skip(8) && input@ == frame(bytes@),
))]
pub(super) fn decode(input: &[u8], slot: usize, total: usize) -> Option<&[u8]> {
    if slot >= total || input.len() <= 8 || input.len() > 8 + WIDTH { return None; }
    let bytes = &input[8..];
    if slot + 1 != total && bytes.len() != WIDTH { return None; }
    if total == 1 && bytes.len() <= INLINE { return None; }
    if !input.starts_with(&length(bytes.len())) { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(input@.take(8) =~= little(bytes@.len() as u64));
        assert(input@ =~= frame(bytes@));
    }
    Some(bytes)
}

/// Refuse a gap, overlap or budget overrun before touching the prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (valid(input@, slot as int, total as int)
        && old(prefix)@.len() == slot * WIDTH
        && old(prefix)@.len() + input@.len() - 8 <= limit),
    final(prefix)@ == if out { old(prefix)@ + input@.skip(8) } else { old(prefix)@ },
))]
pub(super) fn append(prefix: &mut Vec<u8>, input: &[u8], slot: usize, total: usize, limit: usize) -> bool {
    let Some(bytes) = decode(input, slot, total) else { return false; };
    if slot.checked_mul(WIDTH) != Some(prefix.len()) { return false; }
    if bytes.len() > limit || prefix.len() > limit - bytes.len() { return false; }
    prefix.extend_from_slice(bytes);
    true
}

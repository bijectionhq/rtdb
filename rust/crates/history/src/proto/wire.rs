//! Field framing shared by schema admission and restore. Readers allow nonminimal varints.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Field<'a> {
    Number(u64),
    Bytes(&'a [u8]),
    Other,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Field<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self {
        Self::Bytes(b) => out == Ok(b),
        _ => out is Err,
    }))]
    pub(crate) fn bytes(self) -> Result<&'a [u8], &'static str> {
        match self { Self::Bytes(b) => Ok(b), _ => Err("Expected a length-delimited field") }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self {
        Self::Number(n) => out == Ok(n),
        _ => out is Err,
    }))]
    pub(super) fn number(self) -> Result<u64, &'static str> {
        match self { Self::Number(n) => Ok(n), _ => Err("Expected a varint field") }
    }
}

pub(super) enum Digit {
    More(u64, u8),
    Last(u64),
    Overflow,
}

/// The tenth byte has room for only the high bit of the result.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Overflow <==> index > 9 || (index == 9 && byte > 1),
        out is More <==> index < 9 && byte >= 128,
        out matches Digit::More(n, next) ==> next == index + 1 && n == (held | (((byte & 127u8) as u64) << ((index * 7) as u8))),
        out matches Digit::Last(n) ==> n == (held | (((byte & 127u8) as u64) << ((index * 7) as u8))),
))]
pub(super) fn digit(held: u64, byte: u8, index: u8) -> Digit {
    if index > 9 || (index == 9 && byte > 1) { return Digit::Overflow; }
    let n = held | (u64::from(byte & 127) << (index * 7));
    if byte < 128 { Digit::Last(n) } else { Digit::More(n, index + 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> key < 8,
    out matches Some(pair) ==> pair.0 == (key >> 3u32) && pair.1 == (key & 7u32),
))]
pub(super) fn field_key(key: u32) -> Option<(u32, u32)> {
    if key < 8 { None } else { Some((key >> 3, key & 7)) }
}

pub(super) enum Wire {
    Varint,
    Skip(usize),
    Delimited,
    Group(u8),
    Invalid,
}

/// End-group is only legal as the terminator consumed by the enclosing group.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Varint <==> kind == 0,
    out == Wire::Skip(8) <==> kind == 1,
    out is Delimited <==> kind == 2,
    out is Group <==> kind == 3 && depth > 0,
    out matches Wire::Group(child) ==> child + 1 == depth,
    out == Wire::Skip(4) <==> kind == 5,
    out is Invalid <==> kind == 4 || kind > 5 || (kind == 3 && depth == 0),
))]
pub(super) fn wire_type(kind: u32, depth: u8) -> Wire {
    match kind {
        0 => Wire::Varint,
        1 => Wire::Skip(8),
        2 => Wire::Delimited,
        3 if depth > 0 => Wire::Group(depth - 1),
        5 => Wire::Skip(4),
        _ => Wire::Invalid,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> child == tag && kind == 4))]
pub(super) fn closes_group(tag: u32, child: u32, kind: u32) -> bool {
    kind == 4 && child == tag
}

//! Options, claim bytes, cover use and posting keys of a spatial index.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an index option comes to.
pub(crate) enum OptionVerdict {
    Accepted,
    UnknownOption,
    NotText,
    UnknownEncoding,
}

/// The literals that a claim carries.
pub(crate) enum LiteralKind {
    Binary,
    Text,
    Number,
    Null,
}

/// What a posting stands for, by the byte after its place.
pub(crate) enum PostingKind {
    /// Its shape has no cover, so every read takes it.
    Residual,
    Covering,
    Corrupt,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn tag_of(kind: LiteralKind) -> u8 {
    match kind {
        LiteralKind::Binary => 0u8,
        LiteralKind::Text => 1u8,
        LiteralKind::Number => 2u8,
        LiteralKind::Null => 3u8,
    }
}

pub(crate) open spec fn kind_of(tag: u8) -> Option<LiteralKind> {
    if tag == 0 {
        Some(LiteralKind::Binary)
    } else if tag == 1 {
        Some(LiteralKind::Text)
    } else if tag == 2 {
        Some(LiteralKind::Number)
    } else if tag == 3 {
        Some(LiteralKind::Null)
    } else {
        None
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 < len <= 128),
))]
pub(crate) fn encoding_name_length(len: usize) -> bool {
    len > 0 && len <= 128
}

/// A spatial index stands over one stored column of the user.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (columns == 1 && !unnamed && !reserved),
))]
pub(crate) fn geometry_column(columns: usize, unnamed: bool, reserved: bool) -> bool {
    columns == 1 && !unnamed && !reserved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is UnknownOption <==> !encoding,
        out is NotText <==> encoding && !text,
        out is UnknownEncoding <==> encoding && text && !registered,
))]
pub(crate) fn option_verdict(encoding: bool, text: bool, registered: bool) -> OptionVerdict {
    if !encoding {
        OptionVerdict::UnknownOption
    } else if !text {
        OptionVerdict::NotText
    } else if !registered {
        OptionVerdict::UnknownEncoding
    } else {
        OptionVerdict::Accepted
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tag_of(kind),
))]
pub(crate) fn literal_tag(kind: LiteralKind) -> u8 {
    match kind {
        LiteralKind::Binary => 0,
        LiteralKind::Text => 1,
        LiteralKind::Number => 2,
        LiteralKind::Null => 3,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == kind_of(tag),
))]
pub(crate) fn literal_kind(tag: u8) -> Option<LiteralKind> {
    match tag {
        0 => Some(LiteralKind::Binary),
        1 => Some(LiteralKind::Text),
        2 => Some(LiteralKind::Number),
        3 => Some(LiteralKind::Null),
        _ => None,
    }
}

/// Whether a `spatial_match` call of so many arguments names a radius. None if it is no such call.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(false) <==> arguments == 3,
        out == Some(true) <==> arguments == 4,
))]
pub(crate) fn names_radius(arguments: usize) -> Option<bool> {
    if arguments == 3 {
        Some(false)
    } else if arguments == 4 {
        Some(true)
    } else {
        None
    }
}

/// A search for the nearest shapes grows its own rings, so no fixed cover bounds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bounded && !nearest),
))]
pub(crate) fn coverable(bounded: bool, nearest: bool) -> bool {
    bounded && !nearest
}

/// SQL equality cannot hold on null. Mixed families and bounds such as
/// signed zero need exact SQL comparison even when their atoms differ.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !null && (comparable ==> equal),
))]
pub(crate) fn may_equal(null: bool, comparable: bool, equal: bool) -> bool {
    !null && (!comparable || equal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Residual <==> marker == residual,
        out is Covering <==> marker != residual && marker == covering,
))]
pub(crate) fn posting_kind(marker: u8, residual: u8, covering: u8) -> PostingKind {
    if marker == residual {
        PostingKind::Residual
    } else if marker == covering {
        PostingKind::Covering
    } else {
        PostingKind::Corrupt
    }
}

/// Whether a key or a claim was read to its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rest == 0),
))]
pub(crate) fn read_whole(rest: usize) -> bool {
    rest == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (matching || distance),
))]
pub(crate) fn registered_scalar(matching: bool, distance: bool) -> bool {
    matching || distance
}

//! Which layout a bound parameter without a reader of its own gets, and what fills its one row.
//!
//! `verification/verus/w36_c05_steps` mounts this file and `rust/crates/pg-codec` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::PgType;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who lays the parameter out.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Route {
    /// The number states its own precision and scale.
    Numeric,
    /// The members of an array decide the element type.
    Members,
    Column,
}

/// A binary value of fixed width.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Fixed {
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Bool,
}

/// What fills the one row of a typed column.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Cell {
    Floats,
    /// The text reader of the column type.
    Text,
    Fixed(Fixed),
    Bytes,
    /// Binary text is its own encoding.
    Utf8,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The types whose parameters are plain text.
pub(crate) open spec fn textual(ty: PgType) -> bool {
    ty is Default || ty is Null || ty is Text || ty is VarChar || ty is Keyword
}

pub(crate) open spec fn floats(ty: PgType) -> bool {
    ty is Float4s || ty is Float8s
}

pub(crate) open spec fn width(ty: PgType) -> Option<Fixed> {
    match ty {
        PgType::Int2 => Some(Fixed::Int2),
        PgType::Int4 => Some(Fixed::Int4),
        PgType::Int8 => Some(Fixed::Int8),
        PgType::Float4 => Some(Fixed::Float4),
        PgType::Float8 => Some(Fixed::Float8),
        PgType::Bool => Some(Fixed::Bool),
        _ => None,
    }
}

/// The type of the column that is known before the value is read.
pub(crate) open spec fn stated(ty: PgType, text: bool) -> Option<PgType> {
    if textual(ty) {
        Some(PgType::Text)
    } else if width(ty) is Some || floats(ty) || (!text && ty is Bytes) {
        Some(ty)
    } else {
        None
    }
}

pub(crate) open spec fn filled(ty: PgType, text: bool) -> Cell {
    if floats(ty) {
        Cell::Floats
    } else if text {
        Cell::Text
    } else {
        match width(ty) {
            Some(fixed) => Cell::Fixed(fixed),
            None => if ty is Bytes { Cell::Bytes } else { Cell::Utf8 },
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Numeric <==> ty is Numeric,
    out is Members <==> ty is Int4s || ty is Int8s || ty is Texts,
))]
pub(crate) fn route(ty: PgType) -> Route {
    match ty {
        PgType::Numeric => Route::Numeric,
        PgType::Int4s | PgType::Int8s | PgType::Texts => Route::Members,
        _ => Route::Column,
    }
}

/// The type of the parameter's column, where the declared type alone gives it. Otherwise the value does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stated(ty, text)))]
pub(crate) fn column_type(ty: PgType, text: bool) -> Option<PgType> {
    match ty {
        PgType::Default | PgType::Null | PgType::Text | PgType::VarChar | PgType::Keyword => Some(PgType::Text),
        PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Float4 | PgType::Float8 | PgType::Bool
        | PgType::Float4s | PgType::Float8s => Some(ty),
        PgType::Bytes => if text { None } else { Some(ty) },
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == width(ty)))]
pub(crate) fn fixed_of(ty: PgType) -> Option<Fixed> {
    match ty {
        PgType::Int2 => Some(Fixed::Int2),
        PgType::Int4 => Some(Fixed::Int4),
        PgType::Int8 => Some(Fixed::Int8),
        PgType::Float4 => Some(Fixed::Float4),
        PgType::Float8 => Some(Fixed::Float8),
        PgType::Bool => Some(Fixed::Bool),
        _ => None,
    }
}

/// What fills the row of a column that [`column_type`] gave.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == filled(ty, text)))]
pub(crate) fn cell_of(ty: PgType, text: bool) -> Cell {
    match ty {
        PgType::Float4s | PgType::Float8s => return Cell::Floats,
        _ => {}
    }
    if text {
        return Cell::Text;
    }
    match fixed_of(ty) {
        Some(fixed) => Cell::Fixed(fixed),
        None => match ty {
            PgType::Bytes => Cell::Bytes,
            _ => Cell::Utf8,
        },
    }
}

/// Whether a decoded value keeps more bytes than were reserved for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> retained > reserved))]
pub(crate) fn overdrawn(retained: usize, reserved: usize) -> bool {
    retained > reserved
}

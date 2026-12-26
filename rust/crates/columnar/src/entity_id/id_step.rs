//! Which cells hold an entity id, and as what kind of id each one is read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The logical type of an id column, as far as it tells one kind of id from another.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum IdType {
    Utf8,
    Keyword,
    Signed,
    Unsigned,
    Binary,
    Uuid,
    Other,
}

/// What stands in the cell.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CellForm {
    Text,
    Integer,
    Bytes,
    /// This number of bytes, which is the same in each cell of the column.
    Fixed(usize),
    Other,
}

/// The kind of id that a cell is read as.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Leg {
    String,
    Keyword,
    Integer,
    Binary,
    Uuid,
}

/// What a reader does with a cell that lies in its array.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CellTurn {
    /// The cell is in a part of the column.
    Descend,
    Refuse,
    Take,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An integer is an id where its cell has the width of its type. An unsigned one is an id only while a query runs.
pub(super) open spec fn integral(ty: IdType, same_width: bool, execution: bool) -> bool {
    same_width && (ty is Signed || (ty is Unsigned && execution))
}

/// The kind of id that a cell of this type is, if it is one. Plain bytes are an id only for a caller that may own them.
pub(super) open spec fn kind(ty: IdType, cell: CellForm, same_width: bool, execution: bool, owned: bool) -> Option<Leg> {
    match (ty, cell) {
        (IdType::Utf8, CellForm::Text) => Some(Leg::String),
        (IdType::Keyword, CellForm::Text) => Some(Leg::Keyword),
        (_, CellForm::Integer) => if integral(ty, same_width, execution) { Some(Leg::Integer) } else { None },
        (IdType::Binary, CellForm::Bytes) => if owned { Some(Leg::Binary) } else { None },
        (IdType::Uuid, CellForm::Fixed(length)) => if length == 16 { Some(Leg::Uuid) } else { None },
        _ => None,
    }
}

}

/// Whether a row lies in its array, and the array is of the type that its field states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> row < rows && same_type))]
pub(super) fn cell_stands(row: usize, rows: usize, same_type: bool) -> bool {
    row < rows && same_type
}

/// A part is followed before its cell is judged, since a union has no null of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Descend <==> in_part,
    out is Refuse <==> !in_part && null,
))]
pub(super) fn cell_turn(in_part: bool, null: bool) -> CellTurn {
    if in_part { CellTurn::Descend } else if null { CellTurn::Refuse } else { CellTurn::Take }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kind(ty, CellForm::Text, false, false, false)))]
pub(super) fn text_leg(ty: IdType) -> Option<Leg> {
    match ty {
        IdType::Utf8 => Some(Leg::String),
        IdType::Keyword => Some(Leg::Keyword),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> integral(ty, same_width, execution)))]
pub(super) fn is_integral(ty: IdType, same_width: bool, execution: bool) -> bool {
    same_width && match ty {
        IdType::Signed => true,
        IdType::Unsigned => execution,
        _ => false,
    }
}

/// Whether so many bytes are a UUID.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ty is Uuid && length == 16))]
pub(super) fn is_uuid(ty: IdType, length: usize) -> bool {
    match ty {
        IdType::Uuid => length == 16,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ty is Binary && owned))]
pub(super) fn is_binary(ty: IdType, owned: bool) -> bool {
    match ty {
        IdType::Binary => owned,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kind(ty, cell, same_width, execution, owned)))]
pub(super) fn leg(ty: IdType, cell: CellForm, same_width: bool, execution: bool, owned: bool) -> Option<Leg> {
    match cell {
        CellForm::Text => text_leg(ty),
        CellForm::Integer => if is_integral(ty, same_width, execution) { Some(Leg::Integer) } else { None },
        CellForm::Bytes => if is_binary(ty, owned) { Some(Leg::Binary) } else { None },
        CellForm::Fixed(length) => if is_uuid(ty, length) { Some(Leg::Uuid) } else { None },
        CellForm::Other => None,
    }
}

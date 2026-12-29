//! The three bytes that name an ordered family in an access claim.
//! Decimal precision and signed scale occupy the two bytes that other families must leave zero.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Family {
    Bool,
    Integer,
    Text,
    Binary,
    Uuid,
    Day,
    InstantMicros,
    Float,
    Decimal128(u8, i8),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn written(family: Family) -> (u8, u8, u8) {
    match family {
        Family::Bool => (0, 0, 0),
        Family::Integer => (1, 0, 0),
        Family::Text => (2, 0, 0),
        Family::Binary => (3, 0, 0),
        Family::Uuid => (4, 0, 0),
        Family::Day => (5, 0, 0),
        Family::InstantMicros => (6, 0, 0),
        Family::Float => (7, 0, 0),
        Family::Decimal128(p, s) => (8, p, s as u8),
    }
}

pub open spec fn reading(bytes: (u8, u8, u8)) -> Option<Family> {
    match bytes {
        (0, 0, 0) => Some(Family::Bool),
        (1, 0, 0) => Some(Family::Integer),
        (2, 0, 0) => Some(Family::Text),
        (3, 0, 0) => Some(Family::Binary),
        (4, 0, 0) => Some(Family::Uuid),
        (5, 0, 0) => Some(Family::Day),
        (6, 0, 0) => Some(Family::InstantMicros),
        (7, 0, 0) => Some(Family::Float),
        (8, p, s) => Some(Family::Decimal128(p, s as i8)),
        _ => None,
    }
}

pub proof fn reads_back(family: Family)
    ensures reading(written(family)) == Some(family),
{
    if let Family::Decimal128(_, scale) = family {
        assert((scale as u8) as i8 == scale) by (bit_vector);
    }
}

pub proof fn canonical(bytes: (u8, u8, u8))
    ensures reading(bytes) matches Some(family) ==> written(family) == bytes,
{
    let scale = bytes.2;
    assert((scale as i8) as u8 == scale) by (bit_vector);
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Family {
    /// The family as an access claim carries it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures (out@[0], out@[1], out@[2]) == written(self),
    ))]
    pub fn code(self) -> [u8; 3] {
        match self {
            Self::Bool => [0, 0, 0],
            Self::Integer => [1, 0, 0],
            Self::Text => [2, 0, 0],
            Self::Binary => [3, 0, 0],
            Self::Uuid => [4, 0, 0],
            Self::Day => [5, 0, 0],
            Self::InstantMicros => [6, 0, 0],
            Self::Float => [7, 0, 0],
            Self::Decimal128(precision, scale) => [8, precision, scale as u8],
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == reading((code@[0], code@[1], code@[2])),
    ))]
    pub fn of_code(code: [u8; 3]) -> Option<Self> {
        Some(match (code[0], code[1], code[2]) {
            (0, 0, 0) => Self::Bool,
            (1, 0, 0) => Self::Integer,
            (2, 0, 0) => Self::Text,
            (3, 0, 0) => Self::Binary,
            (4, 0, 0) => Self::Uuid,
            (5, 0, 0) => Self::Day,
            (6, 0, 0) => Self::InstantMicros,
            (7, 0, 0) => Self::Float,
            (8, precision, scale) => Self::Decimal128(precision, scale as i8),
            _ => return None,
        })
    }
}

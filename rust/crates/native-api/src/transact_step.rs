//! What a request says of its indexes, cells and valid times, over the forms that `transact` reads of the wire.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The kind of index that a request names.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind { Unspecified, Ordered, Search, Spatial, Vector }

/// The options that a request gives for an index.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Options { None, Search, Vector }

/// An index that is kept beside the rows.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side { Search, Spatial, Vector }

/// What a request declares with an index.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexPlan {
    Ordered,
    Side(Side),
    /// It names no kind.
    Unsupported,
    /// The options are those of another kind.
    Mismatched,
}

/// The valid time that the columns of a row say.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowTime {
    Unsaid,
    From,
    /// It says an end and no start.
    EndAlone,
}

/// A valid-time bound as a request says it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Said {
    Micros(i64),
    /// This far from the time of the transaction.
    Offset(i64),
    /// The first instant for a start, the last one for an end.
    Edge,
}

/// A valid-time bound as the writer takes it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bound { Instant(i64), Transaction(i64) }

/// A value that stands for a valid-time bound.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Literal {
    Micros(i64),
    /// A zoned timestamp, by the microsecond that holds it. None where that is out of range.
    Zoned(Option<i64>),
    Other,
}

/// The instant that a value names.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Instant { At(i64), OutOfRange, Unnamed }

#[cfg(verus_keep_ghost)]
verus! {

/// The options that an index of the kind takes. None where the kind says nothing.
pub open spec fn takes(kind: Kind) -> Option<Options> {
    match kind {
        Kind::Unspecified => None,
        Kind::Ordered | Kind::Spatial => Some(Options::None),
        Kind::Search => Some(Options::Search),
        Kind::Vector => Some(Options::Vector),
    }
}

pub open spec fn stands_beside(kind: Kind, side: Side) -> bool {
    match side {
        Side::Search => kind is Search,
        Side::Spatial => kind is Spatial,
        Side::Vector => kind is Vector,
    }
}

}

/// The bytes that reading a schema may take, eight for each byte of its message.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        length * 8 <= usize::MAX ==> out == Some((length * 8) as usize),
        length * 8 > usize::MAX ==> out is None,
))]
pub(super) fn schema_bytes(length: usize) -> Option<usize> {
    length.checked_mul(8)
}

/// Whether each field of a schema kept a column of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> columns != fields))]
pub(super) fn columns_match(columns: usize, fields: usize) -> bool {
    columns == fields
}

/// What a request declares with an index of this kind and these options.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unsupported <==> takes(kind) is None,
        out is Mismatched <==> (takes(kind) is Some && takes(kind) != Some(options)),
        out is Ordered ==> kind is Ordered,
        out matches IndexPlan::Side(side) ==> stands_beside(kind, side),
))]
pub(super) fn index_plan(kind: Kind, options: Options) -> IndexPlan {
    match (kind, options) {
        (Kind::Unspecified, _) => IndexPlan::Unsupported,
        (Kind::Ordered, Options::None) => IndexPlan::Ordered,
        (Kind::Search, Options::Search) => IndexPlan::Side(Side::Search),
        (Kind::Spatial, Options::None) => IndexPlan::Side(Side::Spatial),
        (Kind::Vector, Options::Vector) => IndexPlan::Side(Side::Vector),
        (Kind::Ordered, Options::Search | Options::Vector)
        | (Kind::Search, Options::None | Options::Vector)
        | (Kind::Spatial, Options::Search | Options::Vector)
        | (Kind::Vector, Options::None | Options::Search) => IndexPlan::Mismatched,
    }
}

/// The valid time that a row says, by which of its two columns it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is From <==> from, out is EndAlone <==> (!from && to),
))]
pub(super) fn row_time(from: bool, to: bool) -> RowTime {
    if from {
        RowTime::From
    } else if to {
        RowTime::EndAlone
    } else {
        RowTime::Unsaid
    }
}

/// The end of a row's valid time. A row that names none is valid to the last instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures to matches Some(said) ==> out == said, to is None ==> out == Said::Edge,
))]
pub(super) fn end_of(to: Option<Said>) -> Said {
    match to {
        Some(said) => said,
        None => Said::Edge,
    }
}

/// The bound that a request says, where `edge` is the first or the last instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match said {
        Said::Micros(at) => Bound::Instant(at),
        Said::Offset(offset) => Bound::Transaction(offset),
        Said::Edge => Bound::Instant(edge),
    },
))]
pub(super) fn bound(said: Said, edge: i64) -> Bound {
    match said {
        Said::Micros(at) => Bound::Instant(at),
        Said::Offset(offset) => Bound::Transaction(offset),
        Said::Edge => Bound::Instant(edge),
    }
}

/// Put columns may omit the end. A delete supplies both bounds explicitly.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == match from {
        Said::Micros(at) => Bound::Instant(at),
        Said::Offset(offset) => Bound::Transaction(offset),
        Said::Edge => Bound::Instant(first),
    },
    out.1 == match to {
        Some(Said::Micros(at)) => Bound::Instant(at),
        Some(Said::Offset(offset)) => Bound::Transaction(offset),
        Some(Said::Edge) | None => Bound::Instant(last),
    },
))]
pub(super) fn interval_step(from: Said, to: Option<Said>, first: i64, last: i64) -> (Bound, Bound) {
    (bound(from, first), bound(end_of(to), last))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn interval_edges_bracket_absolute_and_relative_times() {
    assert_eq!(interval_step(Said::Edge, None, -9, 9), (Bound::Instant(-9), Bound::Instant(9)));
    assert_eq!(interval_step(Said::Offset(1), Some(Said::Micros(4)), -9, 9), (Bound::Transaction(1), Bound::Instant(4)));
}

/// The instant that a value names. A timestamp without a zone names none, and neither does any other value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        literal matches Literal::Micros(at) ==> out == Instant::At(at),
        literal matches Literal::Zoned(Some(at)) ==> out == Instant::At(at),
        out is OutOfRange <==> literal == Literal::Zoned(None),
        out is Unnamed <==> literal is Other,
))]
pub(super) fn instant(literal: Literal) -> Instant {
    match literal {
        Literal::Micros(at) => Instant::At(at),
        Literal::Zoned(Some(at)) => Instant::At(at),
        Literal::Zoned(None) => Instant::OutOfRange,
        Literal::Other => Instant::Unnamed,
    }
}

/// Whether a batch is one cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (rows != 1 || columns != 1)))]
pub(super) fn one_cell(rows: usize, columns: usize) -> bool {
    rows == 1 && columns == 1
}

/// Whether a constraint states an expression, by the bytes of its text.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> bytes == 0))]
pub(super) fn states_expression(bytes: usize) -> bool {
    bytes > 0
}

/// The index of a guard as the reply can say it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        index <= u32::MAX ==> out == Some(index as u32),
        index > u32::MAX ==> out is None,
))]
pub(super) fn wire_index(index: usize) -> Option<u32> {
    if index <= u32::MAX as usize { Some(index as u32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum Phase { Before, After, Missing, Unknown }

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum ConstraintError { Expression, Missing }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires before != after, before != unspecified, after != unspecified,
    ensures
        out is Before <==> code == before,
        out is After <==> code == after,
        out is Missing <==> code == unspecified,
        out is Unknown <==> code != before && code != after && code != unspecified,
))]
pub(super) fn phase(code: i32, before: i32, after: i32, unspecified: i32) -> Phase {
    if code == before { Phase::Before }
    else if code == after { Phase::After }
    else if code == unspecified { Phase::Missing }
    else { Phase::Unknown }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures bytes > 0 ==> out == Err(ConstraintError::Expression),
        bytes == 0 && change == None ==> out == Err(ConstraintError::Missing),
        change matches Some(value) ==> (bytes == 0 ==> out == Ok(value)),
))]
pub(super) fn constraint_change<T>(bytes: usize, change: Option<T>) -> Result<T, ConstraintError> {
    if states_expression(bytes) { return Err(ConstraintError::Expression); }
    match change { Some(value) => Ok(value), None => Err(ConstraintError::Missing) }
}

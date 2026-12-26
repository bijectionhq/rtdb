//! What the search and vector scalars answer for their arguments, before any text is analyzed or any vector is read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the arguments of a call are read.
#[derive(Clone, Copy)]
pub(super) enum Shape {
    /// The operands alone, for the simple analyzer.
    Bare,
    /// The operands, and the name of an analyzer after them.
    Analyzed,
    /// Too few arguments, or too many.
    Misshapen,
}

/// What an argument holds.
#[derive(Clone, Copy)]
pub(super) enum Held {
    Null,
    Text,
    Other,
}

/// What a call answers for its arguments.
#[derive(Clone, Copy)]
pub(super) enum Answer {
    /// What the texts say.
    Evaluated,
    Null,
    /// The query is no text.
    Refused,
}

/// Where a candidate count stands against its bound.
#[derive(Clone, Copy)]
pub(super) enum Rank {
    Admitted(i64),
    /// More candidates than the bound allows.
    Beyond,
    /// The bound allows the count, and the type of the answer does not hold it.
    TooWide,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a query answers beside a document. A null on either side is null, and a query must be a text before the kind of the
/// document counts.
pub(super) open spec fn answered(document: Held, query: Held) -> Answer {
    if document is Null || query is Null { Answer::Null }
    else if query is Other { Answer::Refused }
    else if document is Text { Answer::Evaluated }
    else { Answer::Null }
}

/// How many arguments a call of this shape has, with `operands` of them before the analyzer.
pub(super) open spec fn arity(shape: Shape, operands: int) -> int {
    if shape is Analyzed { operands + 1 } else { operands }
}

}

/// How a call of `arguments` arguments is read, where `operands` of them are required.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !(out is Misshapen) ==> arguments == arity(out, operands as int),
        out is Misshapen <==> (arguments < operands || arguments > operands + 1),
))]
pub(super) fn shape(arguments: usize, operands: usize) -> Shape {
    if arguments < operands {
        Shape::Misshapen
    } else if arguments == operands {
        Shape::Bare
    } else if arguments - operands == 1 {
        Shape::Analyzed
    } else {
        Shape::Misshapen
    }
}

/// Where the analyzer of a call stands, which is the last argument, if the call names one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(at) ==> at == operands && at + 1 == arguments,
        out is None <==> arguments != operands + 1,
))]
pub(super) fn analyzer_place(arguments: usize, operands: usize) -> Option<usize> {
    match shape(arguments, operands) {
        Shape::Analyzed => Some(operands),
        Shape::Bare | Shape::Misshapen => None,
    }
}

/// What a call answers for a document and a query.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answered(document, query)))]
pub(super) fn match_answer(document: Held, query: Held) -> Answer {
    match (document, query) {
        (Held::Null, _) | (_, Held::Null) => Answer::Null,
        (_, Held::Other) => Answer::Refused,
        (Held::Text, Held::Text) => Answer::Evaluated,
        (Held::Other, Held::Text) => Answer::Null,
    }
}

/// What a call answers for a document alone. One that is no text has no tokens to count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Evaluated <==> document is Text, !(out is Refused),
))]
pub(super) fn document_answer(document: Held) -> Answer {
    match document {
        Held::Text => Answer::Evaluated,
        Held::Null | Held::Other => Answer::Null,
    }
}

/// What a call answers for a query alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Evaluated <==> query is Text,
        out is Null <==> query is Null,
        out is Refused <==> query is Other,
))]
pub(super) fn query_answer(query: Held) -> Answer {
    match query {
        Held::Text => Answer::Evaluated,
        Held::Null => Answer::Null,
        Held::Other => Answer::Refused,
    }
}

/// Whether two vectors have one cosine: they have a component, and as many as each other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (left != right || left == 0 || right == 0),
))]
pub(super) fn comparable(left: usize, right: usize) -> bool {
    left == right && left != 0
}

/// Whether the f32 kernel takes a probe of this many components.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (components == 0 || components > 4096),
))]
pub(super) fn probe_admitted(components: usize) -> bool {
    1 <= components && components <= 4096
}

/// A number that counts something, which is not negative.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (number matches Some(n) && n >= 0),
        out is Some ==> out == number,
))]
pub(super) fn count_of(number: Option<i128>) -> Option<i128> {
    match number {
        Some(n) => if n >= 0 { Some(n) } else { None },
        None => None,
    }
}

/// Where `count` candidates stand against `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count >= 0,
    ensures
        out matches Rank::Admitted(admitted) ==> admitted == count && count <= limit,
        out is Beyond <==> count > limit,
        out is TooWide <==> count <= limit && count > i64::MAX,
))]
pub(super) fn rank(count: i128, limit: i128) -> Rank {
    if count > limit {
        Rank::Beyond
    } else if count <= 9_223_372_036_854_775_807 {
        Rank::Admitted(count as i64)
    } else {
        Rank::TooWide
    }
}

/// Whether a term that occurs `count` times is in the document.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> count == 0))]
pub(super) fn occurs(count: u32) -> bool {
    count > 0
}

/// Whether each text of a corpus has an id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> ids != bodies))]
pub(super) fn paired(ids: usize, bodies: usize) -> bool {
    ids == bodies
}

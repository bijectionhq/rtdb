//! Which queries the wire can carry, and in what form their staged edits go.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};
use rtdb_read::filter::byte_match::{bytes_begin, same_bytes};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum JoinName<'a> {
    TextIndex(&'a [u8]),
    NearestOrigin(&'a [u8]),
    SpatialOrigin,
}

/// The row marker reserves one index name. The spatial marker reserves every
/// origin with that prefix, but an origin inside a tagged record only needs a value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> match field {
        JoinName::TextIndex(marker) => encode_utf8(name@) != marker@,
        JoinName::NearestOrigin(prefix) => !(prefix@.len() <= encode_utf8(name@).len()
            && encode_utf8(name@).subrange(0, prefix@.len() as int) == prefix@),
        JoinName::SpatialOrigin => encode_utf8(name@).len() > 0,
    },
    out matches Some(original) ==> original == name,
))]
pub(super) fn join_name_step<'a>(name: &'a str, field: JoinName<'_>) -> Option<&'a str> {
    let bytes = name.as_bytes();
    let allowed = match field {
        JoinName::TextIndex(marker) => !same_bytes(bytes, marker),
        JoinName::NearestOrigin(prefix) => !bytes_begin(bytes, prefix),
        JoinName::SpatialOrigin => !bytes.is_empty(),
    };
    if allowed { Some(name) } else { None }
}

/// A nearest join owns the continuation of its bounded left selection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (1 <= limit && limit <= maximum && !continued)
))]
pub(super) fn nearest_rows(limit: u32, maximum: u32, continued: bool) -> bool {
    !continued && limit != 0 && limit <= maximum
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum JoinSource<'a, R, K> {
    Rows { fields: R, limit: u32, continued: bool },
    Text(&'a str, K),
    Vector(K),
    Spatial(K),
    Other,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum JoinSelection<R, K> {
    Rows(R, u32),
    Rank(K),
    Reserved,
    Unsupported,
}

/// Ordered rows use a reserved text index and carry no cursor.
/// Only single rankings proceed to the ranking-specific page checks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match source {
        JoinSource::Rows { fields, limit, continued } =>
            if !continued && 1 <= limit && limit <= maximum {
                out == JoinSelection::Rows(fields, limit)
            } else { out is Unsupported },
        JoinSource::Text(name, rank) =>
            if encode_utf8(name@) == marker@ { out is Reserved }
            else { out == JoinSelection::Rank(rank) },
        JoinSource::Vector(rank) | JoinSource::Spatial(rank) => out == JoinSelection::Rank(rank),
        JoinSource::Other => out is Unsupported,
    },
))]
pub(super) fn join_selection_step<R, K>(
    source: JoinSource<'_, R, K>, maximum: u32, marker: &[u8],
) -> JoinSelection<R, K> {
    match source {
        JoinSource::Rows { fields, limit, continued } => {
            if nearest_rows(limit, maximum, continued) {
                JoinSelection::Rows(fields, limit)
            } else {
                JoinSelection::Unsupported
            }
        }
        JoinSource::Text(name, rank) => {
            if join_name_step(name, JoinName::TextIndex(marker)).is_some() {
                JoinSelection::Rank(rank)
            } else {
                JoinSelection::Reserved
            }
        }
        JoinSource::Vector(rank) | JoinSource::Spatial(rank) => JoinSelection::Rank(rank),
        JoinSource::Other => JoinSelection::Unsupported,
    }
}

/// Why a query cannot use a section continuation.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ContinuationFault {
    /// The query goes on from a cut, and no sealed position is of that cut.
    Unsealed,
    /// There is a sealed position, and the answer has no sections to page.
    Unpaged,
}

/// The payload admitted for the single staged field on the wire.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum StagedForm<R, S> {
    Nothing,
    Series(S),
    Rows(R),
    /// Edits of a series beside rows, which no form holds.
    Mixed,
}

pub(super) type SectionCut = ([u8; 16], u64);

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn unsealed(requested: Option<SectionCut>, authenticated: Option<SectionCut>) -> bool {
    requested is Some && requested != authenticated
}

}

/// A continuation needs a seal for the same database and position.
/// A mismatched seal takes precedence over an unpaged shape.
/// A paged query can resume from a supplied seal even without a separate requested cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match authenticated {
        None => out == if unsealed(requested, None) { Err(ContinuationFault::Unsealed) } else { Ok(None) },
        Some((cut, cursor)) => out == if unsealed(requested, Some(cut)) {
            Err(ContinuationFault::Unsealed)
        } else if !paged {
            Err(ContinuationFault::Unpaged)
        } else {
            Ok(Some(cursor))
        },
    },
))]
pub(super) fn continuation_step<S>(
    requested: Option<SectionCut>, authenticated: Option<(SectionCut, S)>, paged: bool,
) -> Result<Option<S>, ContinuationFault> {
    let Some(((sealed_database, sealed_position), cursor)) = authenticated else {
        return if requested.is_some() { Err(ContinuationFault::Unsealed) } else { Ok(None) };
    };
    if let Some((database, position)) = requested {
        let same_database = database == sealed_database;
        #[cfg(verus_keep_ghost)]
        proof! { if same_database { assert(database =~= sealed_database); } }
        if !same_database || position != sealed_position {
            return Err(ContinuationFault::Unsealed);
        }
    }
    if !paged {
        return Err(ContinuationFault::Unpaged);
    }
    Ok(Some(cursor))
}

/// Describe preserves the selected table only when encoding it would discard no other selection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if every_place && every_time && !(filtered || staged || goes_on) { Some(table) } else { None },
))]
pub(super) fn describe_table_step<T>(
    table: T, every_place: bool, every_time: bool, filtered: bool, staged: bool, goes_on: bool,
) -> Option<T> {
    if every_place && every_time && !filtered && !staged && !goes_on { Some(table) } else { None }
}

/// Omit an empty overlay and refuse mixed edits before either payload can be lost.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match rows {
        None => if series@.len() == 0 { out is Nothing } else { out == StagedForm::Series(series) },
        Some(original) => if series@.len() == 0 { out == StagedForm::Rows(original) } else { out is Mixed },
    },
))]
pub(super) fn staged_step<R, S>(rows: Option<R>, series: &[S]) -> StagedForm<R, &[S]> {
    match (rows, series.is_empty()) {
        (None, true) => StagedForm::Nothing,
        (None, false) => StagedForm::Series(series),
        (Some(original), true) => StagedForm::Rows(original),
        (Some(_), false) => StagedForm::Mixed,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ChangeFields<T> {
    Full,
    Ids,
    Columns(T),
}

/// A present column list carries the row envelope even when the list is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> fields is Ids,
    out.1 is Some <==> fields is Columns,
    fields matches ChangeFields::Columns(names) ==> out.1 == Some(names),
))]
pub(super) fn change_fields<T>(fields: ChangeFields<T>) -> (bool, Option<T>) {
    match fields {
        ChangeFields::Full => (false, None),
        ChangeFields::Ids => (true, None),
        ChangeFields::Columns(names) => (false, Some(names)),
    }
}

/// Fusion components own their predicates. Other data shapes use the request predicate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if fused { None } else { Some(predicate) },
))]
pub(super) fn outer_predicate<P>(fused: bool, predicate: P) -> Option<P> {
    if fused { None } else { Some(predicate) }
}

/// An instant series has a mandatory direction. Zero is never emitted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if descending { 2i32 } else { 1i32 },
))]
pub(super) fn series_direction(descending: bool) -> i32 {
    if descending { 2 } else { 1 }
}

/// Both fields are required. The zero tag means strictly after the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == Some(key),
    out.1 == if through { Some(1i32) } else { Some(0i32) },
))]
pub(super) fn keyset_bound_step<K>(key: K, through: bool) -> (Option<K>, Option<i32>) {
    (Some(key), Some(if through { 1 } else { 0 }))
}

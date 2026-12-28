//! Which queries the wire can carry, and in what form their staged edits go.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a query can go out with the sealed position of an earlier page.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Continuation {
    Stands,
    /// The query goes on from a cut, and no sealed position is of that cut.
    Unsealed,
    /// There is a sealed position, and the answer has no sections to page.
    Unpaged,
}

/// The form of staged edits.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum StagedForm {
    Nothing,
    Series,
    Rows,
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
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unsealed <==> unsealed(requested, authenticated),
        out is Unpaged <==> (!unsealed(requested, authenticated) && authenticated is Some && !paged),
        out is Stands <==> (!unsealed(requested, authenticated) && (authenticated is None || paged)),
))]
pub(super) fn continuation(requested: Option<SectionCut>, authenticated: Option<SectionCut>, paged: bool) -> Continuation {
    if let Some((database, position)) = requested {
        let Some((sealed_database, sealed_position)) = authenticated else { return Continuation::Unsealed };
        let same_database = database == sealed_database;
        #[cfg(verus_keep_ghost)]
        proof! { if same_database { assert(database =~= sealed_database); } }
        if !same_database || position != sealed_position {
            return Continuation::Unsealed;
        }
    }
    if authenticated.is_some() && !paged {
        Continuation::Unpaged
    } else {
        Continuation::Stands
    }
}

/// Whether a description asks for its table and nothing else. The wire has no field for the rest, which would be lost.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> every_place && every_time && !(filtered || staged || goes_on),
))]
pub(super) fn describes_alone(every_place: bool, every_time: bool, filtered: bool, staged: bool, goes_on: bool) -> bool {
    every_place && every_time && !filtered && !staged && !goes_on
}

/// The form of edits that are `empty` or not, of a `series`, and of `rows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> empty,
        out is Mixed <==> !empty && series && rows,
        out is Series <==> !empty && series && !rows,
        out is Rows <==> !empty && !series,
))]
pub(super) fn staged_form(empty: bool, series: bool, rows: bool) -> StagedForm {
    if empty {
        StagedForm::Nothing
    } else if !series {
        StagedForm::Rows
    } else if rows {
        StagedForm::Mixed
    } else {
        StagedForm::Series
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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum GuardFields<'a, G> {
    Predicate(G),
    Witnessed(G),
    Answer(G, &'a [u8]),
    Global,
}

/// Only an answer carries a recipe alongside its seal. Global guards stay in the embedded library.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> fields is Global,
    fields matches GuardFields::Answer(seal, recipe) ==> out == Some((seal, recipe)),
    fields matches GuardFields::Predicate(guard) ==> (out matches Some((g, r)) && g == guard && r@.len() == 0),
    fields matches GuardFields::Witnessed(seal) ==> (out matches Some((g, r)) && g == seal && r@.len() == 0),
))]
pub(super) fn guard_fields<G>(fields: GuardFields<'_, G>) -> Option<(G, &[u8])> {
    match fields {
        GuardFields::Predicate(guard) | GuardFields::Witnessed(guard) => Some((guard, &[])),
        GuardFields::Answer(seal, recipe) => Some((seal, recipe)),
        GuardFields::Global => None,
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

//! Canonical write-intent fields shared by row and Arrow encoders.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Bincode uses the variant order as the canonical tag.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub(crate) enum IntentVerb { Sql, Put, Insert, Patch, Delete, Erase }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ArrowDocumentWrite { Put, Insert, Patch }

/// Arrow and row documents use the same canonical verb for the same operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Put) <==> (write is Put),
    (out is Insert) <==> (write is Insert),
    (out is Patch) <==> (write is Patch),
))]
pub(crate) fn document_verb(write: ArrowDocumentWrite) -> IntentVerb {
    match write {
        ArrowDocumentWrite::Put => IntentVerb::Put,
        ArrowDocumentWrite::Insert => IntentVerb::Insert,
        ArrowDocumentWrite::Patch => IntentVerb::Patch,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn single(rows: int) -> bool {
    rows == 1
}

pub(crate) open spec fn fields<T>(verb: IntentVerb, from: Option<T>, to: Option<T>, count: usize)
    -> (IntentVerb, Option<T>, Option<T>, usize)
{
    (verb, from, to, count)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (zone, time, user),
))]
pub(crate) fn option_fields<Z, T, U>(zone: Z, time: Option<T>, user: Option<U>) -> (Z, Option<T>, Option<U>) {
    (zone, time, user)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match binding { Some((path, zone, _)) => Some((path, zone)), None => None },
))]
pub(crate) fn binding_fields<P, Z, R>(binding: Option<(P, Z, R)>) -> Option<(P, Z)> {
    match binding {
        Some((path, zone, _)) => Some((path, zone)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (IntentVerb::Sql, sql, binding),
))]
pub(crate) fn sql_header<S, B>(sql: S, binding: Option<B>) -> (IntentVerb, S, Option<B>) {
    (IntentVerb::Sql, sql, binding)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (true, types, rows),
))]
pub(crate) fn argument_header<T>(types: T, rows: usize) -> (bool, T, usize) {
    (true, types, rows)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.1 == table, (out.0, out.2, out.3, out.4) == fields(verb, from, to, count),
))]
pub(crate) fn document_header<K, T>(
    verb: IntentVerb, table: K, from: Option<T>, to: Option<T>, count: usize,
) -> (IntentVerb, K, Option<T>, Option<T>, usize) {
    (verb, table, from, to, count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (IntentVerb::Delete, table, from, to, ids),
))]
pub(crate) fn delete_fields<K, T, I>(
    table: K, from: Option<T>, to: Option<T>, ids: I,
) -> (IntentVerb, K, Option<T>, Option<T>, I) {
    (IntentVerb::Delete, table, from, to, ids)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (IntentVerb::Erase, table, ids),
))]
pub(crate) fn erase_fields<K, I>(table: K, ids: I) -> (IntentVerb, K, I) {
    (IntentVerb::Erase, table, ids)
}

#[allow(clippy::indexing_slicing, reason = "The length check proves the index is in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> single(rows@.len() as int),
        out matches Some(row) ==> *row == rows@[0],
))]
pub(crate) fn one_document<T>(rows: &[T]) -> Option<&T> {
    if rows.len() == 1 { Some(&rows[0]) } else { None }
}

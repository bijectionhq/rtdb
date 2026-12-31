//! Ordered layout comparisons and retained bytes for a live schema declaration.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::byte_sum::ByteSum;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::byte_sum::addressable;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A zip alone would miss trailing struct fields or union legs on either side.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left == right)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.sameExtent
pub(super) fn same_arity(left: usize, right: usize) -> bool {
    left == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
pub(super) fn same_name(left: &[u8], right: &[u8]) -> bool {
    let equal = left == right;
    #[cfg(verus_keep_ghost)]
    proof! {
        if equal { assert(left@ =~= right@); }
        if left@ == right@ { assert(equal); }
    }
    equal
}

/// What the outside of a column type says about absorbing another one.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Layout<S, L, F, T> {
    Nothing,
    Null,
    Scalar(S),
    List(L),
    Struct(F),
    /// An optional type and the type it wraps. It is `plain` where it wraps a scalar, a list or a struct.
    Optional { value: T, plain: bool },
    /// A union or a run-end encoding.
    Mixed,
}

/// What decides whether joining another type into a column type gives that column type back.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Absorption<S, L, F, T> {
    Always,
    Never,
    /// The column type has no encoding at any depth, which a join would take off.
    IfUnencoded,
    Scalars(S, S),
    Lists(L, L),
    Structs(F, F),
    /// The wrapped type absorbs this one.
    Values(T, T),
    /// Only the join itself tells.
    Joined,
}

/// How to decide whether the column type laid out as `table` absorbs the type `other`, laid out as `appended`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is IfUnencoded <==> appended is Nothing
        || (appended is Null && (table matches Layout::Optional { plain, .. } && plain)),
    out is Joined <==> !(appended is Nothing) && (table is Mixed || appended is Mixed
        || (table matches Layout::Optional { plain, .. } && !plain)),
    out is Always <==> table is Null && appended is Null,
    out is Scalars <==> table is Scalar && appended is Scalar,
    out is Lists <==> table is List && appended is List,
    out is Structs <==> table is Struct && appended is Struct,
    out is Values <==> (table matches Layout::Optional { plain, .. } && plain)
        && (appended is Scalar || appended is List || appended is Struct || appended is Optional),
    out matches Absorption::Scalars(left, right) ==> table == Layout::<S, L, F, T>::Scalar(left)
        && appended == Layout::<S, L, F, T>::Scalar(right),
    out matches Absorption::Lists(left, right) ==> table == Layout::<S, L, F, T>::List(left)
        && appended == Layout::<S, L, F, T>::List(right),
    out matches Absorption::Structs(left, right) ==> table == Layout::<S, L, F, T>::Struct(left)
        && appended == Layout::<S, L, F, T>::Struct(right),
    out matches Absorption::Values(left, right) ==> {
        &&& (table matches Layout::Optional { value, .. } && value == left)
        &&& (appended matches Layout::Optional { value, .. } ==> value == right)
        &&& (!(appended is Optional) ==> right == other)
    },
))]
pub(super) fn absorption<S, L, F, T>(table: Layout<S, L, F, T>, appended: Layout<S, L, F, T>, other: T) -> Absorption<S, L, F, T> {
    match (table, appended) {
        (_, Layout::Nothing) => Absorption::IfUnencoded,
        (Layout::Mixed, _) | (_, Layout::Mixed) | (Layout::Optional { plain: false, .. }, _) => Absorption::Joined,
        (Layout::Null, Layout::Null) => Absorption::Always,
        (Layout::Scalar(left), Layout::Scalar(right)) => Absorption::Scalars(left, right),
        (Layout::List(left), Layout::List(right)) => Absorption::Lists(left, right),
        (Layout::Struct(left), Layout::Struct(right)) => Absorption::Structs(left, right),
        (Layout::Optional { .. }, Layout::Null) => Absorption::IfUnencoded,
        (Layout::Optional { value, .. }, Layout::Optional { value: right, .. }) => Absorption::Values(value, right),
        (Layout::Optional { value, .. }, Layout::Scalar(_) | Layout::List(_) | Layout::Struct(_)) => Absorption::Values(value, other),
        (Layout::Nothing | Layout::Null | Layout::Scalar(_) | Layout::List(_) | Layout::Struct(_), _) => Absorption::Never,
    }
}

/// Both layouts may be live during replacement. Include the field name and the fixed declaration allowance.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == addressable((current as nat + prior as nat + name as nat + 512) * 8),
))]
pub(super) fn document_charge(current: usize, prior: usize, name: usize) -> Option<usize> {
    let retained = ByteSum::of(current).plus(prior).plus(name).plus(512);
    let total = retained.times(8);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(retained.stands_for(current as nat + prior as nat + name as nat + 512));
        assert(total.stands_for((current as nat + prior as nat + name as nat + 512) * 8));
    }
    total.get()
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn declared_layouts_charge_the_old_and_new_types_up_to_the_last_whole_reservation() {
        let last = usize::MAX / 8;
        assert_eq!(document_charge(last - 519, 4, 3), Some(last * 8));
        assert_eq!(document_charge(last - 519, 5, 3), None);
        assert_eq!(document_charge(1, usize::MAX, 1), None);
        assert_eq!(document_charge(0, 0, usize::MAX), None);
    }

    #[test]
    fn a_matching_prefix_does_not_identify_a_layout_or_a_field() {
        assert!(same_arity(0, 0));
        assert!(!same_arity(2, 1));
        assert!(!same_arity(1, 2));
        assert!(same_name(b"id", b"id"));
        assert!(!same_name(b"id", b"ix"));
        assert!(!same_name(b"id", b"iid"));
    }
}

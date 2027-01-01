//! Point-selection budgets and the time coverage of row claims.

use std::cmp::Ordering;
use self::Restriction::{Places, Rows, Unbounded};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Routing demand declared by each entry in [`crate::SystemCatalog`] for [`crate::access::ScanKeys`].
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum PlaceDemand {
    /// Reads only the catalog/home partition.
    Home,
    /// Lists every partition of the database.
    EveryPlace,
}

/// Reading one storage inventory precludes narrowing the statement to the home partition.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is EveryPlace <==> (prior == Some(PlaceDemand::EveryPlace) || next is EveryPlace),
    out is Home <==> (prior != Some(PlaceDemand::EveryPlace) && next is Home),
))]
pub(crate) fn system_demand(prior: Option<PlaceDemand>, next: PlaceDemand) -> PlaceDemand {
    match prior {
        Some(PlaceDemand::EveryPlace) => PlaceDemand::EveryPlace,
        Some(PlaceDemand::Home) | None => next,
    }
}

/// A side-index claim determines the path even when point restrictions remain on the scan.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanPath {
    Full,
    Points,
    Claimed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Claimed <==> claimed,
    out is Points <==> (!claimed && points),
    out is Full <==> (!claimed && !points),
))]
pub(crate) fn scan_path(claimed: bool, points: bool) -> ScanPath {
    if claimed { ScanPath::Claimed } else if points { ScanPath::Points } else { ScanPath::Full }
}

/// Explicit row keys already encode their place on a partitioned table.
/// Otherwise the locality column determines which predicate supplies places.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ScanRoute<'a, T> {
    Points { keys: T, home: bool },
    Home,
    ById,
    ByColumn(&'a str),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match points {
        Some(keys) => ScanRoute::Points { keys, home: locality is None },
        None => match locality {
            None => ScanRoute::Home,
            Some(name) => if name@ == "_id"@ { ScanRoute::ById } else { ScanRoute::ByColumn(name) },
        },
    },
))]
pub(crate) fn scan_route<T>(points: Option<T>, locality: Option<&str>) -> ScanRoute<'_, T> {
    if let Some(keys) = points {
        return ScanRoute::Points { keys, home: locality.is_none() };
    }
    match locality {
        None => ScanRoute::Home,
        Some(name) if name == "_id" => ScanRoute::ById,
        Some(name) => ScanRoute::ByColumn(name),
    }
}

/// Maximum keys or places materialized by one table selection.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const SELECTION_LIMIT: usize = 4096;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((existing as nat) + (incoming as nat) <= 4096),
))]
// lean-link: plan_access = RTDB.Query.ReadAdmission.selectionFits
pub(crate) fn selection_fits(existing: usize, incoming: usize) -> bool {
    existing.saturating_add(incoming) <= SELECTION_LIMIT
}

/// An IN list constrains the requested column only in positive polarity and only as a whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!negated && requested && (prior as nat) + (incoming as nat) <= 4096),
))]
// lean-link: plan_access = RTDB.Query.ReadAdmission.pointList
pub(crate) fn point_list(negated: bool, requested: bool, prior: usize, incoming: usize) -> bool {
    !negated && requested && selection_fits(prior, incoming)
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PointClause<'a, T> {
    Equal((Option<u32>, &'a T), (Option<u32>, &'a T)),
    List { column: Option<u32>, negated: bool, values: &'a [T] },
    Array { column: u32, parameter: usize },
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PointRead<'a, T> { One(&'a T), Many(&'a [T]), Parameter(usize) }

/// One disjunct must bind the requested column in full.
/// A parameter list is charged when its length becomes known.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match clause {
        PointClause::Equal(left, right) => {
            if prior >= 4096 { None }
            else if left.0 == Some(requested) && right.0 is None { Some(PointRead::One(right.1)) }
            else if right.0 == Some(requested) && left.0 is None { Some(PointRead::One(left.1)) }
            else { None }
        },
        PointClause::List { column, negated, values } => {
            if column == Some(requested) && !negated && prior + values@.len() <= 4096 {
                Some(PointRead::Many(values))
            } else { None }
        },
        PointClause::Array { column, parameter } => {
            if column == requested { Some(PointRead::Parameter(parameter)) } else { None }
        },
    },
))]
pub(crate) fn point_read<'a, T>(requested: u32, prior: usize, clause: PointClause<'a, T>) -> Option<PointRead<'a, T>> {
    match clause {
        PointClause::Equal(left, right) => {
            if !selection_fits(prior, 1) { return None; }
            match (left, right) {
                ((Some(id), _), (None, value)) if id == requested => Some(PointRead::One(value)),
                ((None, value), (Some(id), _)) if id == requested => Some(PointRead::One(value)),
                _ => None,
            }
        }
        PointClause::List { column, negated, values } => {
            let matches_column = matches!(column, Some(id) if id == requested);
            if point_list(negated, matches_column, prior, values.len()) { Some(PointRead::Many(values)) } else { None }
        }
        PointClause::Array { column, parameter } => {
            if column == requested { Some(PointRead::Parameter(parameter)) } else { None }
        }
    }
}

/// A null array contributes no keys.
/// A present array must fit before any null elements are skipped.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ParameterArray<A, V> { Null, Cells(usize, A), Values(usize, V) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match array {
        ParameterArray::Null => Some(array),
        ParameterArray::Cells(count, _) | ParameterArray::Values(count, _) => {
            if prior + count <= 4096 { Some(array) } else { None }
        },
    },
))]
pub(crate) fn array_points<A, V>(prior: usize, array: ParameterArray<A, V>) -> Option<ParameterArray<A, V>> {
    match &array {
        ParameterArray::Null => Some(array),
        ParameterArray::Cells(count, _) | ParameterArray::Values(count, _) => {
            if selection_fits(prior, *count) { Some(array) } else { None }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((ids as nat) * (places as nat) <= 4096),
))]
// lean-link: plan_access = RTDB.Query.ReadAdmission.expansionFits
pub(crate) fn expansion_fits(ids: usize, places: usize) -> bool {
    ids.saturating_mul(places) <= SELECTION_LIMIT
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (0 < rows && rows <= 4096),
))]
// lean-link: plan_access = RTDB.Query.ReadAdmission.disjunctionFits
pub(crate) fn disjunction_fits(rows: usize) -> bool {
    rows != 0 && selection_fits(0, rows)
}

/// The places and, when bounded, the row keys a scan may visit.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Restriction<I, P> {
    Unbounded,
    Places(P),
    Rows { iids: I, places: P },
}

/// Keep both sets of places unless either scan is unrestricted.
/// A point restriction survives only when both scans supply one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unbounded <==> (left is Unbounded || right is Unbounded),
    out is Rows <==> (left is Rows && right is Rows),
    out matches Restriction::Rows { iids, places } ==> {
        &&& left == Restriction::Rows { iids: iids.0, places: places.0 }
        &&& right == Restriction::Rows { iids: iids.1, places: places.1 }
    },
    out matches Restriction::Places(places) ==> {
        &&& match left {
            Restriction::Places(p) | Restriction::Rows { places: p, .. } => p == places.0,
            Restriction::Unbounded => false,
        }
        &&& match right {
            Restriction::Places(p) | Restriction::Rows { places: p, .. } => p == places.1,
            Restriction::Unbounded => false,
        }
    },
))]
pub(crate) fn union_inputs<I, P>(left: Restriction<I, P>, right: Restriction<I, P>) -> Restriction<(I, I), (P, P)> {
    match (left, right) {
        (Unbounded, _) | (_, Unbounded) => Unbounded,
        (Rows { iids: a, places: p }, Rows { iids: b, places: q }) => Rows { iids: (a, b), places: (p, q) },
        (Places(p), Places(q) | Rows { places: q, .. }) | (Rows { places: p, .. }, Places(q)) => Places((p, q)),
    }
}

/// A locality restriction can be used without knowing the IDs, but never the reverse.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unbounded <==> (places is None || (places is Some && (places->0).0 > 4096)),
    out is Rows <==> (places is Some && (places->0).0 <= 4096 && ids is Some
        && (ids->0).0 * (places->0).0 <= 4096),
    out matches Restriction::Rows { iids, places: ps } ==> iids == (ids->0).1 && ps == (places->0).1,
    out matches Restriction::Places(ps) ==> ps == (places->0).1,
))]
pub(crate) fn locality_product<I, P>(ids: Option<(usize, I)>, places: Option<(usize, P)>) -> Restriction<I, P> {
    let Some((count, places)) = places else { return Restriction::Unbounded };
    if !selection_fits(0, count) { return Restriction::Unbounded; }
    if let Some((size, iids)) = ids {
        if expansion_fits(size, count) { return Restriction::Rows { iids, places }; }
    }
    Restriction::Places(places)
}

/// A large row set can retain its place restriction even after it loses point precision.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Coverage<T> { Unbounded, Places, Rows(T) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unbounded <==> places > 4096,
    out is Places <==> (places <= 4096 && (ids is None || (ids->0).0 > 4096)),
    out is Rows <==> (places <= 4096 && ids is Some && (ids->0).0 <= 4096),
    out is Rows ==> out == Coverage::Rows((ids->0).1),
))]
pub(crate) fn coverage<T>(places: usize, ids: Option<(usize, T)>) -> Coverage<T> {
    if !selection_fits(0, places) { return Coverage::Unbounded; }
    match ids {
        Some((count, keys)) => if selection_fits(0, count) { Coverage::Rows(keys) } else { Coverage::Places },
        None => Coverage::Places,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!default_time || includes_expired),
))]
// lean-link: plan_access = RTDB.Query.ReadAdmission.readsEnded
pub(crate) fn reads_ended(default_time: bool, includes_expired: bool) -> bool {
    !default_time || includes_expired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (at_cut && !reads_ended_versions),
))]
// lean-link: plan_access = RTDB.Query.ReadAdmission.standingClaim
pub(crate) fn standing_claim(at_cut: bool, reads_ended_versions: bool) -> bool {
    at_cut && !reads_ended_versions
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ClaimScope<T> {
    ForeignDatabase,
    Table,
    Rows { keys: T, standing: bool },
}

/// The footprint has no database field, so a foreign table precludes any precise claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is ForeignDatabase <==> !same_database,
    out is Table <==> (same_database && rows is None),
    out is Rows <==> (same_database && rows is Some),
    out matches ClaimScope::Rows { keys, standing } ==> rows == Some(keys) && standing == (at_cut && !ended),
))]
pub(crate) fn claim_scope<T>(same_database: bool, rows: Option<T>, at_cut: bool, ended: bool) -> ClaimScope<T> {
    if !same_database { return ClaimScope::ForeignDatabase; }
    match rows {
        None => ClaimScope::Table,
        Some(keys) => ClaimScope::Rows { keys, standing: standing_claim(at_cut, ended) },
    }
}

/// The claim and declaration must both name the provider that proposed the claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (own_claim && same_table && provider_kind && same_name && declared == claimed),
))]
// lean-link: plan_access = RTDB.Query.ReadAdmission.declaredClaim
pub(crate) fn declared_claim(
    own_claim: bool, same_table: bool, provider_kind: bool, same_name: bool, declared: u64, claimed: u64,
) -> bool {
    own_claim && same_table && provider_kind && same_name && declared == claimed
}

/// Cost precedes the provider kind, then declaration name, then generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Ordering::Equal <==> (left == right && kind == Ordering::Equal && name == Ordering::Equal && a == b),
    out == Ordering::Less <==> (left < right || (left == right && (kind == Ordering::Less ||
        (kind == Ordering::Equal && (name == Ordering::Less || (name == Ordering::Equal && a < b)))))),
    out == Ordering::Greater <==> (left > right || (left == right && (kind == Ordering::Greater ||
        (kind == Ordering::Equal && (name == Ordering::Greater || (name == Ordering::Equal && a > b)))))),
))]
pub(crate) fn claim_order(
    left: u64, right: u64, kind: Ordering, name: Ordering, a: u64, b: u64,
) -> Ordering {
    if left < right { return Ordering::Less; }
    if left > right { return Ordering::Greater; }
    if !matches!(kind, Ordering::Equal) { return kind; }
    if !matches!(name, Ordering::Equal) { return name; }
    if a < b { Ordering::Less } else if a > b { Ordering::Greater } else { Ordering::Equal }
}

/// Only an unannotated UTF-8 run can be read as a plain identity cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (utf8 && outer_metadata == 0 && child_metadata == 0),
))]
pub fn plain_run(utf8: bool, outer_metadata: usize, child_metadata: usize) -> bool {
    utf8 && outer_metadata == 0 && child_metadata == 0
}

/// Unknown extensions must remain distinct from an absent extension.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum IdentityTag { Plain, Uuid, Keyword, Other }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentityRead { Uuid, Text, Keyword, TryInteger }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UuidCell { Bytes, Parse, NoUuid }

/// Plain text is a UUID candidate only under a cast to UUID.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Bytes <==> (!null && read is Uuid),
    out is Parse <==> (!null && cast && read is Text),
    out is NoUuid <==> (null || (!(read is Uuid) && !(cast && read is Text))),
))]
pub fn uuid_cell(read: IdentityRead, cast: bool, null: bool) -> UuidCell {
    if null { return UuidCell::NoUuid; }
    match read {
        IdentityRead::Uuid => UuidCell::Bytes,
        IdentityRead::Text if cast => UuidCell::Parse,
        IdentityRead::Text | IdentityRead::Keyword | IdentityRead::TryInteger => UuidCell::NoUuid,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Uuid <==> (width == Some(16i32) && tag is Uuid),
    out is Text <==> (utf8 && tag is Plain),
    out is Keyword <==> (utf8 && tag is Keyword),
    out is TryInteger <==> (!(width == Some(16i32) && tag is Uuid)
        && !(utf8 && (tag is Plain || tag is Keyword))),
))]
pub fn identity_read(width: Option<i32>, utf8: bool, tag: IdentityTag) -> IdentityRead {
    match tag {
        IdentityTag::Uuid if matches!(width, Some(16)) => IdentityRead::Uuid,
        IdentityTag::Plain if utf8 => IdentityRead::Text,
        IdentityTag::Keyword if utf8 => IdentityRead::Keyword,
        _ => IdentityRead::TryInteger,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_point_read_keeps_the_opposite_operand_and_charges_the_whole_disjunct() {
        let key = (Some(7), &12);
        let value = (None, &14);
        assert!(matches!(point_read(7, 4095, PointClause::Equal(key, value)), Some(PointRead::One(&14))));
        assert!(matches!(point_read(7, 4095, PointClause::Equal(value, key)), Some(PointRead::One(&14))));
        assert!(point_read(7, 4096, PointClause::Equal(key, value)).is_none());
        assert!(point_read(7, 0, PointClause::Equal(key, key)).is_none());
        assert!(point_read(8, 0, PointClause::Equal(key, value)).is_none());
        assert!(point_read(8, 0, PointClause::Equal(value, key)).is_none());
        assert!(point_read(7, 4096, PointClause::Equal(value, key)).is_none());
        assert!(point_read(7, 4095, PointClause::List { column: Some(7), negated: false, values: &[1, 2] }).is_none());
        assert!(point_read::<i32>(7, 0, PointClause::Array { column: 8, parameter: 4 }).is_none());
    }

    #[test]
    fn parameter_arrays_share_the_budget_and_keep_their_representation() {
        use ParameterArray::{Cells, Null, Values};
        assert!(matches!(array_points::<u32, u32>(4096, Null), Some(Null)));
        assert!(matches!(array_points::<_, u32>(4095, Cells(1, 17)), Some(Cells(1, 17))));
        assert!(matches!(array_points::<u32, _>(4095, Values(1, 13)), Some(Values(1, 13))));
        assert!(array_points::<_, u32>(4095, Cells(2, 17)).is_none());
        assert!(array_points::<u32, _>(1, Values(usize::MAX, 13)).is_none());
    }

    #[test]
    fn explicit_keys_have_priority_over_both_placement_columns() {
        assert!(matches!(scan_route(Some(42), None), ScanRoute::Points { keys: 42, home: true }));
        for name in ["_id", "region"] {
            assert!(matches!(scan_route(Some(42), Some(name)), ScanRoute::Points { keys: 42, home: false }));
        }
        assert!(matches!(scan_route::<u32>(None, None), ScanRoute::Home));
        assert!(matches!(scan_route::<u32>(None, Some("_id")), ScanRoute::ById));
        assert!(matches!(scan_route::<u32>(None, Some("region")), ScanRoute::ByColumn("region")));
    }

    #[test]
    fn claims_compare_in_cost_kind_name_generation_order() {
        use Ordering::{Equal, Greater, Less};
        assert_eq!(claim_order(0, u64::MAX, Greater, Greater, 4, 1), Less);
        assert_eq!(claim_order(1, 1, Greater, Less, 1, 4), Greater);
        assert_eq!(claim_order(1, 1, Equal, Less, 4, 1), Less);
        assert_eq!(claim_order(1, 1, Equal, Equal, 4, 1), Greater);
        assert_eq!(claim_order(1, 1, Equal, Equal, 4, 4), Equal);
    }

    #[test]
    fn null_and_keyword_cells_cannot_supply_a_uuid() {
        assert_eq!(uuid_cell(IdentityRead::Uuid, false, false), UuidCell::Bytes);
        assert_eq!(uuid_cell(IdentityRead::Uuid, true, true), UuidCell::NoUuid);
        assert_eq!(uuid_cell(IdentityRead::Text, true, false), UuidCell::Parse);
        assert_eq!(uuid_cell(IdentityRead::Text, false, false), UuidCell::NoUuid);
        assert_eq!(uuid_cell(IdentityRead::Keyword, true, false), UuidCell::NoUuid);
    }

    #[test]
    fn a_claim_precedes_a_point_restriction() {
        assert_eq!(scan_path(false, false), ScanPath::Full);
        assert_eq!(scan_path(false, true), ScanPath::Points);
        assert_eq!(scan_path(true, false), ScanPath::Claimed);
        assert_eq!(scan_path(true, true), ScanPath::Claimed);
    }

    #[test]
    fn identity_reads_require_both_physical_type_and_extension() {
        assert!(plain_run(true, 0, 0));
        assert!(!plain_run(false, 0, 0));
        assert!(!plain_run(true, 1, 0));
        assert!(!plain_run(true, 0, 1));
        assert_eq!(identity_read(Some(16), false, IdentityTag::Uuid), IdentityRead::Uuid);
        assert_eq!(identity_read(Some(15), false, IdentityTag::Uuid), IdentityRead::TryInteger);
        assert_eq!(identity_read(Some(16), false, IdentityTag::Plain), IdentityRead::TryInteger);
        assert_eq!(identity_read(None, true, IdentityTag::Plain), IdentityRead::Text);
        assert_eq!(identity_read(None, true, IdentityTag::Keyword), IdentityRead::Keyword);
        assert_eq!(identity_read(None, true, IdentityTag::Other), IdentityRead::TryInteger);
    }

    #[test]
    fn a_point_list_must_constrain_the_selected_column_within_the_shared_budget() {
        assert!(point_list(false, true, 4095, 1));
        assert!(!point_list(false, true, 4095, 2));
        assert!(!point_list(true, true, 0, 1));
        assert!(!point_list(false, false, 0, 1));
        assert!(!point_list(false, true, 1, usize::MAX));
    }

    #[test]
    fn large_expansions_keep_their_places_only_within_the_place_budget() {
        assert_eq!(coverage(4096, Some((4096, 42))), Coverage::Rows(42));
        assert_eq!(coverage(4096, Some((4097, 42))), Coverage::Places);
        assert_eq!(coverage(4097, Some((0, 42))), Coverage::Unbounded);
        assert!(expansion_fits(usize::MAX, 0));
        assert!(!expansion_fits(usize::MAX, 2));
        assert!(!selection_fits(usize::MAX, 1));
        assert!(!disjunction_fits(0));
        assert!(disjunction_fits(4096));
    }
}

/// Expansion never loses the original key, including an unrepresentable byte string.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == if represented { expanded@ } else { expanded@.push(original) },
))]
pub(crate) fn retain_original_step<T>(mut expanded: Vec<T>, original: T, represented: bool) -> Vec<T> {
    if !represented { expanded.push(original); }
    expanded
}

/// A null element adds no key. Failure to decode any other element invalidates the entire restriction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !null ==> call_requires(decode, ()),
    ensures
        null ==> out == Some(None::<T>),
        !null ==> match out {
            Some(Some(id)) => call_ensures(decode, (), Some(id)),
            None => call_ensures(decode, (), None::<T>),
            Some(None) => false,
        },
))]
pub fn array_cell_step<T, F: FnOnce() -> Option<T>>(null: bool, decode: F) -> Option<Option<T>> {
    if null { return Some(None); }
    match decode() {
        Some(id) => Some(Some(id)),
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_null_key_is_skipped_but_an_unreadable_key_invalidates_the_selection() {
    assert_eq!(array_cell_step::<u8, _>(true, || panic!()), Some(None));
    assert_eq!(array_cell_step::<u8, _>(false, || None), None);
    assert_eq!(array_cell_step(false, || Some(4)), Some(Some(4)));
    assert_eq!(retain_original_step(vec![1, 2], 1, true), [1, 2]);
    assert_eq!(retain_original_step(vec![1, 2], 3, false), [1, 2, 3]);
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum CastIdentity<B, S> { Native, Bytes(B), Text(S), Refuse }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !cast { CastIdentity::Native } else { match (bytes, text) {
        (Some(b), _) => CastIdentity::Bytes(b),
        (None, Some(s)) => CastIdentity::Text(s),
        (None, None) => CastIdentity::Refuse,
    }},
))]
pub(crate) fn cast_identity<B, S>(cast: bool, bytes: Option<B>, text: Option<S>) -> CastIdentity<B, S> {
    if !cast { CastIdentity::Native } else { match (bytes, text) {
        (Some(b), _) => CastIdentity::Bytes(b),
        (None, Some(s)) => CastIdentity::Text(s),
        (None, None) => CastIdentity::Refuse,
    }}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match cell {
        None => false,
        Some(_) => true,
    },
    final(ids)@ == match cell {
        Some(Some(key)) => old(ids)@.push(key),
        _ => old(ids)@,
    },
))]
pub(crate) fn append_array_key<T>(ids: &mut Vec<T>, cell: Option<Option<T>>) -> bool {
    match cell {
        None => false,
        Some(None) => true,
        Some(Some(key)) => { ids.push(key); true }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match decoded { Ok(key) => Some(key), Err(_) => None },
))]
pub(crate) fn decoded_key<T, E>(decoded: Result<T, E>) -> Option<T> {
    match decoded {
        Ok(key) => Some(key),
        Err(_) => None,
    }
}

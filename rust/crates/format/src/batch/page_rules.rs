//! What an event page may hold, as its writer and its reader both judge it.
//!
//! The writer refuses a page that the reader would refuse, because each rule stands here once. The form of the operation
//! union is here too, whose tags [`super::legs`] reads. `verification/verus/event_page_rules` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::column_type::ColumnKind;

use super::legs::Leg;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A leg of an operation union, by its name and the type of its values.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LegKind {
    Delete,
    Erase,
    Put,
    Redacted,
    /// A put whose values are no document struct.
    OtherPut,
    Other,
}

/// The names of the legs of an operation union.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LegName {
    Delete,
    Erase,
    Put,
    Redacted,
    Other,
}

/// The field spelling stored by the event writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    leg is Delete ==> out@ == "delete"@,
    leg is Erase ==> out@ == "erase"@,
    leg is Put ==> out@ == "put"@,
    leg is Redacted ==> out@ == "redacted"@,
))]
pub(super) fn leg_spelling(leg: Leg) -> &'static str {
    match leg {
        Leg::Delete => "delete",
        Leg::Erase => "erase",
        Leg::Put => "put",
        Leg::Redacted => "redacted",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Delete <==> name@ == "delete"@,
    out is Erase <==> name@ == "erase"@,
    out is Put <==> name@ == "put"@,
    out is Redacted <==> name@ == "redacted"@,
))]
pub(super) fn leg_name(name: &str) -> LegName {
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal_strlit("delete");
        reveal_strlit("erase");
        reveal_strlit("put");
        reveal_strlit("redacted");
    }
    if name == "delete" { return LegName::Delete; }
    if name == "erase" { return LegName::Erase; }
    if name == "put" { return LegName::Put; }
    if name == "redacted" { return LegName::Redacted; }
    LegName::Other
}

/// Why the legs of a union are not those of an event page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LegFault {
    Start,
    Put,
    Last,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The legs of an event page with their tags: delete and erase, a put where the page declares one, and a redacted leg
/// where it has one.
pub open spec fn form(put: bool, redacted: bool) -> Seq<(i8, LegKind)> {
    let start = seq![(0i8, LegKind::Delete), (1i8, LegKind::Erase)];
    let puts = if put { start.push((2i8, LegKind::Put)) } else { start };
    if redacted { puts.push((if put { 3i8 } else { 2i8 }, LegKind::Redacted)) } else { puts }
}

pub open spec fn count(put: bool, redacted: bool) -> int {
    2 + (if put { 1int } else { 0 }) + (if redacted { 1int } else { 0 })
}

/// What each of the four forms holds, one leg at a time.
pub proof fn the_forms(legs: Seq<(i8, LegKind)>)
    ensures
        forall|put: bool, redacted: bool| legs == #[trigger] form(put, redacted) ==> {
            &&& legs.len() == count(put, redacted)
            &&& legs[0] == (0i8, LegKind::Delete) && legs[1] == (1i8, LegKind::Erase)
            &&& put ==> legs[2] == (2i8, LegKind::Put)
            &&& redacted ==> legs[count(put, false)] == (count(put, false) as i8, LegKind::Redacted)
        },
{
}

proof fn is_form(legs: Seq<(i8, LegKind)>, put: bool, redacted: bool)
    requires legs =~= form(put, redacted),
    ensures exists|r: bool| legs == #[trigger] form(put, r),
{}

/// The first of the columns `behind` that the page has, or the end of its `columns`.
#[verifier::opaque]
pub open spec fn first_behind(behind: Seq<Option<usize>>, columns: int) -> int
    decreases behind.len(),
{
    if behind.len() == 0 {
        columns
    } else {
        match behind[0] { Some(place) => place as int, None => first_behind(behind.skip(1), columns) }
    }
}

}

/// What a leg is, by its name and the type of its values. Only a put has values, and they are document structs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Delete <==> name is Delete && kind == Some(ColumnKind::Null),
    out is Erase <==> name is Erase && kind == Some(ColumnKind::Null),
    out is Redacted <==> name is Redacted && kind == Some(ColumnKind::Null),
    out is Put <==> name is Put && kind == Some(ColumnKind::Struct),
    out is OtherPut <==> name is Put && kind is Some && kind != Some(ColumnKind::Struct),
    kind is None ==> out is Other,
))]
pub fn leg_kind(name: LegName, kind: Option<ColumnKind>) -> LegKind {
    let Some(kind) = kind else { return LegKind::Other; };
    match (name, kind) {
        (LegName::Delete, ColumnKind::Null) => LegKind::Delete,
        (LegName::Erase, ColumnKind::Null) => LegKind::Erase,
        (LegName::Redacted, ColumnKind::Null) => LegKind::Redacted,
        (LegName::Put, ColumnKind::Struct) => LegKind::Put,
        (LegName::Put, _) => LegKind::OtherPut,
        _ => LegKind::Other,
    }
}

/// [`leg_kind`] of Arrow's field.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
pub fn leg_of(field: &arrow_schema::Field) -> LegKind {
    leg_kind(leg_name(field.name()), ColumnKind::of(field.data_type()))
}

/// Whether the legs of a page's operation union have a put among them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(put) ==> exists|redacted: bool| legs@ == #[trigger] form(put, redacted),
    out is Err ==> forall|put: bool, redacted: bool| legs@ != #[trigger] form(put, redacted),
))]
pub fn has_put_leg(legs: &[(i8, LegKind)]) -> Result<bool, LegFault> {
    #[cfg(verus_keep_ghost)]
    proof! { the_forms(legs@); }
    if legs.len() < 2 || legs[0].0 != 0 || !matches!(legs[0].1, LegKind::Delete) || legs[1].0 != 1
        || !matches!(legs[1].1, LegKind::Erase)
    {
        return Err(LegFault::Start);
    }
    let put = legs.len() > 2 && matches!(legs[2].1, LegKind::Put | LegKind::OtherPut);
    if put && (legs[2].0 != 2 || matches!(legs[2].1, LegKind::OtherPut)) { return Err(LegFault::Put); }
    let next = if put { 3usize } else { 2usize };
    if legs.len() > next && (legs.len() > next + 1 || legs[next].0 != next as i8 || !matches!(legs[next].1, LegKind::Redacted)) {
        return Err(LegFault::Last);
    }
    let out = Ok(put);
    #[cfg(verus_keep_ghost)]
    proof! { is_form(legs@, out->Ok_0, legs@.len() > next); }
    out
}

/// Whether an event may keep a write admission of this many bytes. A redacted event keeps no evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bytes > 0 && !(leg is Redacted))))]
// lean-link: event_evidence = RTDB.Read.EventEvidence.admission
pub fn may_keep_admission(leg: Leg, bytes: usize) -> bool { bytes > 0 && !matches!(leg, Leg::Redacted) }

/// Whether an event may name the units that it deleted from.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (leg is Delete)))]
// lean-link: event_evidence = RTDB.Read.EventEvidence.namesUnits
pub fn may_name_units(leg: Leg) -> bool { matches!(leg, Leg::Delete) }

/// Whether an event says where it stands in history: by its own position, or by its origin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (positioned || originated)))]
// lean-link: event_evidence = RTDB.Read.EventEvidence.identified
pub fn is_identified(positioned: bool, originated: bool) -> bool { positioned || originated }

/// Whether an event may stand where it is redacted: it still says which event it was, and it covers some time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (leg is Redacted ==> (positioned || originated) && !covers_nothing),
))]
// lean-link: event_evidence = RTDB.Read.EventEvidence.stands
pub fn may_stand(leg: Leg, positioned: bool, originated: bool, covers_nothing: bool) -> bool {
    !matches!(leg, Leg::Redacted) || (is_identified(positioned, originated) && !covers_nothing)
}

/// Where a column goes that the page lacks: before the first of those `behind` it that the page has, or at the end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first_behind(behind@, columns as int)))]
pub fn place_before(behind: &[Option<usize>], columns: usize) -> usize {
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(behind@.skip(0) =~= behind@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= behind@.len(), first_behind(behind@.skip(at as int), columns as int) == first_behind(behind@, columns as int),
        decreases behind@.len() - at,
    ))]
    while at < behind.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(first_behind);
            let rest = behind@.skip(at as int);
            assert(rest[0] == behind@[at as int]);
            assert(rest.skip(1) =~= behind@.skip(at + 1));
        }
        if let Some(place) = behind[at] { return place; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(first_behind(behind@.skip(at as int), columns as int) == columns) by { reveal(first_behind); }
    }
    columns
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_the_written_names_with_their_own_payloads_are_legs() {
        for (leg, kind, expected) in [
            (Leg::Delete, ColumnKind::Null, LegKind::Delete),
            (Leg::Erase, ColumnKind::Null, LegKind::Erase),
            (Leg::Put, ColumnKind::Struct, LegKind::Put),
            (Leg::Redacted, ColumnKind::Null, LegKind::Redacted),
        ] {
            let name = leg_name(leg_spelling(leg));
            assert_eq!(leg_kind(name, Some(kind)), expected);
            assert_eq!(leg_kind(name, None), LegKind::Other);
        }
        assert_eq!(leg_kind(leg_name("put"), Some(ColumnKind::Null)), LegKind::OtherPut);
        for unknown in ["PUT", "put ", "redact", "delete\0", ""] {
            assert_eq!(leg_kind(leg_name(unknown), Some(ColumnKind::Struct)), LegKind::Other);
            assert_eq!(leg_kind(leg_name(unknown), Some(ColumnKind::Null)), LegKind::Other);
        }
    }

    #[test]
    fn a_redaction_retains_identity_and_time_but_no_evidence() {
        for leg in [Leg::Delete, Leg::Erase, Leg::Put, Leg::Redacted] {
            assert_eq!(may_name_units(leg), leg == Leg::Delete);
            assert!(!may_keep_admission(leg, 0));
            assert_eq!(may_keep_admission(leg, 1), leg != Leg::Redacted);
        }
        assert!(may_stand(Leg::Redacted, false, true, false));
        assert!(may_stand(Leg::Redacted, true, false, false));
        assert!(!may_stand(Leg::Redacted, false, false, false));
        assert!(!may_stand(Leg::Redacted, true, true, true));
    }

    #[test]
    fn only_the_four_forms_are_operation_unions() {
        let (delete, erase) = ((0, LegKind::Delete), (1, LegKind::Erase));
        assert_eq!(has_put_leg(&[delete, erase]), Ok(false));
        assert_eq!(has_put_leg(&[delete, erase, (2, LegKind::Put)]), Ok(true));
        assert_eq!(has_put_leg(&[delete, erase, (2, LegKind::Redacted)]), Ok(false));
        assert_eq!(has_put_leg(&[delete, erase, (2, LegKind::Put), (3, LegKind::Redacted)]), Ok(true));
        assert_eq!(has_put_leg(&[erase, delete]), Err(LegFault::Start));
        assert_eq!(has_put_leg(&[delete, erase, (2, LegKind::OtherPut)]), Err(LegFault::Put));
        assert_eq!(has_put_leg(&[delete, erase, (2, LegKind::Put), (2, LegKind::Redacted)]), Err(LegFault::Last));
        assert_eq!(has_put_leg(&[delete, erase, (2, LegKind::Redacted), (3, LegKind::Put)]), Err(LegFault::Last));
    }

    #[test]
    fn a_column_goes_before_the_first_one_behind_it() {
        assert_eq!((place_before(&[None, Some(6), Some(7)], 8), place_before(&[None, None], 8), place_before(&[], 8)), (6, 8, 8));
    }
}

//! What an event page may hold, as its writer and its reader both judge it.
//!
//! The writer refuses a page that the reader would refuse, because each rule stands here once. The form of the operation
//! union is here too, whose tags [`super::legs`] reads. `verification/verus/event_page_rules` mounts this file.

#![allow(unexpected_cfgs)]

use super::legs::Leg;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A leg of an operation union, by its name and the type of its values.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum LegKind {
    Delete,
    Erase,
    Put,
    Redacted,
    /// A put whose values are no document struct.
    OtherPut,
    Other,
}

/// Why the legs of a union are not those of an event page.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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

/// The first of the columns `behind` that the page has, or the end of its `columns`.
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
    #[cfg(verus_keep_ghost)]
    proof! { assert(legs@ =~= form(put, legs@.len() > next)); }
    Ok(put)
}

/// Whether an event may keep a write admission of this many bytes. A redacted event keeps no evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bytes > 0 && !(leg is Redacted))))]
pub fn may_keep_admission(leg: Leg, bytes: usize) -> bool { bytes > 0 && !matches!(leg, Leg::Redacted) }

/// Whether an event may name the units that it deleted from.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (leg is Delete)))]
pub fn may_name_units(leg: Leg) -> bool { matches!(leg, Leg::Delete) }

/// Whether an event says where it stands in history: by its own position, or by its origin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (positioned || originated)))]
pub fn is_identified(positioned: bool, originated: bool) -> bool { positioned || originated }

/// Whether an event may stand where it is redacted: it still says which event it was, and it covers some time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (leg is Redacted ==> (positioned || originated) && !covers_nothing),
))]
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
        proof! { assert(behind@.skip(at as int).skip(1) =~= behind@.skip(at + 1)); }
        if let Some(place) = behind[at] { return place; }
        at += 1;
    }
    columns
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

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

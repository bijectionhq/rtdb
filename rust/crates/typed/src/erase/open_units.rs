//! Whether every unit that a write carries is open.
//!
//! A write that puts or removes a row, edits a sample or binds a unit is judged here: no unit that it carries may be closed
//! by its own batch, in either order, or by an erase that the ledger holds. Lean `RTDB.Erase.ClosedUnits` proves that nothing
//! then lands under a closed unit. The Verus and the link area are `open_units`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the units of a write are not all open.
pub enum Barred<'a, U, E> {
    /// This unit is closed.
    Closed(&'a U),
    /// The ledger could not answer.
    Unread(E),
}

#[cfg(verus_keep_ghost)]
verus! {

/// `closing` says that the batch of the write closes the unit, `closed` that an erase before it did.
// lean-link: open_units = RTDB.Erase.ClosedUnits.barred
pub open spec fn barred(closing: bool, closed: bool) -> bool { closing || closed }

/// Which units something closes.
pub type Closes<U> = spec_fn(U) -> bool;

/// No unit is closed.
pub open spec fn all_open<U>(units: Seq<U>, closes: Closes<U>, closed: Closes<U>) -> bool {
    forall|i: int| 0 <= i < units.len() ==> !barred(closes(#[trigger] units[i]), closed(units[i]))
}

pub open spec fn total_closing<U, C: Fn(&U) -> bool>(closing: C) -> bool {
    &&& forall|unit: &U| #[trigger] call_requires(closing, (unit,))
    &&& forall|unit: &U, a: bool, b: bool|
        #[trigger] call_ensures(closing, (unit,), a) && #[trigger] call_ensures(closing, (unit,), b) ==> a == b
}

pub open spec fn closes_of<U, C: Fn(&U) -> bool>(closing: C) -> Closes<U> {
    |unit: U| choose|held: bool| call_ensures(closing, (&unit,), held)
}

proof fn total_closing_projects<U, C: Fn(&U) -> bool>(closing: C)
    requires total_closing(closing),
    ensures
        forall|unit: &U, held: bool| #[trigger] call_ensures(closing, (unit,), held) ==> held == closes_of(closing)(*unit),
{
    assert forall|unit: &U, held: bool| #[trigger] call_ensures(closing, (unit,), held)
        implies held == closes_of(closing)(*unit) by {
        assert(exists|y: bool| call_ensures(closing, (unit,), y));
        let c = choose|y: bool| call_ensures(closing, (unit,), y);
        assert(call_ensures(closing, (unit,), c));
        assert(closes_of(closing)(*unit) == c);
    }
}

pub open spec fn total_ledger<U, E, L: Fn(&U) -> Result<bool, E>>(ledger: L) -> bool {
    &&& forall|unit: &U| #[trigger] call_requires(ledger, (unit,))
    &&& forall|unit: &U, a: Result<bool, E>, b: Result<bool, E>|
        #[trigger] call_ensures(ledger, (unit,), a) && #[trigger] call_ensures(ledger, (unit,), b)
        && a is Ok && b is Ok ==> a->Ok_0 == b->Ok_0
}

pub open spec fn closed_of<U, E, L: Fn(&U) -> Result<bool, E>>(ledger: L) -> Closes<U> {
    |unit: U| choose|held: bool| call_ensures(ledger, (&unit,), Ok::<bool, E>(held))
}

proof fn total_ledger_projects<U, E, L: Fn(&U) -> Result<bool, E>>(ledger: L)
    requires total_ledger(ledger),
    ensures
        forall|unit: &U, held: Result<bool, E>| #[trigger] call_ensures(ledger, (unit,), held) && held is Ok
            ==> held->Ok_0 == closed_of(ledger)(*unit),
{
    assert forall|unit: &U, held: Result<bool, E>| #[trigger] call_ensures(ledger, (unit,), held) && held is Ok
        implies held->Ok_0 == closed_of(ledger)(*unit) by {
        assert(call_ensures(ledger, (unit,), Ok::<bool, E>(held->Ok_0)));
        assert(exists|y: bool| call_ensures(ledger, (unit,), Ok::<bool, E>(y)));
        let c = choose|y: bool| call_ensures(ledger, (unit,), Ok::<bool, E>(y));
        assert(call_ensures(ledger, (unit,), Ok::<bool, E>(c)));
        assert(closed_of(ledger)(*unit) == c);
    }
}

}

/// Admits `units` where neither the batch nor the ledger closes one of them. A unit that the batch closes is named before one
/// that the ledger closed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total_closing(closing), total_ledger(ledger),
    ensures
        match out {
            Ok(()) => all_open(units@, closes_of(closing), closed_of(ledger)),
            Err(Barred::Closed(unit)) => units@.contains(*unit) && barred(closes_of(closing)(*unit), closed_of(ledger)(*unit)),
            Err(Barred::Unread(_)) => true,
        },
))]
pub fn open_units<'a, U, E, C: Fn(&U) -> bool, L: Fn(&U) -> Result<bool, E>>(
    units: &'a [U], closing: C, ledger: L,
) -> Result<(), Barred<'a, U, E>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost closes = closes_of(closing);
        let ghost closed = closed_of(ledger);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        total_closing_projects(closing);
        total_ledger_projects(ledger);
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= units@.len(),
            forall|unit: &U| #[trigger] call_requires(closing, (unit,)),
            forall|unit: &U, held: bool| #[trigger] call_ensures(closing, (unit,), held) ==> held == closes(*unit),
            forall|i: int| 0 <= i < next ==> !closes(#[trigger] units@[i]),
        decreases units@.len() - next,
    ))]
    while next < units.len() {
        let unit = &units[next];
        #[cfg(verus_keep_ghost)]
        proof! { assert(units@[next as int] == *unit); }
        if closing(unit) { return Err(Barred::Closed(unit)); }
        next += 1;
    }
    let judged = open_in_ledger(units, ledger);
    judged
}

/// Admits `units` where the ledger closes none of them. The ledger of a decision may count its own erases as closed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total_ledger(ledger),
    ensures
        match out {
            Ok(()) => forall|i: int| 0 <= i < units@.len() ==> !barred(false, closed_of(ledger)(#[trigger] units@[i])),
            Err(Barred::Closed(unit)) => units@.contains(*unit) && barred(false, closed_of(ledger)(*unit)),
            Err(Barred::Unread(_)) => true,
        },
))]
pub fn open_in_ledger<'a, U, E, L: Fn(&U) -> Result<bool, E>>(units: &'a [U], ledger: L) -> Result<(), Barred<'a, U, E>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost closed = closed_of(ledger); }
    #[cfg(verus_keep_ghost)]
    proof! { total_ledger_projects(ledger); }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= units@.len(),
            forall|unit: &U| #[trigger] call_requires(ledger, (unit,)),
            forall|unit: &U, held: Result<bool, E>| #[trigger] call_ensures(ledger, (unit,), held) && held is Ok
                ==> held->Ok_0 == closed(*unit),
            forall|i: int| 0 <= i < next ==> !closed(#[trigger] units@[i]),
        decreases units@.len() - next,
    ))]
    while next < units.len() {
        let unit = &units[next];
        #[cfg(verus_keep_ghost)]
        proof! { assert(units@[next as int] == *unit); }
        match ledger(unit) {
            Ok(true) => return Err(Barred::Closed(unit)),
            Ok(false) => {}
            Err(error) => return Err(Barred::Unread(error)),
        }
        next += 1;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_unit_of_the_batch_is_named_before_one_of_the_ledger_and_an_unread_ledger_admits_nothing() {
        let judge = |units: &[u8], closing: u8, closed: u8| match open_units(units, |unit| *unit == closing, |unit| {
            if *unit == 9 { Err(()) } else { Ok(*unit == closed) }
        }) {
            Ok(()) => Ok(()),
            Err(Barred::Closed(unit)) => Err(Some(*unit)),
            Err(Barred::Unread(())) => Err(None),
        };
        assert_eq!(judge(&[1, 2, 3], 3, 1), Err(Some(3)));
        assert_eq!(judge(&[1, 2, 3], 0, 2), Err(Some(2)));
        assert_eq!(judge(&[1, 9], 0, 0), Err(None));
        assert_eq!(judge(&[1, 2, 3], 0, 0), Ok(()));
        assert_eq!(judge(&[], 1, 1), Ok(()));
    }

    #[test]
    fn the_ledger_alone_names_the_first_closed_unit() {
        let judge = |units: &[u8]| match open_in_ledger(units, |unit| if *unit == 9 { Err(()) } else { Ok(*unit > 5) }) {
            Ok(()) => Ok(()),
            Err(Barred::Closed(unit)) => Err(Some(*unit)),
            Err(Barred::Unread(())) => Err(None),
        };
        assert_eq!(judge(&[1, 7, 6]), Err(Some(7)));
        assert_eq!(judge(&[1, 9, 6]), Err(None));
        assert_eq!(judge(&[1, 2]), Ok(()));
    }
}

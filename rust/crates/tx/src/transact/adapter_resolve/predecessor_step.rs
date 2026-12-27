//! The steps by which the predecessor of a submission is read: which ends of rows a seek covers, where an edit of a row lies,
//! when a unit is closed, and which versions a hold copies. `verification/verus/predecessor_step` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_format::event::Operation;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A row that ends at `expires` was live at `after` and has ended by `through`, or ends at all where nothing bounds it.
// lean-link: predecessor_step = RTDB.Transaction.Predecessor.expired
pub open spec fn ends_in_spec(expires: i64, after: i64, through: Option<i64>) -> bool {
    after < expires && (through matches Some(last) ==> expires <= last)
}

/// A seek of `[from, to)` reads the entry of a row that ends at `expires`.
pub open spec fn covers(from: i64, to: Option<i64>, expires: i64) -> bool {
    from <= expires && (to matches Some(end) ==> expires < end)
}

/// The history gives no edit after the position `since` a time before `clock`, the time at `since`.
pub open spec fn in_order(at: u64, time: i64, since: u64, clock: i64) -> bool {
    since < at ==> clock <= time
}

} // verus!

/// Some 17 seconds.
pub const SLOT_US: i64 = 16_777_216;

/// Where a seek for the rows that ended by `commit` stops: at the end of the slot after the one that holds `commit`.
/// A decision is prepared at one time and made at a later one, and a seek that ended at the time itself would be read anew.
/// `None` where time ends before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(end) ==> commit < end && end <= commit + 2 * SLOT_US,
))]
pub fn sought_until(commit: i64) -> Option<i64> {
    let Some(slot) = commit.checked_div_euclid(SLOT_US) else { return None; };
    let Some(next) = slot.checked_add(2) else { return None; };
    #[cfg(verus_keep_ghost)]
    proof! {
        let at = commit as int;
        let width = SLOT_US as int;
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(at, width);
        assert(0 <= at % width && at % width < width);
        assert(next as int == at / width + 2);
        assert((at / width + 2) * width == width * (at / width) + 2 * width) by (nonlinear_arith);
    }
    next.checked_mul(SLOT_US)
}

/// The ends that a seek has to read for the rows that were live at `after` and ended by `through`. `None` where no row can be one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((from, to)) ==>
            forall|expires: i64| #[trigger] ends_in_spec(expires, after, through) ==> covers(from, to, expires),
        out is None ==> forall|expires: i64| !(#[trigger] ends_in_spec(expires, after, through)),
))]
pub fn sought_ends(after: i64, through: Option<i64>) -> Option<(i64, Option<i64>)> {
    let Some(from) = after.checked_add(1) else { return None; };
    match through {
        Some(last) => if last <= after { None } else { Some((from, sought_until(last))) },
        None => Some((from, None)),
    }
}

/// Whether a row that ends at `expires` was live at `after` and has ended by `through`. A seek reads other ends too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ends_in_spec(expires, after, through)))]
pub fn ends_in(expires: i64, after: i64, through: Option<i64>) -> bool {
    after < expires && match through {
        Some(last) => expires <= last,
        None => true,
    }
}

/// Where an edit of a row lies, for a guard that read the row at a basis.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: predecessor_step
pub enum EditAt {
    /// At or before the basis, so the guard has seen it.
    Before,
    /// After the basis, at this position.
    Told(u64),
    /// After the version that is judged, so what was read is not of that version.
    Ahead,
    /// Its position is not known, and its time does not say that it came before the basis.
    Untold,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.locate
pub open spec fn edit_at_spec(at: Option<u64>, time: i64, since: u64, clock: i64, latest: u64) -> EditAt {
    match at {
        None => if clock <= time { EditAt::Untold } else { EditAt::Before },
        Some(position) => if latest < position {
            EditAt::Ahead
        } else if position <= since {
            EditAt::Before
        } else {
            EditAt::Told(position)
        },
    }
}

}

/// Where the edit written at `at` and `time` lies, for a guard with the basis `since`, whose time is `clock`, that is judged at
/// `latest`. Without a position only a time before the basis tells, since several versions may share one time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == edit_at_spec(at, time, since, clock, latest),
        at matches Some(known) ==> match out {
            EditAt::Before => known <= since && known <= latest,
            EditAt::Told(told) => told == known && since < known && known <= latest,
            EditAt::Ahead => latest < known,
            EditAt::Untold => false,
        },
        at is None ==> match out {
            EditAt::Before => forall|actual: u64| #[trigger] in_order(actual, time, since, clock) ==> actual <= since,
            EditAt::Untold => clock <= time,
            _ => false,
        },
))]
pub fn edit_at(at: Option<u64>, time: i64, since: u64, clock: i64, latest: u64) -> EditAt {
    match at {
        Some(known) => {
            if known > latest { EditAt::Ahead } else if since < known { EditAt::Told(known) } else { EditAt::Before }
        }
        None => if time < clock { EditAt::Before } else { EditAt::Untold },
    }
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.withMarker
pub open spec fn is_closed_spec<E>(ledgers: Result<bool, E>, marked: bool) -> Result<bool, E> {
    if !marked { ledgers } else { Ok(true) }
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.unitAnswer
pub open spec fn closed_unit_spec<E>(ledgers: Result<bool, E>, read: Result<Option<bool>, E>) -> Result<bool, E> {
    match ledgers {
        Ok(true) => Ok(true),
        _ => match read {
            Err(refusal) => Err(refusal),
            Ok(told) => is_closed_spec(ledgers, told == Some(true)),
        },
    }
}

}

/// Whether an erase closed a unit, by what the ledgers of the fork family answer and whether the marker row of the unit holds a
/// version. The marker is a definite answer where the ledgers have to look the unit up. Without it their refusal stands, so a
/// unit that nobody could look up is not told open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == is_closed_spec(ledgers, marked),
        out == Ok::<bool, E>(true) <==> (marked || ledgers == Ok::<bool, E>(true)),
        !marked ==> out == ledgers,
))]
pub fn is_closed<E>(ledgers: Result<bool, E>, marked: bool) -> Result<bool, E> {
    if marked { Ok(true) } else { ledgers }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: predecessor_step
pub enum BindingUnitStatus { Open, Closed }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: predecessor_step = RTDB.Transaction.Predecessor.probeAllowed
pub open spec fn probe_allowed_spec(descendant: Option<u128>, member: u128, writable: bool) -> bool {
    descendant == Some(member) && writable
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.bindingStatus
pub open spec fn binding_status_spec<E>(erased: Result<bool, E>) -> Result<BindingUnitStatus, E> {
    match erased {
        Err(reason) => Err(reason),
        Ok(closed) => if closed { Ok(BindingUnitStatus::Closed) } else { Ok(BindingUnitStatus::Open) },
    }
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.missingProbes
pub open spec fn missing_probes_spec(defined: bool, asked: usize) -> Option<usize> {
    if defined { None } else { Some(asked) }
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.liveProbe
pub open spec fn live_probe_spec(birth: u64, issued: u64, ceiling: u64, own_mark: Option<u64>) -> bool {
    birth < issued && issued <= ceiling && (own_mark matches Some(mark) ==> mark <= ceiling)
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.bindingEvidence
pub open spec fn binding_evidence_spec<T, E>(status: Result<BindingUnitStatus, E>, available: T, closed: T) -> Result<T, E> {
    match status {
        Err(failure) => Err(failure),
        Ok(read) => match read {
            BindingUnitStatus::Open => Ok(available),
            BindingUnitStatus::Closed => Ok(closed),
        },
    }
}
}

/// Permission to read a binding is specific to both this member and the place of this request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == probe_allowed_spec(descendant, member, writable),
))]
pub fn probe_allowed(descendant: Option<u128>, member: u128, writable: bool) -> bool {
    match descendant {
        Some(id) => writable && id == member,
        None => false,
    }
}

/// A failed closure lookup cannot decide either the incumbent or its replacement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == binding_status_spec(erased),
))]
pub fn binding_status<E>(erased: Result<bool, E>) -> Result<BindingUnitStatus, E> {
    match erased {
        Ok(false) => Ok(BindingUnitStatus::Open),
        Ok(true) => Ok(BindingUnitStatus::Closed),
        Err(error) => Err(error),
    }
}

/// Closing the incumbent frees its point. Closing the proposal vetoes its installation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == binding_evidence_spec(status, available, closed),
))]
pub fn binding_evidence<T, E>(status: Result<BindingUnitStatus, E>, available: T, closed: T) -> Result<T, E> {
    match status {
        Ok(BindingUnitStatus::Open) => Ok(available),
        Ok(BindingUnitStatus::Closed) => Ok(closed),
        Err(unread) => Err(unread),
    }
}

/// Only an absent table can answer all requested points without reading any row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == missing_probes_spec(defined, asked),
))]
pub fn missing_probes(defined: bool, asked: usize) -> Option<usize> {
    if !defined { Some(asked) } else { None }
}

/// Only this member's own erase mark is on the same history line as its issuance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == live_probe_spec(birth, issued, ceiling, local),
))]
pub fn live_probe(birth: u64, issued: u64, ceiling: u64, local: Option<u64>) -> bool {
    if issued <= birth || issued > ceiling { return false; }
    match local {
        Some(mark) => mark <= ceiling,
        None => true,
    }
}

/// What an event of a unit's marker row says, for a reader that goes from the newest one back. A marker closes the unit, and an
/// erase of the row takes every older event with it. None says that an older event has to tell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    event is Put ==> out == Some(true),
    event is Erase ==> out == Some(false),
    out is None <==> event is Delete || event is Redacted,
))]
pub fn marker_told<Body, Units>(event: &Operation<Body, Units>) -> Option<bool> {
    if event.erases_history() { return Some(false); }
    match event.document() {
        Some(_) => Some(true),
        None => None,
    }
}

/// Whether an erase closed a unit. The marker row is read only where the ledgers do not name the unit, and an answer of an open
/// unit needs both: the ledgers say that they do not have it, and the row has no marker that stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(marker, ()),
    ensures
        ledgers == Ok::<bool, E>(true) ==> out == Ok::<bool, E>(true),
        ledgers == Ok::<bool, E>(true) ==> forall|read: Result<Option<bool>, E>|
            #[trigger] closed_unit_spec(ledgers, read) == out,
        ledgers != Ok::<bool, E>(true) ==> exists|read: Result<Option<bool>, E>| #[trigger] call_ensures(marker, (), read)
            && out == closed_unit_spec(ledgers, read) && match read {
                Err(error) => out == Err::<bool, E>(error),
                Ok(told) => out == if told == Some(true) { Ok::<bool, E>(true) } else { ledgers },
            },
))]
pub fn closed_unit<E, F: FnOnce() -> Result<Option<bool>, E>>(ledgers: Result<bool, E>, marker: F) -> Result<bool, E> {
    if let Ok(true) = ledgers { return ledgers; }
    let read = marker();
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(marker, (), read)); }
    match read {
        Err(error) => Err(error),
        Ok(told) => is_closed(ledgers, match told { Some(marked) => marked, None => false }),
    }
}

/// `read`, and None where its refusal says that the answer waits for a look-up. Every other refusal stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|error: &E| #[trigger] call_requires(waits, (error,)),
    ensures match read {
        Ok(held) => out == Ok::<Option<T>, E>(Some(held)),
        Err(error) => match out {
            Ok(none) => none is None && call_ensures(waits, (&error,), true),
            Err(same) => same == error && call_ensures(waits, (&error,), false),
        },
    },
))]
pub fn unless_it_waits<T, E, F: FnOnce(&E) -> bool>(read: Result<T, E>, waits: F) -> Result<Option<T>, E> {
    match read {
        Ok(held) => Ok(Some(held)),
        Err(error) => if waits(&error) { Ok(None) } else { Err(error) },
    }
}

/// How an `absent` guard that pins no `_id` seeks its rows.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum GuardSeek {
    /// The `units` entries under the digest of the unit or the span that its filter requires, at every place.
    Units([u8; 32]),
    /// The expiry index, at each place and family, where its filter bounds `_expires` above.
    Expires(Option<i64>, i64),
    /// The rows at its places ([`rtdb_typed::seek`]), the whole table where it selects every place.
    Places,
}

/// The seek of a guard whose filter requires the unit or the span with the digest `unit` and bounds the expiry to `ends`, where it does. A seek by unit or
/// by expiry leaves rows out that only their labels hide, and the judge has to refuse for those. So a `governed` table is sought
/// by its places.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        GuardSeek::Units(sought) => !governed && unit == Some(sought),
        GuardSeek::Expires(from, to) => !governed && unit is None && ends == Some((from, to)) && !every_place,
        GuardSeek::Places => governed || (unit is None && (ends is None || every_place)),
    },
))]
pub fn seek_of(governed: bool, unit: Option<[u8; 32]>, ends: Option<(Option<i64>, i64)>, every_place: bool) -> GuardSeek {
    if governed { return GuardSeek::Places; }
    if let Some(unit) = unit { return GuardSeek::Units(unit); }
    match ends {
        Some((from, to)) => if every_place { GuardSeek::Places } else { GuardSeek::Expires(from, to) },
        None => GuardSeek::Places,
    }
}

/// What a hold does with one version that carries its unit.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: predecessor_step
pub enum Copied {
    /// Two readings of the version differ, so the hold can keep neither.
    Contradicted,
    /// It is kept already: named before in this erase, or judged among the versions of this database.
    Held,
    /// It is named here for the first time. `local` says that this database has the version too and copies it nowhere else.
    Taken { local: bool },
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.copyAction
pub open spec fn copied_spec(own: Option<bool>, prior: Option<bool>, absent: bool) -> Copied {
    if own == Some(false) || prior == Some(false) {
        Copied::Contradicted
    } else if prior == Some(true) || (own == Some(true) && absent) {
        Copied::Held
    } else if own == Some(true) {
        Copied::Taken { local: true }
    } else {
        Copied::Taken { local: false }
    }
}

}

/// What a hold does with a version that the family names. `own` says whether this database has the version, and if so whether it
/// reads the same there. `prior` says the same of an earlier naming in this erase. `absent` says that no copy of it is committed
/// yet, so that this database copies it as its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == copied_spec(own, prior, absent),
        out is Contradicted <==> (own == Some(false) || prior == Some(false)),
        out is Held ==> (prior is Some || (own is Some && absent)),
        out matches Copied::Taken { local } ==> (prior is None && local == (own is Some) && !(local && absent)),
))]
pub fn copied(own: Option<bool>, prior: Option<bool>, absent: bool) -> Copied {
    match (own, prior) {
        (Some(false), _) => Copied::Contradicted,
        (Some(true), Some(false)) => Copied::Contradicted,
        (Some(true), Some(true)) => Copied::Held,
        (Some(true), None) => if absent { Copied::Held } else { Copied::Taken { local: true } },
        (None, Some(true)) => Copied::Held,
        (None, Some(false)) => Copied::Contradicted,
        (None, None) => Copied::Taken { local: false },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_binding_probe_requires_its_member_and_place_before_opening() {
        assert!(probe_allowed(Some(7), 7, true));
        assert!(!probe_allowed(None, 0, true));
        assert!(!probe_allowed(Some(7), 7 | (1 << 127), true));
        assert!(!probe_allowed(Some(7), 7, false));
    }

    #[test]
    fn a_binding_does_not_open_on_inconclusive_closure_evidence() {
        let resolve = |ledgers, marker| binding_status(closed_unit::<u8, _>(ledgers, || marker));
        assert_eq!(resolve(Err(2), Ok(None)), Err(2));
        assert_eq!(resolve(Ok(false), Err(3)), Err(3));
        assert_eq!(resolve(Err(2), Ok(Some(true))), Ok(BindingUnitStatus::Closed));
        assert_eq!(resolve(Ok(false), Ok(Some(false))), Ok(BindingUnitStatus::Open));
    }

    #[test]
    fn a_closed_incumbent_frees_the_point_but_a_closed_proposal_is_refused() {
        let closed = || binding_status::<u8>(Ok(true));
        assert_eq!(binding_evidence(closed(), Some(8), None), Ok(None));
        assert_eq!(binding_evidence(closed(), "vacant", "refused"), Ok("refused"));
        assert_eq!(binding_evidence(binding_status(Err(5)), Some(8), None), Err(5));
        assert_eq!(binding_evidence(binding_status::<u8>(Ok(false)), Some(8), None), Ok(Some(8)));
    }

    #[test]
    fn an_absent_binding_table_answers_every_asked_point() {
        for asked in [0, 1, 7, usize::MAX] {
            assert_eq!(missing_probes(false, asked), Some(asked));
            assert_eq!(missing_probes(true, asked), None);
        }
    }

    #[test]
    fn no_issuance_can_follow_a_birth_at_the_ceiling() {
        assert!(!live_probe(u64::MAX, u64::MAX, u64::MAX, None));
        assert!(!live_probe(8, 8, 9, Some(8)));
        assert!(live_probe(8, 9, 9, Some(9)));
        assert!(!live_probe(8, 9, 9, Some(10)));
        assert!(!live_probe(8, 10, 9, None));
    }

    #[test]
    fn a_seek_reads_every_end_in_the_window_and_few_after_it() {
        assert_eq!(sought_ends(60, Some(60)), None);
        assert_eq!(sought_ends(60, Some(61)), Some((61, Some(2 * SLOT_US))));
        assert_eq!(sought_ends(-5, Some(-1)), Some((-4, Some(SLOT_US))));
        assert_eq!(sought_ends(60, None), Some((61, None)));
        assert_eq!((sought_ends(i64::MAX, None), sought_until(i64::MAX)), (None, None));
        assert!(ends_in(61, 60, Some(61)) && !ends_in(60, 60, None) && !ends_in(62, 60, Some(61)));
    }

    #[test]
    fn a_version_of_this_database_is_copied_once() {
        assert_eq!(copied(Some(true), None, false), Copied::Taken { local: true });
        assert_eq!(copied(Some(true), None, true), Copied::Held, "it is copied as its own");
        assert_eq!(copied(None, None, true), Copied::Taken { local: false });
        assert_eq!((copied(None, Some(true), true), copied(None, Some(false), true)), (Copied::Held, Copied::Contradicted));
        assert_eq!(copied(Some(false), None, true), Copied::Contradicted);
        for absent in [false, true] {
            assert_eq!(copied(Some(true), Some(false), absent), Copied::Contradicted);
            assert_eq!(copied(Some(false), Some(true), absent), Copied::Contradicted);
            assert_eq!(copied(Some(true), Some(true), absent), Copied::Held);
        }
    }

    #[test]
    fn the_newest_word_on_a_marker_row_counts() {
        let told = |events: &[Operation<(), ()>]| rtdb_value::walks::find(events.iter(), marker_told);
        assert_eq!(told(&[Operation::Delete(()), Operation::Put(()), Operation::Erase]), Some(true));
        assert_eq!(told(&[Operation::Redacted, Operation::Erase, Operation::Put(())]), Some(false));
        assert_eq!(told(&[Operation::Delete(())]), None);
    }

    #[test]
    fn a_marker_row_is_read_only_where_the_ledgers_do_not_name_the_unit() {
        assert_eq!(closed_unit::<(), _>(Ok(true), || panic!("the row is not needed")), Ok(true));
        assert_eq!((closed_unit(Err(1), || Ok(Some(true))), closed_unit(Err(1), || Ok(None))), (Ok(true), Err(1)));
        assert_eq!((closed_unit(Ok(false), || Err(2)), closed_unit(Ok(false), || Ok::<_, i32>(Some(false)))), (Err(2), Ok(false)));
    }

    #[test]
    fn a_governed_table_is_sought_by_its_places() {
        let (unit, ends) = (Some([7; 32]), Some((None, 9)));
        assert_eq!(seek_of(true, unit, ends, false), GuardSeek::Places);
        assert_eq!(seek_of(false, unit, ends, false), GuardSeek::Units([7; 32]));
        assert_eq!((seek_of(false, None, ends, false), seek_of(false, None, ends, true)), (GuardSeek::Expires(None, 9), GuardSeek::Places));
    }

    #[test]
    fn a_unit_that_nobody_could_look_up_is_not_open() {
        assert_eq!((is_closed(Err(()), true), is_closed(Err(()), false)), (Ok(true), Err(())));
        assert_eq!((is_closed::<()>(Ok(false), true), is_closed::<()>(Ok(false), false)), (Ok(true), Ok(false)));
    }
}

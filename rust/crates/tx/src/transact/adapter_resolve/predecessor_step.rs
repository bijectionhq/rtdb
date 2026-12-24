//! The steps by which the predecessor of a submission is read: which ends of rows a seek covers, where an edit of a row lies,
//! when a unit is closed, and which versions a hold copies. `verification/verus/predecessor_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A row that ends at `expires` was live at `after` and has ended by `through`, or ends at all where nothing bounds it.
pub open spec fn ends_between(expires: i64, after: i64, through: Option<i64>) -> bool {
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
const SLOT_US: i64 = 16_777_216;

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
            forall|expires: i64| #[trigger] ends_between(expires, after, through) ==> covers(from, to, expires),
        out is None ==> forall|expires: i64| !(#[trigger] ends_between(expires, after, through)),
))]
pub fn sought_ends(after: i64, through: Option<i64>) -> Option<(i64, Option<i64>)> {
    let Some(from) = after.checked_add(1) else { return None; };
    match through {
        Some(last) => if last <= after { None } else { Some((from, sought_until(last))) },
        None => Some((from, None)),
    }
}

/// Whether a row that ends at `expires` was live at `after` and has ended by `through`. A seek reads other ends too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ends_between(expires, after, through)))]
pub fn ends_in(expires: i64, after: i64, through: Option<i64>) -> bool {
    after < expires && match through {
        Some(last) => expires <= last,
        None => true,
    }
}

/// Where an edit of a row lies, for a guard that read the row at a basis.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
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

/// Where the edit written at `at` and `time` lies, for a guard with the basis `since`, whose time is `clock`, that is judged at
/// `latest`. Without a position only a time before the basis tells, since several versions may share one time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        at matches Some(known) ==> match out {
            EditAt::Before => known <= since && known <= latest,
            EditAt::Told(told) => told == known && since < known && known <= latest,
            EditAt::Ahead => latest < known,
            EditAt::Untold => false,
        },
        at is None ==> match out {
            EditAt::Before => forall|real: u64| #[trigger] in_order(real, time, since, clock) ==> real <= since,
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

/// Whether an erase closed a unit, by what the ledgers of the fork family answer and whether the marker row of the unit holds a
/// version. The marker is a definite answer where the ledgers have to look the unit up. Without it their refusal stands, so a
/// unit that nobody could look up is not told open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ok::<bool, E>(true) <==> (marked || ledgers == Ok::<bool, E>(true)),
        !marked ==> out == ledgers,
))]
pub fn is_closed<E>(ledgers: Result<bool, E>, marked: bool) -> Result<bool, E> {
    if marked { Ok(true) } else { ledgers }
}

/// What a hold does with one version that carries its unit.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum Copied {
    /// Two readings of the version differ, so the hold can keep neither.
    Contradicted,
    /// It is kept already: named before in this erase, or judged among the versions of this database.
    Held,
    /// It is named here for the first time. `local` says that this database has the version too and copies it nowhere else.
    Taken { local: bool },
}

/// What a hold does with a version that the family names. `own` says whether this database has the version, and if so whether it
/// reads the same there. `prior` says the same of an earlier naming in this erase. `absent` says that no copy of it is committed
/// yet, so that this database copies it as its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Contradicted <==> (own == Some(false) || (own is None && prior == Some(false))),
        out is Held ==> (prior is Some || (own is Some && absent)),
        out matches Copied::Taken { local } ==> (prior is None && local == (own is Some) && !(local && absent)),
))]
pub fn copied(own: Option<bool>, prior: Option<bool>, absent: bool) -> Copied {
    match (own, prior) {
        (Some(false), _) => Copied::Contradicted,
        (Some(true), Some(_)) => Copied::Held,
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
    }

    #[test]
    fn a_unit_that_nobody_could_look_up_is_not_open() {
        assert_eq!((is_closed(Err(()), true), is_closed(Err(()), false)), (Ok(true), Err(())));
        assert_eq!((is_closed::<()>(Ok(false), true), is_closed::<()>(Ok(false), false)), (Ok(true), Ok(false)));
    }
}

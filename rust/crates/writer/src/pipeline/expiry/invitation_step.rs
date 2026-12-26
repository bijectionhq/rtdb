//! When the row expiry due of an open database is armed, and what it answers when it comes.
//!
//! The writer sweeps on time while it lives, so the due comes [`REVIEW`] behind the next expiry and finds work only after
//! the writer died. The first row that expires is appended after its due is armed. Later rows find that due standing.
//! `verification/verus/expiry_invitation` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What this process knows of the row expiry due of a database it serves.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: due_report
pub enum Invited {
    /// None is known to stand.
    Never,
    /// An arm got no answer. The next visit of the seat arms it again.
    Unanswered,
    /// One stands at this microsecond or before it.
    At(i64),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn reviewed(next: i64, now: i64) -> int {
    let from = if next < now { now } else { next };
    if from > i64::MAX - REVIEW { i64::MAX as int } else { from + REVIEW }
}

/// A due that is known to come after `now`.
pub open spec fn ahead(invited: Invited, now: i64) -> bool { invited matches Invited::At(at) && now < at }

// lean-link: due_report = RTDB.Due.Report.armCovered
pub open spec fn covered_arm_spec(invited: Invited, known: bool, now: i64) -> bool {
    match invited {
        Invited::Never => false,
        Invited::At(due) => known || now < due,
        Invited::Unanswered => true,
    }
}

// lean-link: due_report = RTDB.Due.Report.afterFire
pub open spec fn after_fire_spec(again: Option<i64>) -> Invited {
    match again {
        Some(due) => Invited::At(due),
        None => Invited::Never,
    }
}

} // verus!

/// The microseconds from the next expiry to the due. A row whose writer died goes at most this much later, and a database
/// whose rows expire all the time is looked at this often.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const REVIEW: i64 = 3_600_000_000;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reviewed(next, now)))]
pub fn review_at(next: i64, now: i64) -> i64 {
    let from = if next < now { now } else { next };
    if from > i64::MAX - REVIEW { i64::MAX } else { from + REVIEW }
}

/// An uncertain arm belongs to the seat. A standing due still covers a known expiry while its fire is in progress.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == covered_arm_spec(invited, known, now),
        out <==> ahead(invited, now) || invited is Unanswered || (invited is At && known),
))]
pub fn covered_arm(invited: Invited, known: bool, now: i64) -> bool {
    match invited {
        Invited::At(at) => now < at || known,
        Invited::Unanswered => true,
        Invited::Never => false,
    }
}

/// What the seat records under its lock before returning the fire's answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after_fire_spec(again)))]
pub fn after_fire(again: Option<i64>) -> Invited {
    match again {
        None => Invited::Never,
        Some(at) => Invited::At(at),
    }
}

/// When to arm the due before the writer appends a row that expires at `row`, and `None` where one stands or the seat's
/// next visit arms it. `next` is the first expiry that the writer already knows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> ahead(invited, now) || invited is Unanswered || (invited is At && next is Some),
        out is Some ==> out->0 == reviewed(if next is Some && next->0 < row { next->0 } else { row }, now),
))]
pub fn writer_owes(invited: Invited, next: Option<i64>, row: i64, now: i64) -> Option<i64> {
    if covered_arm(invited, next.is_some(), now) { return None; }
    let first = match next {
        Some(next) => if next < row { next } else { row },
        None => row,
    };
    Some(review_at(first, now))
}

/// When a visit of the seat arms the due, and `None` while the standing one serves. A due that has just come is being
/// fired, and its fire names the next time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (invited matches Invited::At(at) && at <= reviewed(next, now) && now - at < REVIEW),
        out is Some ==> out->0 == reviewed(next, now),
))]
pub fn seat_owes(invited: Invited, next: i64, now: i64) -> Option<i64> {
    let latest = review_at(next, now);
    match invited {
        Invited::Never => Some(latest),
        Invited::Unanswered => Some(latest),
        Invited::At(at) => if at > latest || now as i128 - at as i128 >= REVIEW as i128 { Some(latest) } else { None },
    }
}

/// When the due comes again after it found the writer alive, and `None` where the database owes none. A due ahead of `now`
/// stays although no expiry is known, since the append that it was armed for may still be on its way.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        next is Some ==> out is Some && out->0 == reviewed(next->0, now),
        next is None ==> out is Some == ahead(invited, now),
        next is None && out is Some ==> invited == Invited::At(out->0),
))]
pub fn fired(invited: Invited, next: Option<i64>, now: i64) -> Option<i64> {
    match next {
        Some(next) => Some(review_at(next, now)),
        None => match invited {
            Invited::At(at) => if now < at { Some(at) } else { None },
            Invited::Never => None,
            Invited::Unanswered => None,
        },
    }
}

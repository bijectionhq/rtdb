//! The verdict of an `unchanged` guard.
//!
//! The guard's caller read an answer at its basis, and its commit is admitted only when the answer is the same at the
//! commit. [`unchanged_conflict`] decides that from what the predecessor shows, and asks each version itself: the caller
//! only copies out what a version holds ([`Seen`]) and says whether the filter selects it.
//! Lean `RTDB.Transaction.GuardAnswers` says what the verdict means for the answer.

#![allow(unexpected_cfgs)]

use rtdb_typed_model::filter::instants;
use crate::judge::judge_step::image_in_window;

#[cfg(verus_keep_ghost)]
use {rtdb_typed_model::filter::instants::{crossed, reaches}, rtdb_value::valid_time::meets};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the judge reads of a version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Seen {
    pub from: i64,
    /// `None` holds for ever.
    pub to: Option<i64>,
    pub expires: Option<i64>,
    /// The valid time that the guard names admits the version. A guard of the present does not ask it.
    pub admitted: bool,
}

/// What the judge looks for in a version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Ask {
    /// A changed version that the guard selects at the read or at the commit.
    Changed,
    /// A selected version that expired by the commit.
    Expired,
    /// A selected version that holds at only one of the read's present and the commit.
    Moved,
}

/// The instants that an `unchanged` guard is judged at. Only [`Question::at`] makes one.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Question {
    /// The read's present, where the guard selects the present.
    present: Option<i64>,
    /// The end of the window from the read's present through the commit.
    until: Option<i64>,
    commit: i64,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The version expired by `at`. Lean `RTDB.Transaction.GuardAnswers.ended`.
// lean-link: unchanged_guard = RTDB.Transaction.GuardAnswers.ended
pub open spec fn dead(expires: Option<i64>, at: i64) -> bool {
    match expires { Some(end) => end <= at, None => false }
}

/// The guard's valid time can select the version at the read or at the commit. Lean `GuardAnswers.wanted`.
// lean-link: unchanged_guard = RTDB.Transaction.GuardAnswers.wanted
pub open spec fn asked(present: Option<i64>, until: Option<i64>, admitted: bool, from: i64, to: Option<i64>) -> bool {
    match present { Some(instant) => meets(from, to, instant, until), None => admitted }
}

/// Time alone took the version into the present or out of it. Lean `GuardAnswers.crosses`.
// lean-link: unchanged_guard = RTDB.Transaction.GuardAnswers.crosses
pub open spec fn moves(present: Option<i64>, commit: i64, from: i64, to: Option<i64>, expires: Option<i64>) -> bool {
    match present { Some(instant) => !dead(expires, commit) && crossed(from, to, instant, commit), None => false }
}

impl Question {
    pub closed spec fn read_at(self) -> Option<i64> { self.present }
    pub closed spec fn ends(self) -> Option<i64> { self.until }
    pub closed spec fn judged_at(self) -> i64 { self.commit }

    pub open spec fn wants(self, ask: Ask, seen: Seen) -> bool {
        &&& asked(self.read_at(), self.ends(), seen.admitted, seen.from, seen.to)
        &&& match ask {
            Ask::Changed => true,
            Ask::Expired => dead(seen.expires, self.judged_at()),
            Ask::Moved => moves(self.read_at(), self.judged_at(), seen.from, seen.to, seen.expires),
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Question {
    /// The question of a guard over the present of `present`, or over a fixed valid time, at a commit of time `commit`.
    /// `None` for a commit ordered before the read's present: the versions that the guard selects cannot judge it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None <==> (present matches Some(instant) && commit < instant),
        out matches Some(question) ==> {
            &&& question.read_at() == present
            &&& question.judged_at() == commit
            &&& present matches Some(instant) ==> instant <= commit && reaches(question.ends(), commit)
        },
    ))]
    pub fn at(present: Option<i64>, commit: i64) -> Option<Self> {
        let until = match present {
            Some(instant) => {
                if commit < instant { return None; }
                instants::through(instant, commit)
            }
            None => None,
        };
        Some(Self { present, until, commit })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.wants(ask, seen)))]
    fn asks(&self, ask: Ask, seen: Seen) -> bool {
        let selected = match self.present {
            Some(instant) => rtdb_value::valid_time::overlaps(seen.from, seen.to, instant, self.until),
            None => seen.admitted,
        };
        let expired = match seen.expires {
            Some(end) => end <= self.commit,
            None => false,
        };
        selected && match ask {
            Ask::Changed => true,
            Ask::Expired => expired,
            Ask::Moved => match self.present {
                Some(instant) => !expired && instants::moved(seen.from, seen.to, instant, self.commit),
                None => false,
            },
        }
    }
}

/// What an `unchanged` guard finds between its basis and the predecessor. Only [`unchanged_conflict`] makes one.
#[derive(Clone, Copy)]
struct Observed {
    /// The first change of the registry that selects the guard's places.
    registry: Option<u64>,
    /// A change of the whole table: a drop, a restore or a schema change.
    wholesale: Option<u64>,
    /// An erase that removed a selected image.
    redacted: Option<u64>,
    /// The first change of a selected image.
    image: Option<u64>,
    /// A selected row of the basis expired by the commit's time.
    expired: bool,
    /// A selected row entered or left the present between the basis and the commit's time.
    moved: bool,
}

/// What the predecessor shows an `unchanged` guard of the time after its basis.
pub struct Shown<'a, R> {
    /// The first change of the registry that selects the guard's places.
    pub registry: Option<u64>,
    /// A change of the whole table: a drop, a restore or a schema change.
    pub wholesale: Option<u64>,
    /// An erase that removed a selected image.
    pub redacted: Option<u64>,
    /// The images of every change at the guard's places, each with the position of the change.
    pub images: &'a [(u64, R)],
    /// The rows there that were live at the basis and can expire.
    pub expiring: &'a [R],
    /// The stored versions there, for a guard of the present.
    pub stored: &'a [R],
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: unchanged_guard = RTDB.Transaction.UnchangedAnswer.NoneAfter
pub open spec fn none_after(at: Option<u64>, since: u64) -> bool { at matches Some(change) ==> change <= since }

/// Nothing the guard names changed after `since`.
// lean-link: unchanged_guard = RTDB.Transaction.UnchangedAnswer.SawNothing
pub open spec fn saw_nothing(
    registry: Option<u64>, wholesale: Option<u64>, redacted: Option<u64>, image: Option<u64>, expired: bool, moved: bool, since: u64,
) -> bool {
    &&& registry is None
    &&& image is None
    &&& none_after(wholesale, since)
    &&& none_after(redacted, since)
    &&& !expired
    &&& !moved
}

impl Observed {
    spec fn holds(self, since: u64) -> bool {
        saw_nothing(self.registry, self.wholesale, self.redacted, self.image, self.expired, self.moved, since)
    }
}

pub type Picks<R> = spec_fn(R) -> bool;
pub type Sees<R> = spec_fn(R) -> Seen;

/// None of `rows` is `picked`. Lean `RTDB.Transaction.GuardAnswers.NonePicked`.
// lean-link: unchanged_guard = RTDB.Transaction.GuardAnswers.NonePicked
pub open spec fn none_picked<R>(rows: spec_fn(R) -> bool, picked: spec_fn(R) -> bool) -> bool {
    forall|row: R| #[trigger] rows(row) ==> !picked(row)
}

/// The caller reads every version as `seen` and answers `chosen` for it, or refuses.
pub open spec fn tells<R, E, Reads: Fn(&R) -> Seen, Chooses: Fn(&R) -> Result<bool, E>>(
    reads: Reads, chooses: Chooses, seen: Sees<R>, chosen: Picks<R>,
) -> bool {
    &&& forall|row: R| #[trigger] call_requires(reads, (&row,))
    &&& forall|row: R, reply: Seen| #[trigger] call_ensures(reads, (&row,), reply) ==> reply == seen(row)
    &&& forall|row: R| #[trigger] call_requires(chooses, (&row,))
    &&& forall|row: R, reply: bool| #[trigger] call_ensures(chooses, (&row,), Ok::<bool, E>(reply)) ==> reply == chosen(row)
}

/// The judge found the version.
pub open spec fn hit<R>(question: Question, ask: Ask, seen: Sees<R>, chosen: Picks<R>, row: R) -> bool {
    question.wants(ask, seen(row)) && chosen(row)
}

pub open spec fn total_reads<R, Reads: Fn(&R) -> Seen>(reads: Reads) -> bool {
    &&& forall|row: R| #[trigger] call_requires(reads, (&row,))
    &&& forall|row: R, a: Seen, b: Seen|
        #[trigger] call_ensures(reads, (&row,), a) && #[trigger] call_ensures(reads, (&row,), b) ==> a == b
}

pub open spec fn seen_of<R, Reads: Fn(&R) -> Seen>(reads: Reads) -> Sees<R> {
    |row: R| choose|reply: Seen| call_ensures(reads, (&row,), reply)
}

pub open spec fn total_chooses<R, E, Chooses: Fn(&R) -> Result<bool, E>>(chooses: Chooses) -> bool {
    &&& forall|row: R| #[trigger] call_requires(chooses, (&row,))
    &&& forall|row: R, a: bool, b: bool|
        #[trigger] call_ensures(chooses, (&row,), Ok::<bool, E>(a))
        && #[trigger] call_ensures(chooses, (&row,), Ok::<bool, E>(b)) ==> a == b
}

pub open spec fn chosen_of<R, E, Chooses: Fn(&R) -> Result<bool, E>>(chooses: Chooses) -> Picks<R> {
    |row: R| choose|reply: bool| call_ensures(chooses, (&row,), Ok::<bool, E>(reply))
}

proof fn total_tells<R, E, Reads: Fn(&R) -> Seen, Chooses: Fn(&R) -> Result<bool, E>>(reads: Reads, chooses: Chooses)
    requires total_reads(reads), total_chooses(chooses),
    ensures tells(reads, chooses, seen_of(reads), chosen_of(chooses)),
{
    assert forall|row: R, reply: Seen| #[trigger] call_ensures(reads, (&row,), reply) implies reply == seen_of(reads)(row) by {
        assert(exists|y: Seen| call_ensures(reads, (&row,), y));
        let c = choose|y: Seen| call_ensures(reads, (&row,), y);
        assert(call_ensures(reads, (&row,), c));
        assert(seen_of(reads)(row) == c);
    }
    assert forall|row: R, reply: bool| #[trigger] call_ensures(chooses, (&row,), Ok::<bool, E>(reply))
        implies reply == chosen_of(chooses)(row) by {
        assert(exists|y: bool| call_ensures(chooses, (&row,), Ok::<bool, E>(y)));
        let c = choose|y: bool| call_ensures(chooses, (&row,), Ok::<bool, E>(y));
        assert(call_ensures(chooses, (&row,), Ok::<bool, E>(c)));
        assert(chosen_of(chooses)(row) == c);
    }
}
}

/// The earlier of two optional positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (left, right) {
        (Some(a), Some(b)) => Some(if b < a { b } else { a }),
        (Some(a), None) => Some(a),
        (None, right) => right,
    }),
))]
fn earlier(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(a), Some(b)) => Some(if b < a { b } else { a }),
        (Some(a), None) => Some(a),
        (None, right) => right,
    }
}

impl Observed {
    /// The first conflict, or `None` exactly when nothing the guard names changed after `since`. A row that expired or
    /// moved without a write conflicts at the predecessor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out is None <==> self.holds(since),
    ))]
    fn first_conflict(self, since: u64, predecessor: u64) -> Option<u64> {
        let wholesale = match self.wholesale {
            Some(at) if since < at => Some(at),
            _ => None,
        };
        let redacted = match self.redacted {
            Some(at) if since < at => Some(at),
            _ => None,
        };
        let unwritten = if self.expired || self.moved { Some(predecessor) } else { None };
        earlier(earlier(earlier(self.image, wholesale), earlier(self.registry, redacted)), unwritten)
    }
}

/// Judges an `unchanged` guard from what its predecessor shows: the first conflict, or `None` only when no selected image
/// changed after `since`, no selected row of the basis expired, none entered or left the present, no erase removed a
/// selected image and neither the table nor the registry changed. Every version is asked, also after a conflict, so a row
/// the caller may not read refuses the decision wherever it lies. `Err(None)` when the evidence is not of this predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total_reads(reads), total_chooses(chooses),
    ensures out == Ok::<Option<u64>, Option<E>>(None) ==> {
        &&& none_picked(|image: (u64, R)| shown.images@.contains(image) && since < image.0,
            |image: (u64, R)| hit(*question, Ask::Changed, seen_of(reads), chosen_of(chooses), image.1))
        &&& none_picked(|row: R| shown.expiring@.contains(row), |row: R| hit(*question, Ask::Expired, seen_of(reads), chosen_of(chooses), row))
        &&& none_picked(|row: R| shown.stored@.contains(row), |row: R| hit(*question, Ask::Moved, seen_of(reads), chosen_of(chooses), row))
        &&& saw_nothing(shown.registry, shown.wholesale, shown.redacted, None, false, false, since)
    },
))]
pub fn unchanged_conflict<R, E, Reads: Fn(&R) -> Seen, Chooses: Fn(&R) -> Result<bool, E>>(
    question: &Question, shown: Shown<'_, R>, since: u64, predecessor: u64, reads: Reads, chooses: Chooses,
) -> Result<Option<u64>, Option<E>> {
    #[cfg(verus_keep_ghost)]
    let seen: Ghost<Sees<R>> = verus_exec_expr! { Ghost(seen_of(reads)) };
    #[cfg(verus_keep_ghost)]
    let chosen: Ghost<Picks<R>> = verus_exec_expr! { Ghost(chosen_of(chooses)) };
    #[cfg(verus_keep_ghost)]
    proof! { total_tells(reads, chooses); }
    let mut image: Option<u64> = None;
    let mut index: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= shown.images@.len(),
            tells(reads, chooses, seen@, chosen@),
            forall|i: int| 0 <= i < index && since < (#[trigger] shown.images@[i]).0
                && (image matches Some(first) ==> shown.images@[i].0 < first)
                ==> !hit(*question, Ask::Changed, seen@, chosen@, shown.images@[i].1),
        decreases shown.images@.len() - index,
    ))]
    while index < shown.images.len() {
        let position = shown.images[index].0;
        let row = &shown.images[index].1;
        match image_in_window(since, predecessor, position) {
            None => return Err(None),
            Some(false) => {}
            Some(true) => if question.asks(Ask::Changed, reads(row)) {
                match chooses(row) {
                    Err(refused) => return Err(Some(refused)),
                    Ok(false) => {}
                    Ok(true) => image = earlier(image, Some(position)),
                }
            },
        }
        index += 1;
    }
    let mut expired = false;
    index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= shown.expiring@.len(),
            tells(reads, chooses, seen@, chosen@),
            !expired ==> forall|i: int| 0 <= i < index ==> !hit(*question, Ask::Expired, seen@, chosen@, #[trigger] shown.expiring@[i]),
        decreases shown.expiring@.len() - index,
    ))]
    while index < shown.expiring.len() {
        let row = &shown.expiring[index];
        if question.asks(Ask::Expired, reads(row)) {
            match chooses(row) {
                Err(refused) => return Err(Some(refused)),
                Ok(found) => if found { expired = true; },
            }
        }
        index += 1;
    }
    let mut moved = false;
    index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= shown.stored@.len(),
            tells(reads, chooses, seen@, chosen@),
            !moved ==> forall|i: int| 0 <= i < index ==> !hit(*question, Ask::Moved, seen@, chosen@, #[trigger] shown.stored@[i]),
        decreases shown.stored@.len() - index,
    ))]
    while index < shown.stored.len() {
        let row = &shown.stored[index];
        if question.asks(Ask::Moved, reads(row)) {
            match chooses(row) {
                Err(refused) => return Err(Some(refused)),
                Ok(found) => if found { moved = true; },
            }
        }
        index += 1;
    }
    let observed = Observed {
        registry: shown.registry, wholesale: shown.wholesale, redacted: shown.redacted, image, expired, moved,
    };
    let conflict = observed.first_conflict(since, predecessor);
    #[cfg(verus_keep_ghost)]
    proof! {
        if conflict is None {
            assert forall|image: (u64, R)| shown.images@.contains(image) && since < image.0
                implies !#[trigger] hit(*question, Ask::Changed, seen@, chosen@, image.1) by {
                let i = choose|i: int| 0 <= i < shown.images@.len() && #[trigger] shown.images@[i] == image;
                assert(shown.images@[i].0 == image.0);
            }
            assert forall|row: R| shown.expiring@.contains(row) implies !#[trigger] hit(*question, Ask::Expired, seen@, chosen@, row) by {
                let i = choose|i: int| 0 <= i < shown.expiring@.len() && #[trigger] shown.expiring@[i] == row;
                assert(!hit(*question, Ask::Expired, seen@, chosen@, shown.expiring@[i]));
            }
            assert forall|row: R| shown.stored@.contains(row) implies !#[trigger] hit(*question, Ask::Moved, seen@, chosen@, row) by {
                let i = choose|i: int| 0 <= i < shown.stored@.len() && #[trigger] shown.stored@[i] == row;
                assert(!hit(*question, Ask::Moved, seen@, chosen@, shown.stored@[i]));
            }
        }
    }
    Ok(conflict)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn seen(from: i64, to: Option<i64>, expires: Option<i64>) -> Seen { Seen { from, to, expires, admitted: true } }

    fn judged(question: &Question, images: &[(u64, Seen)], expiring: &[Seen], stored: &[Seen]) -> Result<Option<u64>, Option<()>> {
        let shown = Shown { registry: None, wholesale: None, redacted: None, images, expiring, stored };
        unchanged_conflict(question, shown, 4, 9, |row| *row, |_| Ok(true))
    }

    #[test]
    fn a_commit_before_the_present_has_no_question() {
        assert_eq!(Question::at(Some(8), 7), None);
        assert!(Question::at(Some(8), 8).is_some());
        assert!(Question::at(None, i64::MIN).is_some());
    }

    #[test]
    fn the_first_changed_version_that_holds_through_the_commit_conflicts() {
        let present = Question::at(Some(5), 8).unwrap();
        let later = (7, seen(8, None, None));
        assert_eq!(judged(&present, &[later, (6, seen(9, None, None)), (6, seen(0, Some(5), None))], &[], &[]), Ok(Some(7)));
        assert_eq!(judged(&present, &[later, (6, seen(0, None, None))], &[], &[]), Ok(Some(6)));
        assert_eq!(judged(&present, &[(4, seen(0, None, None))], &[], &[]), Ok(None), "the basis already had it");
        assert_eq!(judged(&present, &[(10, seen(9, None, None))], &[], &[]), Err(None), "a later predecessor's evidence");
    }

    #[test]
    fn time_alone_conflicts_at_the_predecessor() {
        let present = Question::at(Some(5), 8).unwrap();
        assert_eq!(judged(&present, &[], &[seen(0, None, Some(8))], &[]), Ok(Some(9)));
        assert_eq!(judged(&present, &[], &[seen(0, None, Some(9))], &[]), Ok(None));
        assert_eq!(judged(&present, &[], &[], &[seen(6, None, None)]), Ok(Some(9)));
        assert_eq!(judged(&present, &[], &[], &[seen(6, None, Some(7))]), Ok(None), "it is dead at the commit");
        assert_eq!(judged(&present, &[], &[], &[seen(0, None, None)]), Ok(None));
        let fixed = Question::at(None, 8).unwrap();
        assert_eq!(judged(&fixed, &[], &[], &[seen(6, None, None)]), Ok(None), "a fixed valid time does not move");
        assert_eq!(judged(&fixed, &[(7, Seen { admitted: false, ..seen(6, None, None) })], &[], &[]), Ok(None));
    }

    #[test]
    fn a_row_that_may_not_be_read_refuses_also_after_a_conflict() {
        let question = Question::at(None, 8).unwrap();
        let images = [(6, seen(0, None, None)), (7, seen(1, None, None))];
        let shown = Shown { registry: None, wholesale: None, redacted: None, images: &images, expiring: &[], stored: &[] };
        let verdict = unchanged_conflict(&question, shown, 4, 9, |row| *row, |row| if row.from == 1 { Err("hidden") } else { Ok(true) });
        assert_eq!(verdict, Err(Some("hidden")));
    }
}

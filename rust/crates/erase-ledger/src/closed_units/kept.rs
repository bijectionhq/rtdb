//! What a decision learns of a unit that only a page of the runs knows, without a read in its turn.
//!
//! The first question starts one fetch beside the turn and gets no answer. The caller refuses and asks again, and by then the
//! answer is kept. An answer never goes wrong: the runs that it was asked of never change, and other runs have answers of their
//! own.
//!
//! The answers have a number of places, which follows from the memory of the node, and each place beyond the first few is paid
//! for. A unit without a place stands in one line. Whoever comes first gets the next free place, and all who ask for the same
//! unit stand there once. A place is free again after a bounded time, also where its unit is asked for all the time, so the
//! line always moves on. Whoever stops asking leaves the line. Where the line is full too, a new unit is refused like the
//! others and stands nowhere. Nobody ever guesses.
//!
//! Verus area `closed_units`.
#![allow(unexpected_cfgs)]

use rtdb_unit_store::digest_step::digest_is;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many places there are at least. The ledger that opens the runs is charged for them, as it is for its filters.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const LEAST_KEPT: usize = 256;

/// What one place costs, with its share of the map. The proof counts with the number itself.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const SLOT_BYTES: usize = 128;

/// How many units stand in the line at most.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const LONGEST_LINE: usize = 1_024;

/// How long a fetch may take, for how long its answer is kept at least, and for how long nobody has to repeat its question to
/// keep its place in the line, in milliseconds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const KEPT_MILLIS: u64 = 30_000;

/// What is kept for a unit. The times are those of a clock that never goes back. A question changes neither of them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Slot {
    Fetching { since: u64 },
    Known { closed: bool, read: u64 },
}

/// What a question does.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Step {
    /// The page was read.
    Say(bool),
    /// A fetch runs. Give no answer.
    Wait,
    /// The unit has no place, or its fetch takes too long. It stands in the line, and there is no answer.
    Stand,
}

/// A unit in the line, and when it was asked for last.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Waiting {
    pub(crate) unit: [u8; 32],
    pub(crate) asked: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn over(from: u64, now: u64) -> bool { now > from && now - from > KEPT_MILLIS }

impl Slot {
    pub(crate) open spec fn at(self) -> u64 {
        match self { Slot::Fetching { since } => since, Slot::Known { read, .. } => read }
    }
}

/// Whether somebody still asks for the unit.
pub(crate) open spec fn asks(now: u64) -> spec_fn(Waiting) -> bool { |one: Waiting| !over(one.asked, now) }

/// The question about `unit` at `now` is entered in the line at `at`, and nobody else's is.
pub(crate) open spec fn entered(before: Seq<Waiting>, after: Seq<Waiting>, unit: Seq<u8>, now: u64, at: int) -> bool {
    &&& 0 <= at < after.len()
    &&& after[at].unit@ == unit && after[at].asked == now
    &&& at < before.len() ==> before[at].unit@ == unit
    &&& before.len() <= after.len() <= before.len() + 1
    &&& after.len() > before.len() ==> at == before.len()
    &&& forall|i: int| 0 <= i < before.len() && i != at ==> #[trigger] after[i] == before[i]
}

}

/// Whether more than [`KEPT_MILLIS`] passed since `from`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == over(from, now)))]
fn is_over(from: u64, now: u64) -> bool { now > from && now - from > KEPT_MILLIS }

/// Whether the place of `slot` is free for another unit: its answer was kept long enough, or its fetch takes too long.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == over(slot.at(), now)))]
pub(crate) fn may_leave(slot: Slot, now: u64) -> bool {
    is_over(match slot { Slot::Fetching { since } => since, Slot::Known { read, .. } => read }, now)
}

/// The step of a question at `now` that finds `slot`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Step::Say(closed) ==> (slot matches Some(Slot::Known { closed: known, .. }) && known == closed),
        slot matches Some(Slot::Known { .. }) ==> out is Say,
        slot is None ==> out is Stand,
        slot matches Some(Slot::Fetching { since }) ==> (if over(since, now) { out is Stand } else { out is Wait }),
))]
pub(crate) fn step(slot: Option<Slot>, now: u64) -> Step {
    match slot {
        Some(Slot::Known { closed, .. }) => Step::Say(closed),
        Some(Slot::Fetching { since }) => if is_over(since, now) { Step::Stand } else { Step::Wait },
        None => Step::Stand,
    }
}

/// How many places there are at most where the node has `limit_bytes` of memory: those beyond the least cost one part in 4,096
/// of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= LEAST_KEPT, (out - LEAST_KEPT) * 128 <= limit_bytes / 4096,
))]
pub(crate) fn most_kept(limit_bytes: usize) -> usize { LEAST_KEPT + limit_bytes / 4096 / 128 }

/// The memory that `places` cost beyond the least, at 128 bytes each. Nobody pays for more than sixteen million of them, so
/// there are never more either.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        places <= LEAST_KEPT ==> out == 0,
        LEAST_KEPT < places <= LEAST_KEPT + 0x100_0000 ==> out == (places - LEAST_KEPT) * 128,
))]
pub(crate) fn price(places: usize) -> usize {
    let beyond = if places > LEAST_KEPT { places - LEAST_KEPT } else { 0 };
    (if beyond > 0x100_0000 { 0x100_0000 } else { beyond }) * 128
}

/// How many places are free where `held` are taken, there are `most`, and `paid` bytes are held for those beyond the least.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out > 0 ==> held + out <= most && (held + out - LEAST_KEPT) * 128 <= paid,
        held < most && held < LEAST_KEPT ==> out > 0,
))]
pub(crate) fn room(held: usize, most: usize, paid: usize) -> usize {
    let paid_for = LEAST_KEPT + paid / 128;
    let places = if paid_for < most { paid_for } else { most };
    if places > held { places - held } else { 0 }
}

/// Enters the question about `unit` in the line: where the unit stands already, or at the end. Answers no, and changes nothing,
/// where it stands nowhere and the line is full.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> exists|at: int| #[trigger] entered(old(line)@, final(line)@, unit@, now, at),
        !out ==> final(line)@ == old(line)@ && old(line)@.len() >= LONGEST_LINE,
        old(line)@.len() <= LONGEST_LINE ==> final(line)@.len() <= LONGEST_LINE,
))]
pub(crate) fn stand(line: &mut Vec<Waiting>, unit: &[u8; 32], now: u64) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= line@.len(), line@ == old(line)@,
        decreases line@.len() - at,
    ))]
    while at < line.len() {
        if digest_is(&line[at].unit, unit) {
            line[at] = Waiting { unit: *unit, asked: now };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(old(line)@[at as int].unit@ == unit@);
                assert(entered(old(line)@, line@, unit@, now, at as int));
            }
            return true;
        }
        at += 1;
    }
    if line.len() >= LONGEST_LINE { return false; }
    line.push(Waiting { unit: *unit, asked: now });
    #[cfg(verus_keep_ghost)]
    proof! { assert(entered(old(line)@, line@, unit@, now, old(line)@.len() as int)); }
    true
}

/// Takes the first `room` units out of the line, in their order. Those for which nobody asks any more leave it too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let asking = old(line)@.filter(asks(now));
        let count = if room < asking.len() { room as int } else { asking.len() as int };
        out@ == asking.take(count) && final(line)@ == asking.skip(count)
    }),
))]
pub(crate) fn call(line: &mut Vec<Waiting>, room: usize, now: u64) -> Vec<Waiting> {
    let mut called: Vec<Waiting> = Vec::new();
    let mut rest: Vec<Waiting> = Vec::new();
    let mut at: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(Seq::filter);
        assert(line@.take(0).filter(asks(now)) =~= Seq::<Waiting>::empty());
        assert(called@ + rest@ =~= Seq::<Waiting>::empty());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= line@.len(), line@ == old(line)@,
            called@.len() <= room, rest@.len() > 0 ==> called@.len() == room,
            called@ + rest@ =~= line@.take(at as int).filter(asks(now)),
        decreases line@.len() - at,
    ))]
    while at < line.len() {
        let one = line[at];
        #[cfg(verus_keep_ghost)]
        proof! {
            let before = line@.take(at as int);
            assert(line@.take(at + 1) =~= before.push(one));
            before.lemma_filter_push(one, asks(now));
        }
        if !is_over(one.asked, now) {
            if called.len() < room { called.push(one); } else { rest.push(one); }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(line@.take(at as int) =~= line@);
        let asking = line@.filter(asks(now));
        assert(called@ =~= asking.take(called@.len() as int));
        assert(rest@ =~= asking.skip(called@.len() as int));
    }
    *line = rest;
    called
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn unit(number: usize) -> [u8; 32] {
        let mut unit = [0; 32];
        unit[..8].copy_from_slice(&number.to_be_bytes());
        unit
    }

    fn names(line: &[Waiting]) -> Vec<[u8; 32]> { line.iter().map(|one| one.unit).collect() }

    /// Unrun.
    #[test]
    fn the_first_in_the_line_goes_first_and_a_repeat_keeps_its_place() {
        let mut line = Vec::new();
        for (number, now) in [(1, 0), (2, 1), (3, 2), (1, 20_000), (3, 20_000)] { assert!(stand(&mut line, &unit(number), now)); }
        assert_eq!(names(&line), [unit(1), unit(2), unit(3)]);
        assert!(call(&mut line, 0, 30_001).is_empty());
        assert_eq!(names(&line), [unit(1), unit(2), unit(3)]);
        assert_eq!(names(&call(&mut line, 1, 30_002)), [unit(1)], "the second one asks no more");
        assert_eq!(names(&line), [unit(3)]);

        let mut line: Vec<_> = (0..LONGEST_LINE).map(|number| Waiting { unit: unit(number), asked: 0 }).collect();
        assert!(!stand(&mut line, &unit(LONGEST_LINE), 1) && stand(&mut line, &unit(5), 1));
        assert_eq!(line.len(), LONGEST_LINE);
    }

    /// Unrun.
    #[test]
    fn a_place_beyond_the_least_is_there_once_it_is_paid_for() {
        assert_eq!([most_kept(0), most_kept(256 << 20), most_kept(8 << 30)], [256, 768, 16_640]);
        assert_eq!(price(LEAST_KEPT + 1), SLOT_BYTES);
        assert_eq!([price(0), price(256), price(257), price(768)], [0, 0, 128, 256 << 8]);
        assert_eq!([room(0, 768, 0), room(256, 768, 0), room(256, 768, price(300)), room(700, 768, usize::MAX)], [256, 0, 44, 68]);
    }
}

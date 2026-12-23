//! What a retained read has taken so far, and the only way to end one.
//!
//! The asynchronous caller asks for a span, offers each frame it is given and reports how the span ended. Every
//! decision on those answers is made here, so a read ends with the frames of one unbroken range: it begins at the floor,
//! the floor leaves nothing below the target unaccounted for, and it reaches the target or stops right before a frame
//! this build cannot read. The Verus area `fold` proves it over any order of answers.

use super::replay_order::{self, Continuation, Pass, Span};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A read in progress. `from` is the first position of the span last asked for.
pub(super) struct Reading<T> {
    target: u64,
    floor: u64,
    last: u64,
    from: u64,
    pass: Pass,
    frames: Vec<T>,
}

/// How a span leaves the read once its answers have ended.
pub(super) enum Settled<T> {
    Complete(u64, Vec<T>),
    Gap,
    More(Reading<T>),
}

#[cfg(verus_keep_ghost)]
verus! {

impl<T> Reading<T> {
    pub(super) closed spec fn target(&self) -> u64 { self.target }

    pub(super) closed spec fn floor(&self) -> u64 { self.floor }

    /// The last position taken, or the one before the floor.
    pub(super) closed spec fn last(&self) -> u64 { self.last }

    pub(super) closed spec fn frames(&self) -> Seq<T> { self.frames@ }

    /// The first position of the span to ask for.
    pub(super) closed spec fn begins(&self) -> u64 { self.from }

    /// The frame at index `i` was taken at position `floor + i`, and no pass asks for less than the target.
    #[verifier::type_invariant]
    closed spec fn unbroken(&self) -> bool {
        &&& 0 < self.floor <= self.target + 1
        &&& self.last == self.floor - 1 + self.frames@.len()
        &&& 0 < self.from <= self.last + 1
        &&& match self.pass {
            Pass::Target(n) => self.target <= n,
            Pass::Head(n) => self.target <= n,
            Pass::Probe => self.target <= self.last,
        }
    }
}

/// `frames` are the frames at `floor` and every position after it, and they reach `target`.
pub(super) open spec fn reaches<T>(floor: u64, frames: Seq<T>, target: u64) -> bool {
    0 < floor <= target + 1 && target <= floor - 1 + frames.len() <= u64::MAX
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Reading<T> {
    /// Nothing taken yet, from the beginning of the log.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.target() == target, out.floor() == 1, out.last() == 0, out.frames() == Seq::<T>::empty(),
    ))]
    pub(super) fn of(target: u64) -> Self {
        Self { target, floor: 1, last: 0, from: 1, pass: Pass::Target(target), frames: Vec::new() }
    }

    /// The first position of the span to ask for.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.begins(), 0 < out <= self.last() + 1,
    ))]
    pub(super) fn from(&self) -> u64 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        self.from
    }

    /// The span reaches the target, or the target is taken already and one more position is asked for.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Span::Through(end) ==>
                (self.target() <= end || (end == self.begins() && self.target() <= self.last())),
            out is Probe ==> self.target() <= self.last() && (newest matches Some(base) && base <= self.begins()),
    ))]
    pub(super) fn span(&self, newest: Option<u64>) -> Span {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        replay_order::retained_span(self.pass, self.from, newest)
    }

    /// Takes the frame at `at`. Refuses one at any other position than the next.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Some) == (at == self.last() + 1),
            out matches Some(next) ==> next.target() == self.target() && next.floor() == self.floor()
                && next.last() == at && next.frames() == self.frames().push(frame),
    ))]
    pub(super) fn take(self, at: u64, frame: T) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        if replay_order::following(self.last) != Some(at) { return None; }
        let mut frames = self.frames;
        frames.push(frame);
        Some(Self { target: self.target, floor: self.floor, last: at, from: self.from, pass: self.pass, frames })
    }

    /// Starts over at the floor a trim left, keeping every head the abandoned read has seen. Refuses a trim that did
    /// not pass the next position, and one after which the target is no longer served.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Some(next) ==> {
            &&& self.last() + 1 < trimmed <= self.target() + 1
            &&& next.target() == self.target()
            &&& next.floor() == trimmed
            &&& next.last() == trimmed - 1
            &&& next.frames() == Seq::<T>::empty()
        },
    ))]
    pub(super) fn trimmed(self, trimmed: u64, head: Option<u64>) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        let required = replay_order::retained_retry(self.pass, self.last, self.target, trimmed, head)?;
        Some(Self {
            target: self.target, floor: trimmed, last: trimmed - 1, from: trimmed, pass: Pass::Target(required),
            frames: Vec::new(),
        })
    }

    /// Ends the read at a frame this build cannot read. Refuses one that is not the next.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Some) == (at == self.last() + 1),
            out matches Some((floor, frames)) ==> floor == self.floor() && frames@ == self.frames()
                && 0 < floor <= self.target() + 1 && at == floor + frames@.len(),
    ))]
    pub(super) fn stopped(self, at: u64) -> Option<(u64, Vec<T>)> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        if replay_order::following(self.last) != Some(at) { return None; }
        Some((self.floor, self.frames))
    }

    /// Settles a span whose answers have ended, with the newest head they named and the base of the newest segment.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Settled::Complete(floor, frames) => floor == self.floor() && frames@ == self.frames()
                && reaches(floor, frames@, self.target()),
            Settled::More(next) => next.target() == self.target() && next.floor() == self.floor()
                && next.last() == self.last() && next.frames() == self.frames(),
            Settled::Gap => true,
        },
    ))]
    pub(super) fn settle(self, head: Option<u64>, newest: Option<u64>) -> Settled<T> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        match replay_order::retained_next(self.pass, self.from, self.last, head, newest) {
            Continuation::Gap => Settled::Gap,
            Continuation::Complete => Settled::Complete(self.floor, self.frames),
            Continuation::Next(pass) => match replay_order::following(self.last) {
                Some(from) => Settled::More(Self {
                    target: self.target, floor: self.floor, last: self.last, from, pass, frames: self.frames,
                }),
                None => Settled::Gap,
            },
        }
    }
}

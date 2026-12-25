//! One record of the store, changed by one exchange over the reading that was judged.
//!
//! A caller gives a step. [`judge`] shows it the record as it was read, and the step rules: keep it, write another value, or
//! refuse. A write becomes a [`Proposal`], which owns the reading it was judged over, so it can go out over that reading and
//! no other. [`Proposal::answered`] says what the store's answer means. A write that did not land is judged again over a new
//! reading: the proposal is gone, and with it the old one. A write whose answer is missing is neither written nor not
//! written, and it ends the exchange as unsettled.
//!
//! [`RegisterStore::exchange`](super::RegisterStore::exchange) holds the loop. It reads, sends and waits, as these types say.
//! Verus area `register_exchange`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a step says of the record that it was shown. It is shown none where the store holds none.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Ruling<T, R> {
    /// The record stays as it is. That covers a record which says already what the caller wants.
    Keep,
    /// This value takes the record's place, if the record is still the one that was shown.
    Write(T),
    /// The caller gets this refusal, and nothing is written.
    Refuse(R),
}

/// How often a value may be offered to a record that keeps changing.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Attempts {
    /// At most so often, and at least once.
    UpTo(usize),
    /// Until the step keeps, refuses or has its value written.
    Unbounded,
}

/// A value and the reading that it was judged over. `H` is that reading, with the tag that names it.
pub(super) struct Proposal<T, H> {
    over: Option<H>,
    next: T,
}

/// One reading once the step ruled on it.
pub(super) enum Judged<T, H, R> {
    Kept(Option<H>),
    Refused(R),
    Write(Proposal<T, H>),
}

/// What is known of a write that was sent. `L` names the record where it landed.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Landing<L> {
    Landed(L),
    /// It did not land, and never will.
    NotLanded,
    /// No answer came, and no reading settled it. It may have landed, or may land yet.
    Unknown,
}

/// What follows a write.
pub(super) enum After<T, L> {
    Written { value: T, at: L },
    /// Read the record again after this pause, and judge what is there then.
    JudgeAgain { pause_micros: u64 },
    /// It did not land, and no attempt is left.
    Contended,
    /// It may have landed.
    Unsettled,
}

/// The attempts that are left, and the pause before the next one.
pub(super) struct Rounds {
    left: Attempts,
    pause_micros: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The step can be asked about this reading.
pub open spec fn askable<T, H, R, F: FnOnce(Option<&H>) -> Ruling<T, R>>(step: F, held: Option<H>) -> bool {
    match held {
        Some(record) => call_requires(step, (Some(&record),)),
        None => call_requires(step, (None::<&H>,)),
    }
}

/// The step rules so on this reading.
pub open spec fn rules<T, H, R, F: FnOnce(Option<&H>) -> Ruling<T, R>>(step: F, held: Option<H>, ruling: Ruling<T, R>) -> bool {
    match held {
        Some(record) => call_ensures(step, (Some(&record),), ruling),
        None => call_ensures(step, (None::<&H>,), ruling),
    }
}

impl<T, H> Proposal<T, H> {
    /// The reading that the value was judged over.
    pub closed spec fn judged_over(self) -> Option<H> { self.over }

    pub closed spec fn proposed(self) -> T { self.next }
}

impl Rounds {
    pub closed spec fn remaining(self) -> Attempts { self.left }
}

/// Another attempt is left after the one that is under way.
pub open spec fn goes_on(left: Attempts) -> bool {
    match left { Attempts::UpTo(left) => left > 1, Attempts::Unbounded => true }
}

/// What is left once the attempt that is under way is spent.
pub open spec fn spent(left: Attempts) -> Attempts {
    match left { Attempts::UpTo(left) => Attempts::UpTo((left - 1) as usize), Attempts::Unbounded => Attempts::Unbounded }
}

}

/// Shows the step the reading, and binds its value to that reading.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires askable(step, held),
    ensures match out {
        Judged::Kept(kept) => kept == held && rules(step, held, Ruling::<T, R>::Keep),
        Judged::Refused(refusal) => rules(step, held, Ruling::<T, R>::Refuse(refusal)),
        Judged::Write(proposal) => {
            &&& proposal.judged_over() == held
            &&& rules(step, held, Ruling::<T, R>::Write(proposal.proposed()))
        },
    },
))]
pub(super) fn judge<T, H, R, F: FnOnce(Option<&H>) -> Ruling<T, R>>(held: Option<H>, step: F) -> Judged<T, H, R> {
    let ruling = match &held {
        Some(record) => step(Some(record)),
        None => step(None),
    };
    match ruling {
        Ruling::Keep => Judged::Kept(held),
        Ruling::Refuse(refusal) => Judged::Refused(refusal),
        Ruling::Write(next) => Judged::Write(Proposal { over: held, next }),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T, H> Proposal<T, H> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(reading) => self.judged_over() == Some(*reading),
        None => self.judged_over() is None,
    }))]
    pub(super) fn over(&self) -> Option<&H> { self.over.as_ref() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.proposed()))]
    pub(super) fn next(&self) -> &T { &self.next }

    /// What the store's answer means. Only a write that landed is told as written, and only one that did not land is judged
    /// again or given up.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match landing {
            Landing::Landed(at) => out == (After::Written { value: self.proposed(), at }),
            Landing::NotLanded => if goes_on(old(rounds).remaining()) { out is JudgeAgain } else { out is Contended },
            Landing::Unknown => out is Unsettled,
        },
        out is JudgeAgain ==> final(rounds).remaining() == spent(old(rounds).remaining()),
    ))]
    pub(super) fn answered<L>(self, landing: Landing<L>, rounds: &mut Rounds) -> After<T, L> {
        match landing {
            Landing::Landed(at) => After::Written { value: self.next, at },
            Landing::NotLanded => match rounds.next() {
                Some(pause_micros) => After::JudgeAgain { pause_micros },
                None => After::Contended,
            },
            Landing::Unknown => After::Unsettled,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Rounds {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.remaining() == attempts))]
    pub(super) fn begin(attempts: Attempts) -> Self { Self { left: attempts, pause_micros: 100 } }

    /// The pause before the next attempt, or `None` where none is left. Pauses double up to 6.4 ms.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> goes_on(old(self).remaining()),
        out is Some ==> final(self).remaining() == spent(old(self).remaining()),
    ))]
    fn next(&mut self) -> Option<u64> {
        if let Attempts::UpTo(left) = self.left {
            if left <= 1 { return None; }
            self.left = Attempts::UpTo(left - 1);
        }
        let pause = self.pause_micros;
        self.pause_micros = if pause < 3_200 { pause * 2 } else { 6_400 };
        Some(pause)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T, R> Ruling<T, R> {
    /// The ruling with its value carried into the form that the record holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self matches Ruling::Write(next) ==> call_requires(form, (next,)),
        ensures match self {
            Ruling::Keep => out is Keep,
            Ruling::Write(next) => out matches Ruling::Write(formed) && call_ensures(form, (next,), formed),
            Ruling::Refuse(refusal) => out == Ruling::<U, R>::Refuse(refusal),
        },
    ))]
    pub fn map<U, F: FnOnce(T) -> U>(self, form: F) -> Ruling<U, R> {
        match self {
            Self::Keep => Ruling::Keep,
            Self::Write(next) => Ruling::Write(form(next)),
            Self::Refuse(refusal) => Ruling::Refuse(refusal),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Clone, R> Ruling<&T, R> {
    /// The ruling with a copy of the value that it lends.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self {
        Ruling::Keep => out is Keep,
        Ruling::Write(lent) => out matches Ruling::Write(copy) && cloned::<T>(*lent, copy),
        Ruling::Refuse(refusal) => out == Ruling::<T, R>::Refuse(refusal),
    }))]
    pub fn cloned(self) -> Ruling<T, R> {
        match self {
            Self::Keep => Ruling::Keep,
            Self::Write(lent) => Ruling::Write(lent.clone()),
            Self::Refuse(refusal) => Ruling::Refuse(refusal),
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_step_binds_its_value_to_the_reading_it_was_shown() {
        let Judged::Write(proposal) = judge(Some(7), |held| Ruling::<_, ()>::Write(held.map(|held| held + 1))) else { panic!() };
        assert_eq!((proposal.over(), proposal.next()), (Some(&7), &Some(8)));
        assert!(matches!(judge(Some(7), |_| Ruling::<u8, _>::Refuse("no")), Judged::Refused("no")));
        assert!(matches!(judge(Some(7), |_| Ruling::<u8, ()>::Keep), Judged::Kept(Some(7))));
    }

    #[test]
    fn a_missing_answer_is_neither_written_nor_tried_again() {
        let mut rounds = Rounds::begin(Attempts::Unbounded);
        let offer = || Proposal { over: Some(7), next: 8 };
        assert!(matches!(offer().answered::<u8>(Landing::Unknown, &mut rounds), After::Unsettled));
        assert!(matches!(offer().answered(Landing::Landed(3), &mut rounds), After::Written { value: 8, at: 3 }));
    }

    #[test]
    fn a_budget_counts_offers_and_the_pauses_double() {
        let pauses = |attempts, calls: usize| {
            let mut rounds = Rounds::begin(attempts);
            (0..calls).map(|_| rounds.next()).collect::<Vec<_>>()
        };
        assert_eq!(pauses(Attempts::UpTo(0), 1), [None]);
        assert_eq!(pauses(Attempts::UpTo(1), 1), [None]);
        assert_eq!(pauses(Attempts::UpTo(3), 3), [Some(100), Some(200), None]);
        assert_eq!(pauses(Attempts::Unbounded, 8), [100, 200, 400, 800, 1600, 3200, 6400, 6400].map(Some));
    }
}

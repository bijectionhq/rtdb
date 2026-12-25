//! What the store's answer proves of one conditional write or deletion of a register.
//!
//! A mutation can be sent more than once, always with the same bytes and the same condition. So a refusal speaks for its own
//! send alone: an earlier one whose answer was lost may be the very write that the condition now runs into. Only a reading of
//! the record can tell then, and [`proved`] says how much it tells.
//! Verus area `register_answer`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What came back for one send. `D` is what stands now, and `E` the error of the store.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Answer<D, E> {
    /// The store did what it was asked for, or found that it stands already, as after the deletion of a missing record.
    Done(D),
    /// The record was not the one that the send named.
    Refused,
    /// Nobody can say whether the store did it.
    Unanswered,
    /// The store did not do it, for another reason.
    Failed(E),
}

/// What the caller may be told of the whole mutation.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Told<D, E> {
    Done(D),
    /// No send of it was carried out.
    NotDone,
    /// It may have been carried out, or may be yet.
    Unknown,
    /// No send of it was carried out, and this is why.
    Failed(E),
}

/// What the settlement law of Logkeeper says of a mutation without an answer, once the record was read.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Proof {
    /// The record carries the identity of this write.
    Landed,
    /// Another write holds a record that is written once and never deleted.
    Lost,
    /// The record is still as it was before the write.
    Resend,
    /// Another record stands. This write may have been there before it.
    Superseded,
}

/// What a reading that found `S` says of a write without an answer.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Standing<S> {
    Applied(S),
    NotApplied(Option<S>),
    /// Not carried out when the record was read. A send that is still under way can arrive later.
    Pending(Option<S>),
    Unknown(Option<S>),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<D, E> Answer<D, E> {
    /// Whether this send leaves a doubt that no later answer takes away.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Unanswered)))]
    pub(super) fn is_missing(&self) -> bool { matches!(self, Self::Unanswered) }
}

/// What the answer to the last send says of the mutation. `doubt` says that an earlier send of it has no answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match answer {
    Answer::Done(stands) => out == Told::<D, E>::Done(stands),
    Answer::Refused => if doubt { out is Unknown } else { out is NotDone },
    Answer::Unanswered => out is Unknown,
    Answer::Failed(error) => if doubt { out is Unknown } else { out == Told::<D, E>::Failed(error) },
}))]
pub(super) fn told<D, E>(answer: Answer<D, E>, doubt: bool) -> Told<D, E> {
    match answer {
        Answer::Done(stands) => Told::Done(stands),
        Answer::Refused if !doubt => Told::NotDone,
        Answer::Failed(error) if !doubt => Told::Failed(error),
        Answer::Refused | Answer::Unanswered | Answer::Failed(_) => Told::Unknown,
    }
}

/// Whether two readings saw one and the same write. A tag alone does not say so: a store can form it from the bytes, and give
/// it again to equal bytes that were written later.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_tag && same_write)))]
pub(super) fn same_record(same_tag: bool, same_write: bool) -> bool { same_tag && same_write }

/// What the reading that found `shown` says of a write without an answer. The law lands no write that nothing shows, and such
/// a proof would prove nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match proof {
    Proof::Landed => match shown {
        Some(record) => out == Standing::Applied(record),
        None => out == Standing::Unknown(shown),
    },
    Proof::Lost => out == Standing::NotApplied(shown),
    Proof::Resend => out == Standing::Pending(shown),
    Proof::Superseded => out == Standing::Unknown(shown),
}))]
pub(super) fn proved<S>(proof: Proof, shown: Option<S>) -> Standing<S> {
    match proof {
        Proof::Landed => match shown {
            Some(record) => Standing::Applied(record),
            None => Standing::Unknown(None),
        },
        Proof::Lost => Standing::NotApplied(shown),
        Proof::Resend => Standing::Pending(shown),
        Proof::Superseded => Standing::Unknown(shown),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_refusal_behind_a_lost_answer_is_unknown() {
        assert_eq!(told::<(), _>(Answer::Failed("denied"), false), Told::Failed("denied"));
        assert_eq!(told::<(), _>(Answer::Failed("denied"), true), Told::Unknown);
        assert_eq!(told::<(), ()>(Answer::Refused, false), Told::NotDone);
        assert_eq!(told::<(), ()>(Answer::Refused, true), Told::Unknown);
        assert_eq!(told::<(), ()>(Answer::Unanswered, false), Told::Unknown);
        assert_eq!(told::<_, ()>(Answer::Done(7), true), Told::Done(7));
    }

    #[test]
    fn no_write_is_told_as_applied_that_no_reading_shows() {
        assert_eq!(proved(Proof::Landed, Some(7)), Standing::Applied(7));
        assert_eq!(proved::<u8>(Proof::Landed, None), Standing::Unknown(None));
        assert_eq!(proved(Proof::Lost, Some(7)), Standing::NotApplied(Some(7)));
        assert!(!same_record(true, false));
    }
}

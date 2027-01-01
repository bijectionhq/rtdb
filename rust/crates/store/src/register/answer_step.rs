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
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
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
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Told<D, E> {
    Done(D),
    /// No send of it was carried out.
    NotDone,
    /// It may have been carried out, or may be yet.
    Unknown,
    /// No send of it was carried out, and this is why.
    Failed(E),
}

/// What the blob store's settlement rule says of a mutation without an answer, once the record was read.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// What a read-back identifies before the blob store applies the family's write discipline.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WriteEvidence {
    Absent,
    Own,
    Predecessor,
    Other,
}

/// What a reading that found `S` says of a write without an answer.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Standing<S> {
    Applied(S),
    NotApplied(Option<S>),
    /// Not carried out when the record was read. A send that is still under way can arrive later.
    Pending(Option<S>),
    Unknown(Option<S>),
}

/// How an individual send outcome feeds the doubt latch.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SendKind {
    Committed,
    Refused,
    Unknown,
}

/// What the deletion settlement law says of a tagged delete without an answer.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeleteProof {
    Resend,
    Absent,
    Superseded,
}

/// What a reading that found `S` says of a tagged delete without an answer.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum DeleteStanding<S> {
    Pending(S),
    Absent,
    Superseded(S),
}

/// How a settled write maps back into an exchange landing.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum SettledLanding<L> {
    Landed(L),
    NotLanded,
    Unknown,
}

/// Raw provider reply to a tagged deletion.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DeleteReply {
    Deleted,
    Missing,
    Conflict,
}

/// Definite post-state of a completed tagged deletion send.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DeleteDone {
    Deleted,
    Absent,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a 16-byte write identity has at least one non-zero byte.
pub open spec fn non_nil_bytes(bytes: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < bytes.len() && bytes[i] != 0
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<D, E> Answer<D, E> {
    /// Whether this send leaves a doubt that no later answer takes away.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Unanswered)))]
    pub(super) fn is_missing(&self) -> bool { matches!(self, Self::Unanswered) }

    /// Classifies this send answer for the mutation doubt latch.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self {
        Answer::Done(_) => out is Committed,
        Answer::Unanswered => out is Unknown,
        Answer::Refused | Answer::Failed(_) => out is Refused,
    }))]
    pub(super) fn send_kind(&self) -> SendKind {
        match self {
            Self::Done(_) => SendKind::Committed,
            Self::Unanswered => SendKind::Unknown,
            Self::Refused | Self::Failed(_) => SendKind::Refused,
        }
    }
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

/// An exchange sends its offer once. Only a missing answer calls for read-back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match answer {
    Answer::Done(tag) => out == Ok(SettledLanding::Landed(tag)),
    Answer::Refused => out == Ok(SettledLanding::NotLanded),
    Answer::Unanswered => out == Ok(SettledLanding::Unknown),
    Answer::Failed(error) => out == Err(error),
}))]
pub(super) fn offer_reply<D, E>(answer: Answer<D, E>) -> Result<SettledLanding<D>, E> {
    match told(answer, false) {
        Told::Done(tag) => Ok(SettledLanding::Landed(tag)),
        Told::NotDone => Ok(SettledLanding::NotLanded),
        Told::Unknown => Ok(SettledLanding::Unknown),
        Told::Failed(error) => Err(error),
    }
}

/// Compare the entire UUID both when drawing a replacement and when settling it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left == right)))]
pub(super) fn same_write_id(left: u128, right: u128) -> bool { left == right }

/// Whether two readings saw one and the same write. A tag alone does not say so: a store can form it from the bytes, and give
/// it again to equal bytes that were written later.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_tag && same_write)))]
pub(super) fn same_record(same_tag: bool, same_write: bool) -> bool { same_tag && same_write }

/// A replacement supplies the predecessor's identity and whether its tag matches the reading.
/// A create has no predecessor. Only the proposed identity establishes that this write landed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Absent <==> observed is None,
    out is Own <==> observed == Some(proposed),
    out is Predecessor <==> (observed matches Some(id) && id != proposed && predecessor == Some((id, true))),
    out is Other <==> (observed matches Some(id) && id != proposed && predecessor != Some((id, true))),
))]
pub(super) fn write_evidence(proposed: u128, observed: Option<u128>, predecessor: Option<(u128, bool)>) -> WriteEvidence {
    let Some(held) = observed else { return WriteEvidence::Absent };
    if same_write_id(held, proposed) {
        return WriteEvidence::Own;
    }
    let Some((previous, same_tag)) = predecessor else { return WriteEvidence::Other };
    if same_record(same_tag, same_write_id(held, previous)) {
        WriteEvidence::Predecessor
    } else {
        WriteEvidence::Other
    }
}

/// What the reading that found `shown` says of a write without an answer. The law lands no write that nothing shows, and such
/// a proof would prove nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match proven {
    Proof::Landed => match shown {
        Some(record) => out == Standing::Applied(record),
        None => out == Standing::Unknown(shown),
    },
    Proof::Lost => out == Standing::NotApplied(shown),
    Proof::Resend => out == Standing::Pending(shown),
    Proof::Superseded => out == Standing::Unknown(shown),
}))]
pub(super) fn proved<S>(proven: Proof, shown: Option<S>) -> Standing<S> {
    match proven {
        Proof::Landed => match shown {
            Some(record) => Standing::Applied(record),
            None => Standing::Unknown(None),
        },
        Proof::Lost => Standing::NotApplied(shown),
        Proof::Resend => Standing::Pending(shown),
        Proof::Superseded => Standing::Unknown(shown),
    }
}

/// Select the caller's CAS outcome only when the settlement rules out the other outcome.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    proven is Landed ==> out == Some(applied),
    proven is Lost ==> out == Some(conflict),
    out is None <==> (proven is Resend || proven is Superseded),
))]
pub(super) fn write_decision<D>(proven: Proof, applied: D, conflict: D) -> Option<D> {
    match proven {
        Proof::Landed => Some(applied),
        Proof::Lost => Some(conflict),
        Proof::Resend | Proof::Superseded => None,
    }
}

/// Converts a transport or provider error into an `Answer`: unknown-write errors stay unanswered,
/// while definite errors remain failures.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    unknown_write ==> out is Unanswered,
    !unknown_write ==> out == Answer::<D, E>::Failed(error),
))]
pub(super) fn unwritten_answer<D, E>(unknown_write: bool, error: E) -> Answer<D, E> {
    if unknown_write { Answer::Unanswered } else { Answer::Failed(error) }
}

/// Converts an optional CAS tag into an `Answer`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match applied {
    Some(tag) => out == Answer::<T, E>::Done(tag),
    None => out is Refused,
}))]
pub(super) fn cas_reply_answer<T, E>(applied: Option<T>) -> Answer<T, E> {
    match applied {
        Some(tag) => Answer::Done(tag),
        None => Answer::Refused,
    }
}

/// Converts a provider tagged-delete reply into an `Answer`. A missing record is as gone as a deleted one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match reply {
    DeleteReply::Deleted => out == Answer::<DeleteDone, E>::Done(DeleteDone::Deleted),
    DeleteReply::Missing => out == Answer::<DeleteDone, E>::Done(DeleteDone::Absent),
    DeleteReply::Conflict => out is Refused,
}))]
pub(super) fn delete_reply_answer<E>(reply: DeleteReply) -> Answer<DeleteDone, E> {
    match reply {
        DeleteReply::Deleted => Answer::Done(DeleteDone::Deleted),
        DeleteReply::Missing => Answer::Done(DeleteDone::Absent),
        DeleteReply::Conflict => Answer::Refused,
    }
}

/// Projects a settled write proof and optional read-back tag into an exchange landing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match proven {
    Proof::Landed => match shown {
        Some(tag) => out == SettledLanding::Landed(tag),
        None => out is Unknown,
    },
    Proof::Lost => out is NotLanded,
    Proof::Resend | Proof::Superseded => out is Unknown,
}))]
pub(super) fn settled_landing<L>(proven: Proof, shown: Option<L>) -> SettledLanding<L> {
    match proved(proven, shown) {
        Standing::Applied(tag) => SettledLanding::Landed(tag),
        Standing::NotApplied(_) => SettledLanding::NotLanded,
        Standing::Pending(_) | Standing::Unknown(_) => SettledLanding::Unknown,
    }
}

/// A successful read supplies the observed write identity, tag comparison and record together.
/// Only the exact target can still be deleted by a resend.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match shown {
    None => out is Absent,
    Some((held, same_tag, record)) => if held == target && same_tag {
        out == DeleteStanding::Pending(record)
    } else {
        out == DeleteStanding::Superseded(record)
    },
}))]
pub(super) fn settle_tagged_delete<S>(target: u128, shown: Option<(u128, bool, S)>) -> DeleteStanding<S> {
    let Some((held, same_tag, record)) = shown else { return DeleteStanding::Absent };
    if same_record(same_tag, same_write_id(held, target)) {
        DeleteStanding::Pending(record)
    } else {
        DeleteStanding::Superseded(record)
    }
}

/// Whether an envelope's declared format version matches the reader's expected version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (found == expected)))]
pub(crate) fn format_matches(found: u32, expected: u32) -> bool {
    found == expected
}

/// Whether a 16-byte UUID representation is non-nil (has at least one non-zero byte).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == non_nil_bytes(bytes@)))]
#[allow(clippy::indexing_slicing, reason = "The loop index stays below the fixed 16-byte length.")]
pub(super) fn is_non_nil_bytes(bytes: &[u8; 16]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 16,
            forall|k: int| 0 <= k < i ==> bytes@[k] == 0,
        decreases 16 - i,
    ))]
    while i < 16 {
        if bytes[i] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[i as int] != 0); }
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == !(evidence is Absent),
    out.1 == (evidence is Own),
    out.2 == (evidence is Predecessor),
))]
pub(super) fn settlement_flags(evidence: WriteEvidence) -> (bool, bool, bool) {
    match evidence {
        WriteEvidence::Absent => (false, false, false),
        WriteEvidence::Own => (true, true, false),
        WriteEvidence::Predecessor => (true, false, true),
        WriteEvidence::Other => (true, false, false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match raw {
    DeleteReply::Deleted => out == Answer::<D, E>::Done(deleted),
    DeleteReply::Missing => out == Answer::<D, E>::Done(absent),
    DeleteReply::Conflict => out is Refused,
}))]
pub(super) fn delete_result<D, E>(raw: DeleteReply, deleted: D, absent: D) -> Answer<D, E> {
    match delete_reply_answer(raw) {
        Answer::Done(DeleteDone::Deleted) => Answer::Done(deleted),
        Answer::Done(DeleteDone::Absent) => Answer::Done(absent),
        Answer::Refused => Answer::Refused,
        Answer::Unanswered => Answer::Unanswered,
        Answer::Failed(error) => Answer::Failed(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match read {
    None => out == missing,
    Some((same, changed)) => out == if same { unchanged } else { changed },
}))]
pub(super) fn revalidated<T>(read: Option<(bool, T)>, missing: T, unchanged: T) -> T {
    match read {
        None => missing,
        Some((true, _)) => unchanged,
        Some((false, changed)) => changed,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (distinct > limit)))]
pub(super) fn discard_last(distinct: usize, limit: usize) -> bool {
    distinct > limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if short { 1usize } else { normal }))]
pub(super) fn page_size(short: bool, normal: usize) -> usize {
    if short { 1 } else { normal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(key) ==> direct && parsed == Result::<K, E>::Ok(key),
    out is None <==> !direct || parsed is Err,
))]
pub(super) fn direct_child<K, E>(direct: bool, parsed: Result<K, E>) -> Option<K> {
    match parsed {
        Ok(key) if direct => Some(key),
        Ok(_) | Err(_) => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_missing_offer_reply_requires_settlement() {
        assert_eq!(offer_reply::<_, u8>(Answer::Done(7)), Ok(SettledLanding::Landed(7)));
        assert_eq!(offer_reply::<u8, u8>(Answer::Refused), Ok(SettledLanding::NotLanded));
        assert_eq!(offer_reply::<u8, u8>(Answer::Unanswered), Ok(SettledLanding::Unknown));
        assert_eq!(offer_reply::<u8, _>(Answer::Failed(9)), Err(9));
    }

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

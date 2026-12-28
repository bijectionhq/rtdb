//! What one stored head lets a writer do: whether its parts agree, whether a seal, a birth or a restore may go over it.
//!
//! Each step judges one object that was read whole. The write that follows names the tag of that object, so what was
//! judged here is what it replaces.
//!
//! `verification/verus/head_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The numbers of a stored head.
#[derive(Clone, Copy)]
pub(super) struct Stored {
    pub epoch: u64,
    pub last_seal: u64,
    pub version: u64,
    pub recorded: u64,
    /// The position of the pending batch that its cut names.
    pub pending: Option<u64>,
    /// Its cut names no time, no frame and no pending batch.
    pub bare: bool,
}

/// Whether the parts of a stored head agree. The writer that took it is not newer than its last seal, that seal is not newer
/// than the head, and its cut lies within what it recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (head.epoch <= head.last_seal <= head.version
        && (head.pending matches Some(at) ==> at <= head.recorded)
        && (head.recorded == 0 ==> head.bare)),
))]
pub(super) fn coherent(head: Stored) -> bool {
    let within = match head.pending {
        Some(at) => at <= head.recorded,
        None => true,
    };
    head.epoch <= head.last_seal && head.last_seal <= head.version && within && (head.recorded != 0 || head.bare)
}

/// What a reader makes of a head that decoded.
pub(super) enum Readable {
    Yes,
    /// No node wrote it: no replication policy takes the members that it names.
    Unwritten,
    /// Its parts contradict each other. The database exists all the same.
    Contradicts,
    /// It is sound, and another replication policy than the reader's wrote it.
    Elsewhere,
}

/// Damage is told before the policy, because every policy sees it. `one_policy`: one takes the members of every segment that the
/// head names. `other`: it is not the reader's.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unwritten <==> !one_policy,
        out is Contradicts <==> one_policy && !stands,
        out is Elsewhere <==> one_policy && stands && other,
))]
pub(super) fn readable(one_policy: bool, stands: bool, other: bool) -> Readable {
    if !one_policy {
        Readable::Unwritten
    } else if !stands {
        Readable::Contradicts
    } else if other {
        Readable::Elsewhere
    } else {
        Readable::Yes
    }
}

pub(super) enum Over {
    Stands,
    /// The database was split. Its children hold it now.
    Ended,
    Moved,
}

/// Whether a seal that was prepared over version `expected` may go over a head at `version`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stands <==> !split && version == expected,
        out is Ended <==> split,
))]
pub(super) fn seal_over(split: bool, version: u64, expected: u64) -> Over {
    if split {
        Over::Ended
    } else if version != expected {
        Over::Moved
    } else {
        Over::Stands
    }
}

/// The public head that a restore asks to hide.
#[derive(Clone, Copy)]
pub(super) struct Basis {
    pub same_database: bool,
    pub cold: bool,
    pub epoch: u64,
    pub last_seal: u64,
    pub version: u64,
}

pub(super) enum Claim {
    Ours,
    /// The object is of another database or of another pool.
    Foreign,
    Moved,
}

/// Whether the head is the parked one that the restore chose, at `expected` or changed since then only in its annex.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ours <==> head.same_database && head.cold && head.epoch == epoch
            && head.last_seal <= expected <= head.version,
        out is Foreign <==> !head.same_database,
))]
pub(super) fn claims(head: Basis, epoch: u64, expected: u64) -> Claim {
    if !head.same_database {
        Claim::Foreign
    } else if head.epoch != epoch || expected < head.last_seal || expected > head.version || !head.cold {
        Claim::Moved
    } else {
        Claim::Ours
    }
}

/// Whether the database is parked in another pool, which alone ends its restores. `exact` compares the pool too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_database && !exact)))]
pub(super) fn parked_elsewhere(exact: bool, same_database: bool) -> bool {
    same_database && !exact
}

/// The birth evidence of a head, against the one to publish.
#[derive(Clone, Copy)]
pub(super) enum Held {
    Nothing,
    Same,
    Other,
}

pub(super) enum Birth {
    Write,
    /// It is published already.
    Stands,
    /// The head bears another birth. A database is born once.
    Refused,
    /// The head is not the open one of the database.
    Busy,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stands <==> held is Same,
        out is Refused <==> held is Other,
        out is Write <==> held is Nothing && hot && same_database,
        out is Busy <==> held is Nothing && !(hot && same_database),
))]
pub(super) fn birth_over(held: Held, hot: bool, same_database: bool) -> Birth {
    match held {
        Held::Same => Birth::Stands,
        Held::Other => Birth::Refused,
        Held::Nothing => if hot && same_database { Birth::Write } else { Birth::Busy },
    }
}

/// A stored birth is immutable, even when the head has since moved.
/// With no prior birth a missing opening is corruption, while a different opening is busy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stands <==> prior@.len() > 0 && prior@ == evidence@,
        out is Write <==> prior@.len() == 0 && opening == Some((true, true)),
        out is Refused <==> (prior@.len() > 0 && prior@ != evidence@)
            || (prior@.len() == 0 && opening is None),
        out is Busy <==> prior@.len() == 0 && opening is Some && opening != Some((true, true)),
))]
pub(super) fn publication(prior: &[u8], evidence: &[u8], opening: Option<(bool, bool)>) -> Birth {
    let held = if prior.is_empty() {
        Held::Nothing
    } else {
        let equal = prior == evidence;
        #[cfg(verus_keep_ghost)]
        proof! {
            if equal { assert(prior@ =~= evidence@); }
            if prior@ == evidence@ { assert(equal); }
        }
        if equal { Held::Same } else { Held::Other }
    };
    match opening {
        Some((hot, database)) => birth_over(held, hot, database),
        None => match held {
            Held::Same => Birth::Stands,
            Held::Other | Held::Nothing => Birth::Refused,
        },
    }
}

/// Whether the head shows a later restore than the one at the supplied marker.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match last { Some(latest) => marker < latest, None => false },
))]
// lean-link: seat_ownership = RTDB.System.PrivateRestore.coveredMarker
pub(super) fn restored_past(last: Option<u64>, marker: u64) -> bool {
    match last {
        Some(at) => at > marker,
        None => false,
    }
}

/// What a seal keeps of the predecessor of the writer that it lets in: only a head that a writer has keeps one. `opened` is the
/// predecessor that the open segment names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match opened {
        Some(named) => out == Some((epoch, named)),
        None => out is None,
    },
))]
pub(super) fn held_predecessor<T>(opened: Option<T>, epoch: u64) -> Option<(u64, T)> {
    match opened {
        Some(named) => Some((epoch, named)),
        None => None,
    }
}

/// The predecessor of the writer of `epoch`, if the head is still open and was sealed for that writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match held {
        Some(kept) => out == (if hot && kept.0 == epoch { Some(kept.1) } else { None::<T> }),
        None => out is None,
    },
))]
pub(super) fn told_predecessor<T>(hot: bool, epoch: u64, held: Option<(u64, T)>) -> Option<T> {
    match held {
        Some((at, named)) => if hot && at == epoch { Some(named) } else { None },
        None => None,
    }
}

/// Only a replication mismatch asks for a second read under the other policy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match read {
        Ok(birth) => Some(Ok(birth)),
        Err((differs, refusal)) => if differs { None } else { Some(Err(refusal)) },
    },
))]
pub(super) fn written_birth<T, E>(read: Result<T, (bool, E)>) -> Option<Result<T, E>> {
    match read {
        Ok(birth) => Some(Ok(birth)),
        Err((true, _)) => None,
        Err((false, refusal)) => Some(Err(refusal)),
    }
}

/// Only a lost comparison lets the publisher try again on a fresh head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match reply {
        Ok(_) => Ok(true),
        Err((lost, error)) => if lost { Ok(false) } else { Err(error) },
    },
))]
pub(super) fn publication_reply_step<T, E>(reply: Result<T, (bool, E)>) -> Result<bool, E> {
    match reply {
        Ok(_) => Ok(true),
        Err((true, _)) => Ok(false),
        Err((false, error)) => Err(error),
    }
}

/// A missing head and a failed read both leave retirement unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match read { Ok(head) => head, Err(_) => None },
))]
pub(super) fn retirement_read_step<T, E>(read: Result<Option<T>, E>) -> Option<T> {
    match read {
        Ok(head) => head,
        Err(_) => None,
    }
}

pub(super) enum RetirementRead<R> {
    Retired(R),
    OtherRetirement,
    InspectHead,
}

/// Only an exact tombstone settles this order. A non-tombstone still needs a public head decode.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == RetirementRead::Retired(receipt) <==> same == Some(true),
    out is OtherRetirement <==> same == Some(false),
    out is InspectHead <==> same is None,
))]
pub(super) fn retirement_receipt<R>(receipt: R, same: Option<bool>) -> RetirementRead<R> {
    match same {
        Some(true) => RetirementRead::Retired(receipt),
        Some(false) => RetirementRead::OtherRetirement,
        None => RetirementRead::InspectHead,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_birth_and_an_unrelated_refusal_are_final() {
        assert_eq!(written_birth::<Option<u8>, u8>(Ok(None)), Some(Ok(None)));
        assert_eq!(written_birth::<_, u8>(Ok(Some(7))), Some(Ok(Some(7))));
        assert_eq!(written_birth::<u8, _>(Err((false, 9))), Some(Err(9)));
        assert_eq!(written_birth::<u8, _>(Err((true, 9))), None);
    }

    #[test]
    fn only_a_lost_publication_retries() {
        assert_eq!(publication_reply_step::<_, u8>(Ok(7)), Ok(true));
        assert_eq!(publication_reply_step::<(), _>(Err((true, 8))), Ok(false));
        assert_eq!(publication_reply_step::<(), _>(Err((false, 9))), Err(9));
    }

    #[test]
    fn only_a_present_head_can_settle_retirement() {
        assert_eq!(retirement_read_step::<_, ()>(Ok(Some(7))), Some(7));
        assert_eq!(retirement_read_step::<u8, ()>(Ok(None)), None);
        assert_eq!(retirement_read_step::<u8, _>(Err(9)), None);
    }

    #[test]
    fn only_the_same_retirement_returns_the_requested_receipt() {
        assert!(matches!(retirement_receipt(7, Some(true)), RetirementRead::Retired(7)));
        assert!(matches!(retirement_receipt(7, Some(false)), RetirementRead::OtherRetirement));
        assert!(matches!(retirement_receipt(7, None), RetirementRead::InspectHead));
    }
}

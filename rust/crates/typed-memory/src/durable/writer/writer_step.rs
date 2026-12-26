//! What a turn of the single writer still owes its journal, and which bytes of it a decision carries.
//!
//! `verification/verus/w22_c02_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the engine made of a submission.
pub(super) enum Judged<A, R, E> {
    /// Another epoch stands. There is no answer.
    Refused(E),
    /// An answer that takes no position.
    Settled(A),
    /// An answer whose record takes the next position.
    Decided(A, R),
}

/// What has to be in the journal before the answer of a turn leaves.
pub(super) enum Owed<T> {
    Nothing,
    /// A clock was folded and no decision has carried it yet.
    Clock,
    /// The effect, which carries a clock that is still pending.
    Effect(T),
}

#[derive(Clone, Copy)]
// lean-link: embedded_wal
pub(super) enum ReplyPath { Direct, Group }

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn owed_by<T>(clock: bool, effect: Option<T>) -> Owed<T> {
    match effect {
        Some(effect) => Owed::Effect(effect),
        None => if clock { Owed::Clock } else { Owed::Nothing },
    }
}

/// The bytes by which a decision states a clock. Without a clock there are none.
pub open spec fn clock_bytes(clock: Option<Vec<u8>>) -> Seq<u8> {
    match clock {
        Some(bytes) => bytes@,
        None => Seq::empty(),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match order {
        Err(epoch) => out == Judged::<A, R, E>::Refused(epoch),
        Ok((answer, None)) => out == Judged::<A, R, E>::Settled(answer),
        Ok((answer, Some(record))) => out == Judged::<A, R, E>::Decided(answer, record),
    },
))]
pub(super) fn judged<A, R, E>(order: Result<(A, Option<R>), E>) -> Judged<A, R, E> {
    match order {
        Err(epoch) => Judged::Refused(epoch),
        Ok((answer, None)) => Judged::Settled(answer),
        Ok((answer, Some(record))) => Judged::Decided(answer, record),
    }
}

/// One record settles both: an effect is never written beside a clock of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owed_by(clock, effect)))]
pub(super) fn owed<T>(clock: bool, effect: Option<T>) -> Owed<T> {
    match effect {
        Some(effect) => Owed::Effect(effect),
        None => if clock { Owed::Clock } else { Owed::Nothing },
    }
}

/// The sequence of the entry that a replay reads after `sequence`, if one is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> sequence == u64::MAX,
        out matches Some(next) ==> next == sequence + 1,
))]
pub(super) fn following(sequence: u64) -> Option<u64> {
    if sequence == u64::MAX { None } else { Some(sequence + 1) }
}

/// The decisions that a replay has to read. A checkpoint covers no later decision than the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires checkpoint <= sequence,
    ensures checkpoint + out == sequence,
))]
pub(super) fn decisions_since(sequence: u64, checkpoint: u64) -> u64 {
    sequence - checkpoint
}

/// Only a reply from this group may leave. Even an old receipt is
/// dependent on the prefix observed by its current turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same && start <= required && required <= through),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.groupCovers
pub(super) fn group_covers(same: bool, start: u64, required: u64, through: u64) -> bool {
    if !same { return false; }
    start <= required && required <= through
}

/// A lone session reference means the rotation capture was lost.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (failed || holders == Some(1usize)),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.sessionStopped
pub(super) fn session_stopped(failed: bool, holders: Option<usize>) -> bool {
    failed || matches!(holders, Some(1))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!stopped && ((path is Group && grouped) || (path is Direct && !grouped))),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.permitsReply
pub(super) fn permits_reply(path: ReplyPath, grouped: bool, stopped: bool) -> bool {
    if stopped { return false; }
    match path {
        ReplyPath::Direct => !grouped,
        ReplyPath::Group => grouped,
    }
}

/// A deferred reply may be bound only after the turn's last effect has taken its clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!stopped && !pending)))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.turnSettled
pub(super) fn turn_settled(stopped: bool, pending: bool) -> bool {
    !pending && !stopped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (log && 0 < pos && ((pos == head && time == stamp) || (pos < head && time < stamp))),
    out ==> pos <= head && time <= stamp,
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.receiptOrigin
pub(super) fn receipt_origin(log: bool, pos: u64, time: i64, head: u64, stamp: i64) -> bool {
    log && pos != 0 && if pos == head { time == stamp } else { pos < head && time < stamp }
}

/// Resolving an erase can consume an intervening position.
/// Only the empty database has no predecessor clock to exceed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same && previous < next && (previous == 0 || time < stamp)),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.submissionAdvance
pub(super) fn submission_advance(same: bool, previous: u64, time: i64, next: u64, stamp: i64) -> bool {
    if !same || next <= previous { return false; }
    previous == 0 || stamp > time
}

/// Of the controls, only a register can advance, and only by one position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (register && next as nat == previous as nat + 1),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.registerAdvance
pub(super) fn register_advance(register: bool, previous: u64, next: u64) -> bool {
    if !register { return false; }
    match following(previous) { Some(position) => position == next, None => false }
}

/// Whether a field of a decision states anything. An absent field has no bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> field@.len() > 0))]
pub(super) fn states(field: &[u8]) -> bool {
    field.len() > 0
}

/// The clock that a submission folds behind its effect. One that moves nothing is not written.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == clock_bytes(clock)))]
pub(super) fn following_clock(clock: Option<Vec<u8>>) -> Vec<u8> {
    match clock {
        Some(bytes) => bytes,
        None => Vec::new(),
    }
}

/// The clock that the next decision carries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == clock_bytes(*clock)))]
pub(super) fn pending_clock(clock: &Option<Vec<u8>>) -> &[u8] {
    match clock {
        Some(bytes) => bytes.as_slice(),
        None => {
            let none: &[u8] = &[];
            #[cfg(verus_keep_ghost)]
            proof! { assert(none@ =~= Seq::<u8>::empty()); }
            none
        }
    }
}

/// The decision in a sealed entry, whose seal comes behind its `length` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires length <= entry@.len(),
    ensures out@ == entry@.subrange(0, length as int),
))]
pub(super) fn before_seal(entry: &[u8], length: usize) -> &[u8] {
    let (decision, _seal) = entry.split_at(length);
    decision
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_lost_rotation_stops_both_reply_paths_and_a_pending_clock_blocks_deferral() {
        assert!(!session_stopped(false, None));
        assert!(!session_stopped(false, Some(2)));
        assert!(session_stopped(true, Some(2)));
        let lost = session_stopped(false, Some(1));
        assert!(lost);
        for path in [ReplyPath::Direct, ReplyPath::Group] {
            assert!(!permits_reply(path, false, lost));
            assert!(!permits_reply(path, true, lost));
        }
        assert!(permits_reply(ReplyPath::Group, true, false));
        assert!(!permits_reply(ReplyPath::Direct, true, false));
        assert!(permits_reply(ReplyPath::Direct, false, false));
        assert!(!permits_reply(ReplyPath::Group, false, false));
        assert!(turn_settled(false, false));
        assert!(!turn_settled(false, true));
        assert!(!turn_settled(lost, false));
    }

    #[test]
    fn a_register_takes_one_position_and_a_submission_can_follow_an_intervening_erase() {
        assert!(submission_advance(true, 0, i64::MAX, 1, i64::MIN));
        assert!(submission_advance(true, 4, -1, 6, 0));
        assert!(!submission_advance(true, 4, 0, 5, 0));
        assert!(!submission_advance(false, 4, 0, 5, 1));
        assert!(!submission_advance(true, 4, 0, 4, 1));
        assert!(register_advance(true, 4, 5));
        assert!(!register_advance(true, 4, 6));
        assert!(!register_advance(false, 4, 5));
        assert!(!register_advance(true, u64::MAX, 0));
    }

    #[test]
    fn an_effect_carries_the_clock_and_a_clock_alone_is_written_once() {
        assert!(matches!(owed(true, Some(7)), Owed::Effect(7)));
        assert!(matches!(owed(false, Some(7)), Owed::Effect(7)));
        assert!(matches!(owed::<u8>(true, None), Owed::Clock));
        assert!(matches!(owed::<u8>(false, None), Owed::Nothing));
    }

    #[test]
    fn only_a_recorded_answer_is_decided() {
        assert!(matches!(judged::<_, u8, u8>(Err(3)), Judged::<u8, _, _>::Refused(3)));
        assert!(matches!(judged::<_, u8, u8>(Ok((4, None))), Judged::Settled(4)));
        assert!(matches!(judged::<_, _, u8>(Ok((4, Some(5)))), Judged::Decided(4, 5)));
    }

    #[test]
    fn no_sequence_follows_the_last_one() {
        assert_eq!(following(0), Some(1));
        assert_eq!(following(u64::MAX - 1), Some(u64::MAX));
        assert_eq!(following(u64::MAX), None);
    }
}

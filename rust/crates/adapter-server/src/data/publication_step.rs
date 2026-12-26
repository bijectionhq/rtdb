//! Which writer a call about a publication is for.
//!
//! The Verus area `publication_writer` proves that a stage or an abandon that names a writer epoch reaches the writer of that
//! epoch and no other, and that no epoch stands between a Publish and its receipt.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The three calls about a publication.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Step {
    Stage,
    Publish,
    Abandon,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WriterLookup {
    Rebound,
    Ask(Option<u64>),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum StageField {
    Part,
    Lease,
}

/// A stage binds its part to the exact keeper time supplied by the caller.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match (part, until) {
        (None, _) => out == Err(StageField::Part),
        (Some(_), None) => out == Err(StageField::Lease),
        (Some(body), Some(time)) => out == Ok((body, time)),
    },
))]
pub(super) fn stage_inputs<T>(part: Option<T>, until: Option<i64>) -> Result<(T, i64), StageField> {
    match (part, until) {
        (None, _) => Err(StageField::Part),
        (Some(_), None) => Err(StageField::Lease),
        (Some(body), Some(time)) => Ok((body, time)),
    }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReplySeal<C, S> {
    Local,
    MissingSigner,
    Sign(C, S),
}

/// A capability without its pool signer cannot take the local delivery path.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Local <==> scoped is None,
        out is MissingSigner <==> (scoped matches Some((_, None))),
        scoped matches Some((capability, Some(signer))) ==> out == ReplySeal::Sign(capability, signer),
))]
pub(super) fn reply_seal<C, S>(scoped: Option<(C, Option<S>)>) -> ReplySeal<C, S> {
    match scoped {
        None => ReplySeal::Local,
        Some((_, None)) => ReplySeal::MissingSigner,
        Some((capability, Some(signer))) => ReplySeal::Sign(capability, signer),
    }
}

/// A fresh reservation requires the same writer support as exercising an existing ticket.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !ticket && !reserve,
))]
pub(super) fn requires_turn(ticket: bool, reserve: bool) -> bool {
    ticket || reserve
}

/// The database name is required. A part name is also bounded by the maximum key size.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes > 0 && (maximum matches Some(bound) ==> bytes <= bound)),
))]
pub(super) fn name_fits(bytes: usize, maximum: Option<usize>) -> bool {
    match maximum {
        Some(bound) => bytes > 0 && bytes <= bound,
        None => bytes > 0,
    }
}

/// Even a receipt lookup must stay in the database the caller addressed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Rebound <==> named != serving,
    named == serving && step is Publish ==> out == WriterLookup::Ask(None),
    named == serving && !(step is Publish) ==> out == WriterLookup::Ask(epoch),
))]
pub(super) fn writer_lookup(step: Step, named: u128, serving: u128, epoch: Option<u64>) -> WriterLookup {
    if named != serving {
        return WriterLookup::Rebound;
    }
    WriterLookup::Ask(asks_at(step, epoch))
}

/// The epoch at which the writer is asked for. A Publish that was already decided is answered with its receipt, whichever
/// writer serves now, so its epoch is compared behind the receipt, when the writer orders it. The others have no receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        step is Publish ==> out is None,
        !(step is Publish) ==> out == named,
))]
pub(super) fn asks_at(step: Step, named: Option<u64>) -> Option<u64> {
    match step {
        Step::Publish => None,
        Step::Stage | Step::Abandon => named,
    }
}

/// Whether the writer that serves is the one that was asked for. It can change between the call and its answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (asked matches Some(epoch) ==> epoch == serving),
))]
pub(super) fn is_asked(asked: Option<u64>, serving: u64) -> bool {
    match asked {
        Some(epoch) => epoch == serving,
        None => true,
    }
}

/// A publication can omit its terminal. An erasing terminal must never be treated as an omitted one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match terminal {
        None => out == Ok(None),
        Some((part, false)) => out == Ok(Some(part)),
        Some((part, true)) => out == Err(part),
    },
))]
pub(super) fn admit_terminal<T>(terminal: Option<(T, bool)>) -> Result<Option<T>, T> {
    match terminal {
        None => Ok(None),
        Some((part, false)) => Ok(Some(part)),
        Some((part, true)) => Err(part),
    }
}

/// Only a definite refusal can settle pins. Keep the exact key paired with that refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if open { Err(refusal) } else { Ok((refusal, key)) },
))]
pub(super) fn pin_settlement<E, K>(open: bool, refusal: E, key: K) -> Result<(E, K), E> {
    if open { Err(refusal) } else { Ok((refusal, key)) }
}

/// A retired cut cannot settle a publication whose earlier use of the key is unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cut_retired && prior_use_unknown),
))]
pub(super) fn missing_receipt(prior_use_unknown: bool, cut_retired: bool) -> bool {
    prior_use_unknown && cut_retired
}

/// End of the next nonempty page, capped before adding so even the final short page fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> offset >= length || limit == 0,
        out matches Some(end) ==> offset < end && end <= length
            && end <= offset + limit && (end == length || end == offset + limit),
))]
pub(super) fn page_end(offset: usize, length: usize, limit: usize) -> Option<usize> {
    if offset >= length || limit == 0 {
        return None;
    }
    if length - offset <= limit {
        Some(length)
    } else {
        Some(offset + limit)
    }
}

/// Advance the cursor by exactly the range handed to the transport.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> *old(cursor) >= length || limit == 0,
        out is None ==> *final(cursor) == *old(cursor),
        out matches Some(span) ==> span.0 == *old(cursor) && span.1 == *final(cursor)
            && span.0 < span.1 && span.1 <= length && span.1 <= span.0 + limit
            && (span.1 == length || span.1 == span.0 + limit),
))]
pub(super) fn take_page(cursor: &mut usize, length: usize, limit: usize) -> Option<(usize, usize)> {
    let start = *cursor;
    let end = match page_end(start, length, limit) {
        Some(end) => end,
        None => return None,
    };
    *cursor = end;
    Some((start, end))
}

/// A conditional publish needs a terminal part even if no mutations were supplied.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> globals == 0 && !incarnation,
        out matches Some(count) ==> count == (if existing + globals <= u64::MAX {
            existing + globals
        } else {
            u64::MAX as int
        }),
))]
pub(super) fn terminal_update(existing: u64, globals: u64, incarnation: bool) -> Option<u64> {
    if globals == 0 && !incarnation {
        return None;
    }
    Some(existing.saturating_add(globals))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_stage_requires_both_fields_and_preserves_the_signed_keeper_time() {
        assert_eq!(stage_inputs::<u8>(None, None), Err(StageField::Part));
        assert_eq!(stage_inputs(None::<u8>, Some(0)), Err(StageField::Part));
        assert_eq!(stage_inputs(Some(5), None), Err(StageField::Lease));
        for time in [i64::MIN, 0, i64::MAX] {
            assert_eq!(stage_inputs(Some(5), Some(time)), Ok((5, time)));
        }
    }

    #[test]
    fn only_a_local_reply_can_leave_without_a_pool_signature() {
        assert_eq!(reply_seal::<u8, u8>(None), ReplySeal::Local);
        assert_eq!(reply_seal(Some((3, None::<u8>))), ReplySeal::MissingSigner);
        assert_eq!(reply_seal(Some((3, Some(7)))), ReplySeal::Sign(3, 7));
    }

    #[test]
    fn a_ticket_and_a_request_each_need_turn_support() {
        assert!(!requires_turn(false, false));
        assert!(requires_turn(true, false));
        assert!(requires_turn(false, true));
        assert!(requires_turn(true, true));
    }

    #[test]
    fn a_rebound_database_never_reaches_a_writer_even_for_a_publish_receipt() {
        for step in [Step::Stage, Step::Publish, Step::Abandon] {
            for epoch in [None, Some(0), Some(u64::MAX)] {
                assert_eq!(writer_lookup(step, 1, 1 + (1u128 << 127), epoch), WriterLookup::Rebound);
                assert_eq!(writer_lookup(step, 1, 1, epoch), WriterLookup::Ask(asks_at(step, epoch)));
            }
        }
    }

    #[test]
    fn only_a_non_erasing_terminal_can_be_attached() {
        assert_eq!(admit_terminal::<u8>(None), Ok(None));
        assert_eq!(admit_terminal(Some((9, false))), Ok(Some(9)));
        assert_eq!(admit_terminal(Some((9, true))), Err(9));
    }

    #[test]
    fn an_open_publication_never_asks_to_release_the_pins() {
        assert_eq!(pin_settlement(true, 5, 9), Err(5));
        assert_eq!(pin_settlement(false, 5, 9), Ok((5, 9)));
    }

    #[test]
    fn only_a_retired_cut_with_unknown_use_bypasses_the_writer_answer() {
        assert!(missing_receipt(true, true));
        assert!(!missing_receipt(false, true));
        assert!(!missing_receipt(true, false));
        assert!(!missing_receipt(false, false));
    }

    #[test]
    fn a_final_short_page_stops_at_the_commitment_length() {
        assert_eq!(page_end(0, 5, 3), Some(3));
        assert_eq!(page_end(3, 5, 3), Some(5));
        assert_eq!(page_end(5, 5, 3), None);
        assert_eq!(page_end(usize::MAX - 1, usize::MAX, 3), Some(usize::MAX));
    }

    #[test]
    fn a_zero_limit_never_consumes_the_remaining_page() {
        let mut cursor = 3;
        assert_eq!(take_page(&mut cursor, 5, 0), None);
        assert_eq!(take_page(&mut cursor, 5, 2), Some((3, 5)));
        assert_eq!(take_page(&mut cursor, 5, 2), None);
        assert_eq!(cursor, 5);
    }

    #[test]
    fn an_incarnation_alone_creates_a_terminal_without_counting_a_global() {
        assert_eq!(terminal_update(0, 0, true), Some(0));
        assert_eq!(terminal_update(7, 0, false), None);
        assert_eq!(terminal_update(7, 3, false), Some(10));
        assert_eq!(terminal_update(u64::MAX, 1, false), Some(u64::MAX));
    }

    #[test]
    fn only_a_publish_asks_for_whichever_writer_serves() {
        for step in [Step::Stage, Step::Abandon] {
            assert!(!is_asked(asks_at(step, Some(4)), 5) && is_asked(asks_at(step, Some(5)), 5));
            assert!(is_asked(asks_at(step, None), 5));
        }
        assert!(is_asked(asks_at(Step::Publish, Some(4)), 5));
    }
}

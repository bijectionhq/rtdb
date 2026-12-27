//! Reply shape checks that precede opening a signed frame or reporting an unsigned claim.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (named@ == database@)))]
pub(super) fn same_database(named: &[u8], database: &[u8; 16]) -> bool {
    let same = named == database.as_slice();
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(named@ =~= database@); } }
    same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named@ == database@ && cell@ == expected@),
))]
pub(super) fn is_in_scope(named: &[u8], database: &[u8; 16], cell: &str, expected: &str) -> bool {
    let same = same_database(named, database);
    same && cell == expected
}

/// Identity is checked before looking for evidence of a recorded refusal.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum UnsignedHeader {
    Foreign,
    RecordedEvidence,
    Bare,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Foreign <==> named@ != database@,
    out is RecordedEvidence <==> named@ == database@ && evidence,
    out is Bare <==> named@ == database@ && !evidence,
))]
pub(super) fn unsigned_header(named: &[u8], database: &[u8; 16], evidence: bool) -> UnsignedHeader {
    if !same_database(named, database) {
        return UnsignedHeader::Foreign;
    }
    if evidence { UnsignedHeader::RecordedEvidence } else { UnsignedHeader::Bare }
}

/// This runs after checking the signed decision, including the replay rule.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!required || quorum)))]
// lean-link: write_told = RTDB.Core.WriteTold.proofSuffices
pub(super) fn proof_suffices(required: bool, quorum: bool) -> bool {
    !required || quorum
}

/// Neither the signed birth alone nor the unsigned description alone establishes the requested class.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (signed && stated)))]
pub(super) fn policy_matches(signed: bool, stated: bool) -> bool {
    signed && stated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (exact && genesis > 0 && seal > 0)))]
pub(super) fn seal_is_whole(exact: bool, genesis: usize, seal: usize) -> bool {
    exact && genesis != 0 && seal != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (created == stated_created)))]
pub(super) fn birth_form_matches(created: bool, stated_created: bool) -> bool {
    created == stated_created
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> entries > 0))]
pub(super) fn names_any(entries: usize) -> bool {
    entries != 0
}

/// A decision cannot have been recorded at genesis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> position > 0))]
pub(super) fn is_decided_at(position: u64) -> bool {
    position != 0
}

/// Paired evidence still needs the frame, writer and commit checks.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ErasedForm<S, F> {
    Malformed,
    Unsigned,
    Open(S, F),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unsigned <==> (position > 0 && sealed is None && frame is None && !commit && !timed),
    out is Open <==> (position > 0 && sealed is Some && frame is Some),
    out matches ErasedForm::Open(s, f) ==> sealed == Some(s) && frame == Some(f),
))]
pub(super) fn erased_form<S, F>(
    position: u64, sealed: Option<S>, frame: Option<F>, commit: bool, timed: bool,
) -> ErasedForm<S, F> {
    if !is_decided_at(position) {
        return ErasedForm::Malformed;
    }
    match (sealed, frame) {
        (Some(s), Some(f)) => ErasedForm::Open(s, f),
        (None, None) if !commit && !timed => ErasedForm::Unsigned,
        _ => ErasedForm::Malformed,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!recorded && reason)))]
// lean-link: write_told = RTDB.Core.WriteTold.unsignedRefusal
pub(super) fn is_unrecorded(recorded: bool, reason: bool) -> bool {
    !recorded && reason
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const NOT_APPLIED: i32 = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAY_HAVE_APPLIED: i32 = 2;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refusal {
    Malformed,
    NotApplied,
    NothingAppended,
    MayHaveApplied,
}

/// Nothing appended here leaves open the outcome of another exchange under the same key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NotApplied <==> (!recorded && reason && effect == NOT_APPLIED && !nothing),
    out is NothingAppended <==> (!recorded && reason && effect == MAY_HAVE_APPLIED && nothing),
    out is MayHaveApplied <==> (!recorded && reason && effect == MAY_HAVE_APPLIED && !nothing),
))]
pub(super) fn unrecorded_refusal(recorded: bool, reason: bool, effect: i32, nothing: bool) -> Refusal {
    if !is_unrecorded(recorded, reason) {
        return Refusal::Malformed;
    }
    match (effect, nothing) {
        (NOT_APPLIED, false) => Refusal::NotApplied,
        (MAY_HAVE_APPLIED, true) => Refusal::NothingAppended,
        (MAY_HAVE_APPLIED, false) => Refusal::MayHaveApplied,
        _ => Refusal::Malformed,
    }
}

/// Nonapplication settles the key only if the writer judged the refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if raw is NotApplied && !judged { Refusal::MayHaveApplied } else { raw },
))]
pub(super) fn writer_effect(raw: Refusal, judged: bool) -> Refusal {
    match raw {
        Refusal::NotApplied if !judged => Refusal::MayHaveApplied,
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_checked_replay_gets_no_exception_to_a_quorum_requirement() {
        assert!(proof_suffices(false, false));
        assert!(proof_suffices(false, true));
        assert!(proof_suffices(true, true));
        assert!(!proof_suffices(true, false));
    }

    #[test]
    fn an_unsigned_answer_checks_the_whole_database_before_its_evidence() {
        let expected = [7; 16];
        let mut other = expected;
        other[15] = 8;
        for present in [false, true] {
            for named in [[7; 15].as_slice(), other.as_slice(), [7; 17].as_slice()] {
                assert_eq!(unsigned_header(named, &expected, present), UnsignedHeader::Foreign);
            }
        }
        assert_eq!(unsigned_header(&expected, &expected, true), UnsignedHeader::RecordedEvidence);
        assert_eq!(unsigned_header(&expected, &expected, false), UnsignedHeader::Bare);
    }

    #[test]
    fn erased_evidence_requires_a_positive_cut_and_either_both_halves_or_neither() {
        for position in [0, 1, u64::MAX] {
            for sealed in [None, Some(12)] {
                for frame in [None, Some(31)] {
                    for commit in [false, true] {
                        for timed in [false, true] {
                            let form = erased_form(position, sealed, frame, commit, timed);
                            match (position, sealed, frame, commit, timed) {
                                (0, ..) => assert!(matches!(form, ErasedForm::Malformed)),
                                (_, Some(_), Some(_), _, _) => assert!(matches!(form, ErasedForm::Open(12, 31))),
                                (_, None, None, false, false) => assert!(matches!(form, ErasedForm::Unsigned)),
                                _ => assert!(matches!(form, ErasedForm::Malformed)),
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn only_a_writer_judgment_confirms_nonapplication() {
        assert_eq!(super::writer_effect(Refusal::NotApplied, false), Refusal::MayHaveApplied);
        assert_eq!(super::writer_effect(Refusal::NotApplied, true), Refusal::NotApplied);
        for raw in [Refusal::Malformed, Refusal::NothingAppended, Refusal::MayHaveApplied] {
            assert_eq!(super::writer_effect(raw, false), raw);
            assert_eq!(super::writer_effect(raw, true), raw);
        }
    }

    #[test]
    fn a_missing_reason_or_a_recorded_cut_precludes_every_unsigned_refusal() {
        for effect in [i32::MIN, 0, NOT_APPLIED, MAY_HAVE_APPLIED, i32::MAX] {
            for nothing in [false, true] {
                assert_eq!(unrecorded_refusal(false, false, effect, nothing), Refusal::Malformed);
                assert_eq!(unrecorded_refusal(true, true, effect, nothing), Refusal::Malformed);
                if effect != NOT_APPLIED && effect != MAY_HAVE_APPLIED {
                    assert_eq!(unrecorded_refusal(false, true, effect, nothing), Refusal::Malformed);
                }
            }
        }
        assert_eq!(unrecorded_refusal(false, true, NOT_APPLIED, true), Refusal::Malformed);
        assert_eq!(unrecorded_refusal(false, true, MAY_HAVE_APPLIED, true), Refusal::NothingAppended);
    }
}

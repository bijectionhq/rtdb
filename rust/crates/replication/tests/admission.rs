use rtdb_replication::{TermFence, TermPosition, Verdict};
use rtdb_types::{Term, TermSequence};

#[test]
fn term_seven_duplicate_then_gap_voids_delayed_records_until_a_new_claim() {
    let mut fence = TermFence::from_boundary(Term(6), None).unwrap();
    assert!(fence.admit(Term(7), Some(TermSequence(0))).unwrap().opens_term());
    assert_eq!(fence.admit(Term(7), Some(TermSequence(1))).unwrap().verdict, Verdict::Apply);
    assert_eq!(fence.admit(Term(7), Some(TermSequence(1))).unwrap().verdict, Verdict::Discarded);
    assert_eq!(fence.admit(Term(7), Some(TermSequence(3))).unwrap().verdict, Verdict::Voided);
    assert_eq!(fence.admit(Term(7), Some(TermSequence(2))).unwrap().verdict, Verdict::Discarded);
    assert_eq!(fence.position(), TermPosition::Voided);
    assert!(fence.admit(Term(8), Some(TermSequence(0))).unwrap().opens_term());
    assert_eq!(fence.admit(Term(8), Some(TermSequence(1))).unwrap().verdict, Verdict::Apply);
}

#[test]
fn a_losing_claim_neither_applies_nor_voids_the_winning_term() {
    let mut fence = TermFence::from_boundary(Term(1), Some(TermSequence(1))).unwrap();
    assert_eq!(fence.admit(Term(1), Some(TermSequence(0))).unwrap().verdict, Verdict::Discarded);
    assert_eq!(fence.admit(Term(1), None).unwrap().verdict, Verdict::Discarded);
    assert_eq!(fence.admit(Term(1), Some(TermSequence(2))).unwrap().verdict, Verdict::Apply);
}

#[test]
fn boundary_sequence_seeds_the_next_admissible_record() {
    let mut fence = TermFence::from_boundary(Term(3), Some(TermSequence(6))).unwrap();
    assert_eq!(fence.admit(Term(3), Some(TermSequence(8))).unwrap().verdict, Verdict::Voided);
    assert_eq!(fence.admit(Term(3), Some(TermSequence(7))).unwrap().verdict, Verdict::Discarded);
}

#[test]
fn a_new_term_without_its_claim_is_voided_immediately() {
    let mut fence = TermFence::from_boundary(Term(3), None).unwrap();
    assert_eq!(fence.admit(Term(4), Some(TermSequence(1))).unwrap().verdict, Verdict::Voided);
    assert_eq!(fence.highest_term(), Term(4));
    assert_eq!(fence.admit(Term(4), Some(TermSequence(0))).unwrap().verdict, Verdict::Discarded);
}

#[test]
fn a_higher_unsequenced_term_is_void_from_its_first_record() {
    let mut fence = TermFence::from_boundary(Term(1), Some(TermSequence(6))).unwrap();
    let admission = fence.admit(Term(2), None).unwrap();
    assert_eq!(admission.verdict, Verdict::Voided);
    assert!(!admission.opens_term());
    assert_eq!(fence.highest_term(), Term(2));
    assert_eq!(fence.admit(Term(2), Some(TermSequence(0))).unwrap().verdict, Verdict::Discarded);
    assert_eq!(fence.admit(Term(1), Some(TermSequence(7))).unwrap().verdict, Verdict::Fenced);
}

#[test]
fn a_boundary_without_an_admitted_sequence_is_voided() {
    let empty = TermFence::from_boundary(Term(0), None).unwrap();
    let voided = TermFence::from_boundary(Term(3), None).unwrap();
    let sequenced = TermFence::from_boundary(Term(3), Some(TermSequence(0))).unwrap();
    assert_eq!(empty.position(), TermPosition::Voided);
    assert_eq!(voided.position(), TermPosition::Voided);
    assert_eq!(sequenced.position(), TermPosition::Expecting(TermSequence(1)));
}

#[test]
fn a_higher_sequenced_claim_reopens_a_voided_term() {
    let mut fence = TermFence::from_boundary(Term(3), Some(TermSequence(6))).unwrap();
    assert_eq!(fence.admit(Term(3), Some(TermSequence(8))).unwrap().verdict, Verdict::Voided);
    for sequence in [None, Some(TermSequence(0)), Some(TermSequence(7)), Some(TermSequence(9))] {
        assert_eq!(fence.admit(Term(3), sequence).unwrap().verdict, Verdict::Discarded);
    }
    let claim = fence.admit(Term(4), Some(TermSequence(0))).unwrap();
    assert!(claim.opens_term());
    assert_eq!(claim.previous_term, Term(3));
    assert_eq!(claim.highest_term, Term(4));
    assert_eq!(fence.position(), TermPosition::Expecting(TermSequence(1)));
    assert_eq!(fence.admit(Term(4), Some(TermSequence(1))).unwrap().verdict, Verdict::Apply);
}

#[test]
fn admission_survives_role_changes_and_never_lowers_the_fence() {
    let mut reader_fence = TermFence::from_boundary(Term(1), Some(TermSequence(0))).unwrap();
    reader_fence.admit(Term(2), Some(TermSequence(0))).unwrap();
    let previous = reader_fence.clone();
    assert_eq!(reader_fence.admit(Term(1), Some(TermSequence(1))).unwrap().verdict, Verdict::Fenced);
    assert_eq!(reader_fence, previous);
    assert_eq!(reader_fence.claim_term().unwrap(), Term(3));
}

#[test]
fn sequence_exhaustion_returns_an_error_without_publishing_a_wrapped_position() {
    let mut fence = TermFence::from_boundary(Term(3), Some(TermSequence(i64::MAX - 1))).unwrap();
    let before = fence.clone();
    assert!(fence.admit(Term(3), Some(TermSequence(i64::MAX))).is_err());
    assert_eq!(fence, before);
}

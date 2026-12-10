#[cfg(verus_keep_ghost)]
use crate::{
    Anomaly, Result,
    term_types::{Term, TermSequence},
};
#[cfg(not(verus_keep_ghost))]
pub mod term;
#[cfg(not(verus_keep_ghost))]
use {rtdb_value::error::{Anomaly, Result}, term::{Term, TermSequence}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum TermRecord {
    Claim { term: Term },
    Sequenced { term: Term, sequence: TermSequence },
    Barrier { term: Term },
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum TermPosition {
    Expecting(TermSequence),
    Voided,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum Verdict {
    Apply,
    Fenced,
    Discarded,
    Voided,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub struct Admission {
    pub verdict: Verdict,
    pub previous_term: Term,
    pub highest_term: Term,
}

#[cfg(not(verus_keep_ghost))]
impl Admission {
    pub fn opens_term(self) -> bool {
        self.verdict == Verdict::Apply && self.previous_term < self.highest_term
    }
}

#[derive(Clone)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub struct TermFence {
    highest_term: Term,
    position: TermPosition,
}

#[cfg(verus_keep_ghost)]
verus! {
impl TermFence {
    pub closed spec fn observed_highest(&self) -> i64 { self.highest_term.0 }
    pub closed spec fn observed_position(&self) -> TermPosition { self.position }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.observed_highest() == 0 && out.observed_position() is Voided,
))]
pub(crate) fn initial_fence() -> TermFence {
    TermFence {
        highest_term: Term(0),
        position: TermPosition::Voided,
    }
}

#[cfg(not(verus_keep_ghost))]
impl Default for TermFence {
    fn default() -> Self {
        initial_fence()
    }
}

impl TermFence {
    pub fn from_boundary(term: Term, position: TermPosition) -> Result<Self> {
        if term.0 < 0
            || matches!(position, TermPosition::Expecting(next) if term.0 == 0 || next.0 <= 0)
        {
            return Err(Anomaly::from_code(
                rtdb_value::error::Code::new("rtdb.replication/invalid-term-boundary", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)),
                "Invalid sequence in replica boundary",
            ));
        }
        Ok(Self {
            highest_term: term,
            position,
        })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.0 == self.observed_highest(),
    ))]
    pub fn highest_term(&self) -> Term {
        self.highest_term
    }

    pub fn position(&self) -> TermPosition {
        self.position
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Ok(next) => next.0 == self.observed_highest() as int + 1,
            Err(_) => self.observed_highest() == i64::MAX,
        },
    ))]
    pub fn claim_term(&self) -> Result<Term> {
        match self.highest_term.0.checked_add(1) {
            Some(next) => Ok(Term(next)),
            None => Err(Anomaly::from_code(
                rtdb_value::error::Code::new("rtdb.replication/term-overflow", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)),
                "Leader term exhausted",
            )),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            match record {
                TermRecord::Barrier { .. } => out matches Ok(admission)
                    && admission.verdict is Discarded
                    && final(self).observed_highest() == old(self).observed_highest()
                    && final(self).observed_position() == old(self).observed_position(),
                TermRecord::Claim { term } => if term.0 > old(self).observed_highest() {
                    out matches Ok(admission) && admission.verdict is Apply
                        && final(self).observed_highest() == term.0
                        && final(self).observed_position() == TermPosition::Expecting(TermSequence(1))
                } else {
                    true
                },
                TermRecord::Sequenced { term, sequence } => {
                    if term.0 < old(self).observed_highest() {
                        out matches Ok(admission) && admission.verdict is Fenced
                            && final(self).observed_highest() == old(self).observed_highest()
                            && final(self).observed_position() == old(self).observed_position()
                    } else if term.0 == old(self).observed_highest() && sequence.0 > 0 {
                        match old(self).observed_position() {
                            TermPosition::Expecting(next) if next.0 < sequence.0 =>
                                out matches Ok(admission) && admission.verdict is Voided
                                    && final(self).observed_position() is Voided,
                            _ => true,
                        }
                    } else {
                        true
                    }
                },
            },
            out is Err ==> final(self).observed_highest() == old(self).observed_highest()
                && final(self).observed_position() == old(self).observed_position(),
    ))]
    pub fn admit(&mut self, record: TermRecord) -> Result<Admission> {
        let previous_term = self.highest_term;
        let (term, sequence) = match record {
            TermRecord::Barrier { .. } => {
                return Ok(Admission {
                    verdict: Verdict::Discarded,
                    previous_term,
                    highest_term: previous_term,
                });
            }
            TermRecord::Claim { term } => (term, None),
            TermRecord::Sequenced { term, sequence } => (term, Some(sequence)),
        };

        let (highest_term, position, verdict) = if term.0 < previous_term.0 {
            (previous_term, self.position, Verdict::Fenced)
        } else if let Some(sequence) = sequence {
            if sequence.0 <= 0 {
                return Err(Anomaly::from_code(
                    rtdb_value::error::Code::new("rtdb.replication/invalid-term-sequence", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)),
                    "Replica sequence zero is reserved for claims",
                ));
            }
            if term.0 > previous_term.0 {
                (term, TermPosition::Voided, Verdict::Voided)
            } else if let TermPosition::Expecting(next) = self.position {
                match classify_sequence(next.0, sequence.0) {
                    Verdict::Apply => (term, TermPosition::Expecting(next.next()?), Verdict::Apply),
                    Verdict::Voided => (term, TermPosition::Voided, Verdict::Voided),
                    verdict => (term, self.position, verdict),
                }
            } else {
                (term, self.position, Verdict::Discarded)
            }
        } else if term.0 > previous_term.0 {
            (
                term,
                TermPosition::Expecting(TermSequence(1)),
                Verdict::Apply,
            )
        } else {
            (term, self.position, Verdict::Discarded)
        };
        self.highest_term = highest_term;
        self.position = position;
        Ok(Admission {
            verdict,
            previous_term,
            highest_term,
        })
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Apply) == (expected == observed),
        (out is Voided) == (expected < observed),
        (out is Discarded) == (observed < expected),
))]
fn classify_sequence(expected: i64, observed: i64) -> Verdict {
    if observed == expected {
        Verdict::Apply
    } else if observed > expected {
        Verdict::Voided
    } else {
        Verdict::Discarded
    }
}

#[cfg(not(verus_keep_ghost))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BarrierIdentity {
    pub term: Term,
    pub stored_frame: rtdb_budget::kernel::Digest,
}

#[cfg(not(verus_keep_ghost))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BarrierReadback {
    pub at: u64,
    pub barrier: BarrierIdentity,
}

#[cfg(not(verus_keep_ghost))]
pub fn head_lin(appended: BarrierReadback, readback: BarrierReadback) -> Option<u64> {
    confirm_barrier(
        appended.at,
        readback.at,
        appended.barrier == readback.barrier,
    )
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if appended_at > 0 && appended_at == read_at && exact_frame {
        Some(read_at)
    } else {
        None
    }),
))]
pub(crate) fn confirm_barrier(appended_at: u64, read_at: u64, exact_frame: bool) -> Option<u64> {
    if appended_at > 0 && appended_at == read_at && exact_frame {
        Some(read_at)
    } else {
        None
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn claim(fence: &mut TermFence, term: i64) -> Admission {
        fence.admit(TermRecord::Claim { term: Term(term) }).unwrap()
    }

    fn append(fence: &mut TermFence, term: i64, sequence: i64) -> Verdict {
        fence
            .admit(TermRecord::Sequenced {
                term: Term(term),
                sequence: TermSequence(sequence),
            })
            .unwrap()
            .verdict
    }

    #[test]
    fn barrier_never_fences_or_advances_the_current_writer() {
        let mut fence = TermFence::default();
        assert!(claim(&mut fence, 1).opens_term());
        for term in [0, 1, 5] {
            let admission = fence
                .admit(TermRecord::Barrier { term: Term(term) })
                .unwrap();
            assert_eq!(admission.verdict, Verdict::Discarded);
            assert_eq!(fence.highest_term(), Term(1));
            assert_eq!(fence.position(), TermPosition::Expecting(TermSequence(1)));
        }
        assert_eq!(append(&mut fence, 1, 1), Verdict::Apply);
    }

    #[test]
    fn a_gap_voids_the_term_and_requires_a_newer_claim() {
        let mut fence = TermFence::default();
        assert!(claim(&mut fence, 1).opens_term());
        assert_eq!(append(&mut fence, 1, 2), Verdict::Voided);
        assert_eq!(append(&mut fence, 1, 1), Verdict::Discarded);
        assert_eq!(claim(&mut fence, 1).verdict, Verdict::Discarded);
        assert!(claim(&mut fence, 2).opens_term());
        assert_eq!(append(&mut fence, 1, 1), Verdict::Fenced);
        assert_eq!(append(&mut fence, 2, 1), Verdict::Apply);
        assert_eq!(append(&mut fence, 2, 1), Verdict::Discarded);
    }

    #[test]
    fn a_new_term_cannot_open_from_a_sequenced_record() {
        let mut fence = TermFence::default();
        assert_eq!(append(&mut fence, 1, 1), Verdict::Voided);
        assert_eq!(fence.highest_term(), Term(1));
        assert_eq!(claim(&mut fence, 1).verdict, Verdict::Discarded);
        assert!(claim(&mut fence, 2).opens_term());
        assert_eq!(append(&mut fence, 2, 1), Verdict::Apply);
    }
    #[test]
    fn head_linearization_requires_the_same_barrier_at_the_assigned_position() {
        let barrier = BarrierIdentity {
            term: Term(2),
            stored_frame: [7; 32],
        };
        let appended = BarrierReadback { at: 9, barrier };
        assert_eq!(head_lin(appended, appended), Some(9));
        assert_eq!(
            head_lin(appended, BarrierReadback { at: 10, barrier }),
            None
        );
        let another = BarrierIdentity {
            stored_frame: [8; 32],
            ..barrier
        };
        assert_eq!(
            head_lin(
                appended,
                BarrierReadback {
                    at: 9,
                    barrier: another
                }
            ),
            None
        );
    }
}

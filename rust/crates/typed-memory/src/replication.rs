//! Retained release history and populations owned by the in-process database.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ending_step;
pub mod history;
pub mod population;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replication_step;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq)]
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cursor<S, C> {
    pub scope: S,
    pub sequence: u64,
    pub cut: C,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    Scope,
    Ahead,
    DifferentCut,
    MissingPredecessor,
    Regression,
    Exhausted,
}

impl<S: Eq, C: Eq> Cursor<S, C> {
    /// A complete population can cover multiple releases. It must name the
    /// exact current predecessor, retain its scope, and advance its sequence.
    /// The cut order belongs to the underlying coordinate system.
    pub fn validate_population(
        head: Option<&Self>, prior: Option<&Self>, next: &Self,
        monotone: impl FnOnce(&C, &C) -> bool,
    ) -> Result<(), Refusal> {
        match (head, prior) {
            (None, None) => Ok(()),
            (Some(head), Some(prior)) => {
                if !replication_step::keeps_scope(head.scope == prior.scope, head.scope == next.scope) { return Err(Refusal::Scope); }
                if head != prior { return Err(Refusal::DifferentCut); }
                if !replication_step::advances(head.sequence, next.sequence) || !monotone(&head.cut, &next.cut) {
                    return Err(Refusal::Regression);
                }
                Ok(())
            }
            (None, Some(_)) | (Some(_), None) => Err(Refusal::MissingPredecessor),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn population_may_jump_only_from_its_declared_head() {
        let start = Cursor { scope: "public", sequence: 0, cut: 42 };
        let next = Cursor { sequence: 4, cut: 43, ..start.clone() };
        let validate = |prior, candidate: &Cursor<_, _>| {
            Cursor::validate_population(Some(&start), prior, candidate, |a, b| a <= b)
        };
        assert_eq!(validate(Some(&start), &next), Ok(()));
        assert_eq!(validate(None, &next), Err(Refusal::MissingPredecessor));
        assert_eq!(validate(Some(&next), &next), Err(Refusal::DifferentCut));
        assert_eq!(validate(Some(&start), &start), Err(Refusal::Regression));
        assert_eq!(validate(Some(&start), &Cursor { cut: 41, ..next.clone() }), Err(Refusal::Regression));
        assert_eq!(validate(Some(&start), &Cursor { scope: "finance", ..next.clone() }), Err(Refusal::Scope));
    }
}

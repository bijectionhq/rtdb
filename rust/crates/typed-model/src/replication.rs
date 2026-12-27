pub mod history;
pub mod population;
pub mod observation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod replication_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod replication_w33_step;

use rtdb_history::archive::{Digest, Refusal as ArchiveRefusal, SourceTip};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// A decision about a consumer's independently retained predecessor.
/// Quiet advancement is a Changes value, even if its projected edits are empty.
/// The backend must authenticate observations before constructing this value.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Continuation<C, T, I = BTreeSet<[u8; 32]>, F = u64> {
    Current(C),
    Changes(T),
    Invalidated { closed: I },
    Collected { floor: F },
    Replaced,
    /// Largest suggested next target. Equal to the predecessor when even
    /// one step exceeds the current budget.
    BudgetExceeded { through: u64 },
}

/// A backend supplies these facts from one authenticated observation.
/// Keep that observation held through opening the predecessor and releasing
/// the result. A remote reader can use the same decision over witnessed facts.
#[derive(Clone, Copy, Debug)]
pub struct Frontier {
    pub database: [u8; 16],
    pub writer: Digest,
    pub incarnation: Option<[u8; 16]>,
    pub head: u64,
    pub floor: u64,
}

impl Frontier {
    fn owns(&self, prior: &SourceTip) -> bool {
        replication_w33_step::owns(
            self.database == prior.database, self.writer == prior.writer, self.incarnation == prior.incarnation,
            self.head, prior.position,
        )
    }

    fn affected(prior: &SourceTip, closures: BTreeSet<Digest>) -> BTreeSet<Digest> {
        closures.intersection(&prior.dependencies).copied().collect()
    }

    /// What the frontier says of the predecessor before anything of it is opened.
    fn stand(&self, prior: &SourceTip, through: u64) -> Stand {
        let ordered = !prior.relations.windows(2).any(|p| matches!(p, [left, right] if left >= right));
        let admitted = replication_w33_step::is_request(self.floor, self.head, prior.position, through)
            && replication_w33_step::names_relations(prior.relations.len(), ordered);
        replication_w33_step::stand(self.owns(prior), admitted, prior.position, self.floor)
    }

    /// How far an answer over the opened predecessor goes.
    fn advanced<T>(&self, from: u64, through: u64, max_turns: u64, state: T) -> Result<Continuation<T, T>, ArchiveRefusal> {
        match replication_w33_step::advance(from, through, self.head, max_turns) {
            Advance::Current => Ok(Continuation::Current(state)),
            Advance::Invalid => Err(ArchiveRefusal::InvalidHistory),
            Advance::Exceeds { through } => Ok(Continuation::BudgetExceeded { through }),
            Advance::Changes => Ok(Continuation::Changes(state)),
        }
    }

    /// Custody can survive collection only with the same durable birth.
    /// This decision conveys neither rows nor permission to replay a suffix.
    pub fn reconcile(
        self, prior: &SourceTip, ancestry: impl FnOnce(u64) -> Option<Digest>,
        closures: impl FnOnce() -> BTreeSet<Digest>,
    ) -> Result<BTreeSet<Digest>, ArchiveRefusal> {
        self.admit_custody(prior, ancestry)?;
        Ok(Self::affected(prior, closures()))
    }

    /// Admit the same predecessor for a paged or full closure observation.
    pub fn admit_custody(
        self, prior: &SourceTip, ancestry: impl FnOnce(u64) -> Option<Digest>,
    ) -> Result<(), ArchiveRefusal> {
        if !self.owns(prior) || !replication_w33_step::is_span(self.floor, self.head) {
            return Err(ArchiveRefusal::InvalidHistory);
        }
        let proved = ancestry(prior.position).map(|id| id == prior.ancestry);
        match replication_w33_step::custody(proved, self.incarnation.is_some(), prior.position, self.floor) {
            Custody::Forked => Err(ArchiveRefusal::InvalidHistory),
            Custody::Unproved => Err(ArchiveRefusal::OutsideArchive),
            Custody::Kept => Ok(()),
        }
    }

    /// Decide before materializing edits. The backend authenticates its
    /// selection, schema and commitment in `open`, only for retained cuts.
    /// Invalidation precedes both a heartbeat and a budget retry.
    pub fn plan<T>(
        self, prior: &SourceTip, through: u64, max_turns: u64,
        ancestry: impl FnOnce(u64) -> Option<Digest>,
        open: impl FnOnce() -> Result<T, ArchiveRefusal>,
        closures: impl FnOnce() -> BTreeSet<Digest>,
    ) -> Result<Continuation<T, T>, ArchiveRefusal> {
        match self.stand(prior, through) {
            Stand::Replaced => return Ok(Continuation::Replaced),
            Stand::Invalid => return Err(ArchiveRefusal::InvalidHistory),
            Stand::Collected => return Ok(Continuation::Collected { floor: self.floor }),
            Stand::Held => {}
        }
        if ancestry(prior.position) != Some(prior.ancestry) { return Ok(Continuation::Replaced); }
        let state = open()?;
        let closed = Self::affected(prior, closures());
        if !closed.is_empty() { return Ok(Continuation::Invalidated { closed }); }
        self.advanced(prior.position, through, max_turns, state)
    }
}

use replication_w33_step::{Advance, Custody, Stand};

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
    fn collected_rows_and_continuity_have_different_lifetimes() {
        let tip = SourceTip {
            database: [1; 16], writer: [2; 32], incarnation: Some([3; 16]), ancestry: [4; 32],
            position: 5, timestamp_us: 6, digest: [7; 32], dependencies: [[8; 32]].into(),
            relations: vec![rtdb_history::archive::Relation { table: "app.items".into(), place: vec![1] }],
        };
        let at = Frontier { database: tip.database, writer: tip.writer, incarnation: tip.incarnation, head: 9, floor: 5 };
        let plan = |source: Frontier, through, closed| source.plan(
            &tip, through, 2, |_| Some(tip.ancestry), || Ok(42), || closed,
        );
        assert_eq!(plan(at, 7, [[9; 32]].into()), Ok(Continuation::Changes(42)));
        assert_eq!(plan(at, 9, [[9; 32]].into()), Ok(Continuation::BudgetExceeded { through: 7 }));
        assert_eq!(plan(at, 9, [[8; 32], [9; 32]].into()), Ok(Continuation::Invalidated { closed: tip.dependencies.clone() }));
        let idle = Frontier { head: 5, ..at };
        assert_eq!(plan(idle, 5, BTreeSet::new()), Ok(Continuation::Current(42)));
        assert_eq!(plan(idle, 5, [[8; 32]].into()), Ok(Continuation::Invalidated { closed: tip.dependencies.clone() }));
        let later = Frontier { floor: 6, ..at };
        assert_eq!(plan(later, 9, BTreeSet::new()), Ok(Continuation::Collected { floor: 6 }));
        assert_eq!(later.reconcile(&tip, |_| None, || [[8; 32], [9; 32]].into()), Ok(tip.dependencies.clone()));
        assert_eq!(at.reconcile(&tip, |_| None, BTreeSet::new), Err(ArchiveRefusal::OutsideArchive));
        let renewed = Frontier { incarnation: Some([0; 16]), ..later };
        assert_eq!(plan(renewed, 9, BTreeSet::new()), Ok(Continuation::Replaced));
        assert_eq!(renewed.reconcile(&tip, |_| None, BTreeSet::new), Err(ArchiveRefusal::InvalidHistory));
        let ephemeral = Frontier { incarnation: None, ..later };
        let detached = SourceTip { incarnation: None, ..tip };
        assert_eq!(ephemeral.reconcile(&detached, |_| None, BTreeSet::new), Err(ArchiveRefusal::OutsideArchive));
    }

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

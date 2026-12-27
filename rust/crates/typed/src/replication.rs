//! A passive, bounded history of one authorized projection. The owner chooses
//! which committed effects may enter the scope. Hidden turns have no coordinate.
//! A reset destroys the entire old suffix, including payloads before an erase.

use std::{collections::VecDeque, num::NonZeroUsize, sync::Arc};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Cursor<S, C> {
    pub scope: S,
    pub sequence: u64,
    pub cut: C,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Loss {
    Collected,
    Retired,
    Checkpoint,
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
                if head.scope != prior.scope || head.scope != next.scope { return Err(Refusal::Scope); }
                if head != prior { return Err(Refusal::DifferentCut); }
                if head.sequence >= next.sequence || !monotone(&head.cut, &next.cut) {
                    return Err(Refusal::Regression);
                }
                Ok(())
            }
            (None, Some(_)) | (Some(_), None) => Err(Refusal::MissingPredecessor),
        }
    }
}

/// Each step is an atomic release, including every selected change of its
/// source transaction. A retraction of a previously visible unit goes through
/// `reset`, so a lagging reader can never receive pre-retirement payloads.
#[derive(Clone, Debug)]
pub struct Step<C, T> {
    pub cut: C,
    pub effect: Arc<T>,
}

pub enum Resume<'a, C, T> {
    Current,
    Baseline(Loss),
    Delta(Vec<&'a Step<C, T>>),
}

#[derive(Clone)]
pub struct History<S, C, T> {
    baseline: Cursor<S, C>,
    loss: Loss,
    limit: NonZeroUsize,
    tail: VecDeque<Step<C, T>>,
}

impl<S: Eq + Clone, C: Eq + Clone, T> History<S, C, T> {
    pub fn new(baseline: Cursor<S, C>, limit: NonZeroUsize) -> Self {
        Self { baseline, loss: Loss::Checkpoint, limit, tail: VecDeque::new() }
    }

    pub fn head(&self) -> Cursor<S, C> {
        Cursor {
            scope: self.baseline.scope.clone(),
            sequence: self.baseline.sequence + self.tail.len() as u64,
            cut: self.tail.back().map_or(&self.baseline.cut, |step| &step.cut).clone(),
        }
    }

    pub fn append(&mut self, cut: C, effect: Arc<T>) -> Result<(), Refusal> {
        self.head().sequence.checked_add(1).ok_or(Refusal::Exhausted)?;
        if self.tail.len() == self.limit.get() && let Some(step) = self.tail.pop_front() {
            self.baseline.sequence += 1;
            self.baseline.cut = step.cut;
            self.loss = Loss::Collected;
        }
        self.tail.push_back(Step { cut, effect });
        Ok(())
    }

    pub fn reset(&mut self, cut: C, loss: Loss) -> Result<(), Refusal> {
        let sequence = self.head().sequence.checked_add(1).ok_or(Refusal::Exhausted)?;
        self.tail.clear();
        self.baseline.sequence = sequence;
        self.baseline.cut = cut;
        self.loss = loss;
        Ok(())
    }

    /// The caller authenticates the cursor before asking to resume. Never
    /// align by timestamp alone or fill a gap with an incomplete suffix.
    pub fn resume(&self, after: &Cursor<S, C>) -> Result<Resume<'_, C, T>, Refusal> {
        if after.scope != self.baseline.scope { return Err(Refusal::Scope); }
        let Some(distance) = after.sequence.checked_sub(self.baseline.sequence) else {
            return Ok(Resume::Baseline(self.loss));
        };
        let index = usize::try_from(distance).map_err(|_| Refusal::Ahead)?;
        let at = match index.checked_sub(1) {
            None => &self.baseline.cut,
            Some(i) => &self.tail.get(i).ok_or(Refusal::Ahead)?.cut,
        };
        if &after.cut != at { return Err(Refusal::DifferentCut); }
        if index == self.tail.len() { return Ok(Resume::Current); }
        Ok(Resume::Delta(self.tail.iter().skip(index).collect()))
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

    #[test]
    fn exact_resume_never_crosses_scope_collection_or_retirement() {
        let start = Cursor { scope: "public", sequence: 0, cut: 42 };
        let mut history = History::new(start.clone(), NonZeroUsize::MIN);
        assert!(history.append(55, Arc::new("one")).is_ok());
        let next = history.head();
        assert!(matches!(history.resume(&start), Ok(Resume::Delta(steps)) if steps.len() == 1));
        assert!(matches!(history.resume(&Cursor { scope: "other", ..start.clone() }), Err(Refusal::Scope)));
        assert!(matches!(history.resume(&Cursor { cut: 41, ..start.clone() }), Err(Refusal::DifferentCut)));
        assert!(history.append(57, Arc::new("two")).is_ok());
        assert!(matches!(history.resume(&start), Ok(Resume::Baseline(Loss::Collected))));
        assert!(matches!(history.resume(&next), Ok(Resume::Delta(_))));
        assert!(history.reset(93, Loss::Retired).is_ok());
        assert!(matches!(history.resume(&next), Ok(Resume::Baseline(Loss::Retired))));
        assert!(matches!(history.resume(&history.head()), Ok(Resume::Current)));
    }
}

//! A passive, bounded history of one authorized projection. The owner chooses
//! which committed effects may enter the scope. Hidden turns have no coordinate.
//! A reset destroys the entire old suffix, including payloads before an erase.

pub mod population;

use serde::{Deserialize, Serialize};
use std::{collections::VecDeque, num::NonZeroUsize, sync::Arc};

/// A decision about a consumer's independently retained predecessor.
/// Quiet advancement is a Changes value, even if its projected edits are empty.
/// The backend must authenticate observations before constructing this value.
#[derive(Debug, PartialEq, Eq)]
pub enum Continuation<C, T, I = std::collections::BTreeSet<[u8; 32]>, F = u64> {
    Current(C),
    Changes(T),
    Invalidated { closed: I },
    Collected { floor: F },
    Replaced,
    /// Largest suggested next target. Equal to the predecessor when even
    /// one step exceeds the current budget.
    BudgetExceeded { through: u64 },
}

/// Keep the applied page (including its native receipt) even for a
/// heartbeat. An advancing empty page still covers a nonempty interval.
pub fn observed_page<T, I, F>(
    after: u64, through: u64, page: T,
) -> Result<Continuation<T, T, I, F>, Refusal> {
    match through.cmp(&after) {
        std::cmp::Ordering::Less => Err(Refusal::Regression),
        std::cmp::Ordering::Equal => Ok(Continuation::Current(page)),
        std::cmp::Ordering::Greater => Ok(Continuation::Changes(page)),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cursor<S, C> {
    pub scope: S,
    pub sequence: u64,
    pub cut: C,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Step<C, T> {
    pub cut: C,
    pub effect: Arc<T>,
}

pub enum Resume<'a, C, T> {
    Current,
    Baseline(Loss),
    Delta(Vec<&'a Step<C, T>>),
}

#[derive(Clone, Serialize)]
pub struct History<S, C, T> {
    baseline: Cursor<S, C>,
    loss: Loss,
    limit: NonZeroUsize,
    tail: VecDeque<Step<C, T>>,
}

/// Deserialize only identity-preserving history images. Authentication and the
/// application-specific cut ordering are checked by the owner on recovery.
impl<'de, S: Deserialize<'de>, C: Deserialize<'de>, T: Deserialize<'de>> Deserialize<'de> for History<S, C, T> {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Image<S, C, T> {
            baseline: Cursor<S, C>,
            loss: Loss,
            limit: NonZeroUsize,
            tail: VecDeque<Step<C, T>>,
        }
        let Image { baseline, loss, limit, tail } = Image::<S, C, T>::deserialize(input)?;
        if tail.len() > limit.get() || baseline.sequence.checked_add(tail.len() as u64).is_none() {
            return Err(serde::de::Error::custom("invalid retained release span"));
        }
        Ok(Self { baseline, loss, limit, tail })
    }
}

/// A selected transition never contains an invisible predecessor or successor.
/// The owner supplies a visibility decision against the same source scope.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Edit<'a, T> {
    Put { before: Option<&'a T>, after: &'a T },
    Remove { before: &'a T },
}

pub fn project<'a, T>(
    before: Option<&'a T>, after: Option<&'a T>, mut visible: impl FnMut(&T) -> bool,
) -> Option<Edit<'a, T>> {
    let prior = before.filter(|row| visible(row));
    match after.filter(|row| visible(row)) {
        Some(after) => Some(Edit::Put { before: prior, after }),
        None => prior.map(|before| Edit::Remove { before }),
    }
}

impl<S: Eq + Clone, C: Eq + Clone, T> History<S, C, T> {
    pub fn new(baseline: Cursor<S, C>, limit: NonZeroUsize) -> Self {
        Self { baseline, loss: Loss::Checkpoint, limit, tail: VecDeque::new() }
    }

    pub fn retained(&self) -> impl ExactSizeIterator<Item = &Step<C, T>> { self.tail.iter() }

    pub fn baseline(&self) -> &Cursor<S, C> { &self.baseline }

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
    fn replay_matches_fresh_selection_for_every_visibility_transition() {
        for before in [None, Some(&0), Some(&1), Some(&2)] {
            for after in [None, Some(&0), Some(&1), Some(&2)] {
                let visible = |v: &i32| *v != 0;
                let prior = before.filter(|v| visible(v));
                let applied = match project(before, after, visible) {
                    None => { assert_eq!(prior, None); prior }
                    Some(Edit::Remove { before }) => { assert_eq!(Some(before), prior); None }
                    Some(Edit::Put { before, after }) => { assert_eq!(before, prior); Some(after) }
                };
                assert_eq!(applied, after.filter(|v| visible(v)));
            }
        }
    }

    #[test]
    fn quiet_coverage_is_distinct_from_a_heartbeat() {
        let observe = |through| super::observed_page::<_, (), u64>(4, through, Vec::<u8>::new());
        assert_eq!(observe(4), Ok(super::Continuation::Current(vec![])));
        assert_eq!(observe(5), Ok(super::Continuation::Changes(vec![])));
        assert_eq!(observe(3), Err(Refusal::Regression));
    }

    #[test]
    fn reopening_preserves_the_suffix_and_refuses_an_impossible_span() {
        type Stream = History<String, u64, u64>;
        let origin = Cursor { scope: "a".to_owned(), sequence: 0, cut: 1 };
        let mut history = Stream::new(origin.clone(), NonZeroUsize::MIN);
        history.append(2, Arc::new(4)).unwrap();
        let mut image = serde_json::to_value(&history).unwrap();
        let reopened: Stream = serde_json::from_value(image.clone()).unwrap();
        assert_eq!(reopened.head(), history.head());
        assert!(matches!(reopened.resume(&origin), Ok(Resume::Delta(steps)) if steps.len() == 1));
        image["baseline"]["sequence"] = serde_json::json!(u64::MAX);
        assert!(serde_json::from_value::<Stream>(image).is_err());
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

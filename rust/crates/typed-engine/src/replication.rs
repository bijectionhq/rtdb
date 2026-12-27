//! A passive, bounded history of one authorized projection. The owner chooses
//! which committed effects may enter the scope. Hidden turns have no coordinate.
//! A reset destroys the entire old suffix, including payloads before an erase.

use rtdb_typed_model::replication::{
    replication_step::{self, Place}, replication_w33_step::{self, Ending}, Continuation, Cursor, Refusal,
};
use rtdb_history::archive::Digest;
use serde::{Deserialize, Serialize};
use std::{collections::VecDeque, num::NonZeroUsize, sync::Arc};

/// A complete page after the transport has checked its receipt, joined any
/// fragments and projected the events. Admission never needs the payload.
pub trait WholePage {
    fn database(&self) -> [u8; 16];
    fn after(&self) -> u64;
    fn through(&self) -> u64;
    fn groups(&self) -> impl Iterator<Item = (u64, usize)>;
}

/// The request and authenticated database name travel together even when
/// the page is empty. A reset carries its original disclosure evidence.
#[derive(Clone, Copy, Debug)]
pub struct ObservationWindow {
    pub database: [u8; 16],
    pub window: rtdb_typed_model::changes::page::Window,
}

impl ObservationWindow {
    pub fn page<P: WholePage, I, F>(
        self, page: P,
    ) -> Result<Continuation<P, P, I, F>, rtdb_typed_model::changes::page::InvalidPage> {
        if page.database() != self.database { return Ok(Continuation::Replaced); }
        let admitted = self.window.whole(page.after(), page.through(), page.groups())?;
        Ok(if admitted.advances { Continuation::Changes(page) } else { Continuation::Current(page) })
    }

    /// The marker may lie beyond the requested page. Its undone interval
    /// must still account for our cursor, including the surviving cap.
    pub fn restored<P, I, F>(
        self, cap: u64, marker: u64, cap_timed: bool, evidence: I,
    ) -> Result<Continuation<P, P, I, F>, rtdb_typed_model::changes::page::InvalidPage> {
        use rtdb_typed_model::changes::{feed_window, page::InvalidPage, FeedWindow};
        if replication_w33_step::times_no_cut(cap, cap_timed) { return Err(InvalidPage::Window); }
        match feed_window(self.window.after, self.window.through.unwrap_or(u64::MAX), [evidence], |_| (cap, marker)) {
            FeedWindow::Restored(closed) => Ok(Continuation::Invalidated { closed }),
            FeedWindow::Through(_) => Err(InvalidPage::Window),
        }
    }

    /// The caller has a whole commit cursor. Only Retired attests the
    /// position of a collected prefix. Anew may hide any reason.
    pub fn end<P, I: From<F>, F>(
        self, database: [u8; 16], end: rtdb_typed_model::changes::FeedEnd, evidence: F,
    ) -> Result<Continuation<P, P, I, F>, rtdb_typed_model::changes::page::InvalidPage> {
        use rtdb_typed_model::changes::{page::InvalidPage, FeedEnd};
        let retired = match end {
            FeedEnd::Retired { floor } => Some(floor),
            FeedEnd::Cut { .. } | FeedEnd::Reread { .. } | FeedEnd::Anew { .. } => None,
        };
        match replication_w33_step::ending(database == self.database, retired, self.window.after) {
            Ending::Replaced => Ok(Continuation::Replaced),
            Ending::Refused => Err(InvalidPage::Window),
            Ending::Collected => Ok(Continuation::Collected { floor: evidence }),
            Ending::Invalidated => Ok(Continuation::Invalidated { closed: evidence.into() }),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Loss {
    Collected,
    Retired,
    Checkpoint,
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
        if !replication_step::is_lawful_span(baseline.sequence, tail.len(), limit.get()) {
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
            sequence: replication_step::head_sequence(self.baseline.sequence, self.tail.len()),
            cut: self.tail.back().map_or(&self.baseline.cut, |step| &step.cut).clone(),
        }
    }

    pub fn append(&mut self, cut: C, effect: Arc<T>) -> Result<(), Refusal> {
        replication_step::next_sequence(self.head().sequence).ok_or(Refusal::Exhausted)?;
        if replication_step::is_full(self.tail.len(), self.limit.get()) && let Some(step) = self.tail.pop_front() {
            self.baseline.sequence = replication_step::head_sequence(self.baseline.sequence, 1);
            self.baseline.cut = step.cut;
            self.loss = Loss::Collected;
        }
        self.tail.push_back(Step { cut, effect });
        Ok(())
    }

    pub fn reset(&mut self, cut: C, loss: Loss) -> Result<(), Refusal> {
        let sequence = replication_step::next_sequence(self.head().sequence).ok_or(Refusal::Exhausted)?;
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
        let (cut, release) = match replication_step::place(self.baseline.sequence, self.tail.len(), after.sequence) {
            Place::Below => return Ok(Resume::Baseline(self.loss)),
            Place::Baseline => (&self.baseline.cut, None),
            Place::Release(at) => (&self.tail.get(at).ok_or(Refusal::Ahead)?.cut, Some(at)),
            Place::Above => return Err(Refusal::Ahead),
        };
        if &after.cut != cut { return Err(Refusal::DifferentCut); }
        let seen = replication_step::seen_releases(release);
        if replication_step::is_current(seen, self.tail.len()) { return Ok(Resume::Current); }
        Ok(Resume::Delta(self.tail.iter().skip(seen).collect()))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_typed_model::replication::{Continuation, Cursor, Refusal};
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

    #[derive(Debug, PartialEq, Eq)]
    struct Observed {
        database: [u8; 16],
        start: u64,
        end: u64,
        groups: Vec<(u64, usize)>,
    }

    impl WholePage for Observed {
        fn database(&self) -> [u8; 16] { self.database }
        fn after(&self) -> u64 { self.start }
        fn through(&self) -> u64 { self.end }
        fn groups(&self) -> impl Iterator<Item = (u64, usize)> { self.groups.iter().copied() }
    }

    #[test]
    fn whole_windows_classify_only_admitted_pages_and_attested_floors() {
        use rtdb_typed_model::changes::{page::{InvalidPage, Window}, FeedEnd};
        let database = [9; 16];
        let request = ObservationWindow { database, window: Window { after: 4, through: Some(7), groups: 1 } };
        let observe = |end, groups| request.page::<_, (), u64>(Observed { database, start: 4, end, groups });
        assert!(matches!(observe(4, vec![]), Ok(Continuation::Current(_))));
        assert!(matches!(observe(5, vec![]), Ok(Continuation::Changes(_))));
        assert!(matches!(observe(7, vec![(6, 3)]), Ok(Continuation::Changes(_))));
        assert_eq!(observe(3, vec![]), Err(InvalidPage::Window));
        assert_eq!(observe(8, vec![]), Err(InvalidPage::Window));
        assert_eq!(observe(6, vec![(6, 0)]), Err(InvalidPage::Group));
        assert_eq!(observe(6, vec![(5, 1), (6, 1)]), Err(InvalidPage::Group));
        let end = |id, cursor| request.end::<(), u64, u64>(id, cursor, 13);
        assert_eq!(end(database, FeedEnd::Retired { floor: 6 }), Ok(Continuation::Collected { floor: 13 }));
        assert_eq!(end(database, FeedEnd::Retired { floor: 4 }), Err(InvalidPage::Window));
        for cursor in [FeedEnd::Anew { at: 6 }, FeedEnd::Reread { from: 6 }, FeedEnd::Cut { head: 6 }] {
            assert_eq!(end(database, cursor), Ok(Continuation::Invalidated { closed: 13 }));
            assert_eq!(end([8; 16], cursor), Ok(Continuation::Replaced));
        }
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

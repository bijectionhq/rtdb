//! A passive, bounded history of one authorized projection. The owner chooses
//! which committed effects may enter the scope. Hidden turns have no coordinate.
//! A reset destroys the entire old suffix, including payloads before an erase.

pub mod population;
pub mod observation;
pub mod custody;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replication_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replication_w33_step;

use rtdb_history::archive::{Digest, Refusal as ArchiveRefusal, SourceTip};
use serde::{Deserialize, Serialize};
use std::{collections::{BTreeSet, VecDeque}, num::NonZeroUsize, sync::Arc};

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
    pub window: crate::changes::page::Window,
}

impl ObservationWindow {
    pub fn page<P: WholePage, I, F>(
        self, page: P,
    ) -> Result<Continuation<P, P, I, F>, crate::changes::page::InvalidPage> {
        if page.database() != self.database { return Ok(Continuation::Replaced); }
        let admitted = self.window.whole(page.after(), page.through(), page.groups())?;
        Ok(if admitted.advances { Continuation::Changes(page) } else { Continuation::Current(page) })
    }

    /// The marker may lie beyond the requested page. Its undone interval
    /// must still account for our cursor, including the surviving cap.
    pub fn restored<P, I, F>(
        self, cap: u64, marker: u64, cap_timed: bool, evidence: I,
    ) -> Result<Continuation<P, P, I, F>, crate::changes::page::InvalidPage> {
        use crate::changes::{FeedWindow, feed_window, page::InvalidPage};
        if replication_w33_step::times_no_cut(cap, cap_timed) { return Err(InvalidPage::Window); }
        match feed_window(self.window.after, self.window.through.unwrap_or(u64::MAX), [evidence], |_| (cap, marker)) {
            FeedWindow::Restored(closed) => Ok(Continuation::Invalidated { closed }),
            FeedWindow::Through(_) => Err(InvalidPage::Window),
        }
    }

    /// The caller has a whole commit cursor. Only Retired attests the
    /// position of a collected prefix. Anew may hide any reason.
    pub fn end<P, I: From<F>, F>(
        self, database: [u8; 16], end: crate::changes::FeedEnd, evidence: F,
    ) -> Result<Continuation<P, P, I, F>, crate::changes::page::InvalidPage> {
        use crate::changes::{FeedEnd, page::InvalidPage};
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

use replication_step::Place;
use replication_w33_step::{Advance, Custody, Ending, Stand};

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
        use crate::changes::{FeedEnd, page::{InvalidPage, Window}};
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

//! Passive maintenance of one projected multiset. The selected attachment
//! contains the exact source tip, scope and positive weights together. An
//! interrupted advance leaves no partially corrected population to resume.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod population_step;

use std::{collections::BTreeMap, io, num::NonZeroUsize};

use bincode::Options;
use rtdb_typed::replication::{
    Continuation, Cursor, population::{Contribution, Error as CorrectionError, Image, Population},
};
use rtdb_value::coord::TimedCut;
use sha2::{Digest as _, Sha256};

use rtdb_effects::journal::CommitError;
use rtdb_history::archive::{Refusal, Relation, SourceTip};
use rtdb_typed::{
    model::TableDef,
    replication::observation::{continues, Edit, Observation, Record, Request, Turn},
};
use crate::{archive::codec, checkpoint::{self as derivation, JournalLoan, JournalSource, JournalWindow, PublicationJournal, Registration, Retirement}};
use population_step::{Opening, Sum};

/// A publisher supplies the allowed selection and its canonical identity.
/// Changing the key codec, the transformation, or its grant changes scope.
pub struct Selection<'a> {
    pub cut: TimedCut,
    pub scope: &'a [u8],
    pub relations: Vec<Relation>,
    pub max_keys: NonZeroUsize,
}

/// Seed once from the baseline or the accepted checkpoint. Thereafter
/// each correction is one ordered turn, including an empty one.
pub enum Input<K> {
    Seed(BTreeMap<K, i64>),
    Correction(BTreeMap<K, i64>),
}

/// Keep the reducer private to the attempt. Only the release callback
/// may expose the result. A failed fold drops this transient in full.
pub trait Projection {
    type Key: Contribution;
    type State: Default;
    type Output;
    type Error: From<Failure>;
    /// Check the admitted schema even when a baseline or a turn is empty.
    fn admit(&self, _schema: &[TableDef]) -> Result<(), Self::Error> { Ok(()) }
    fn project(&self, record: &Record) -> Result<Self::Key, Self::Error>;
    fn fold(&self, state: &mut Self::State, input: Input<Self::Key>) -> Result<(), Self::Error>;
    fn result(&self, state: Self::State) -> Result<Self::Output, Self::Error>;
}

#[derive(Debug)]
pub enum Failure {
    WrongPredecessor,
    StaleSelection,
    InvalidImage,
    Incomplete,
    Replaced,
    Retired(Retirement),
    Budget,
    Correction(CorrectionError),
    Storage(io::Error),
    Read(Refusal),
    Publish(CommitError),
}

impl Failure {
    /// What failed. A failure that carries its cause says more than this.
    fn text(&self) -> &'static str {
        match self {
            Self::Retired(_) => "view retired; start a fresh baseline",
            Self::Budget => "population maintenance exceeds the budget",
            Self::WrongPredecessor => "wrong or missing view predecessor",
            Self::Replaced => "source replaced",
            Self::StaleSelection => "stale population selection",
            Self::InvalidImage => "invalid installed population",
            Self::Incomplete => "incomplete population suffix",
            Self::Correction(_) | Self::Storage(_) | Self::Read(_) | Self::Publish(_) => "population maintenance failed",
        }
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Correction(error) => write!(f, "invalid population correction: {error:?}"),
            Self::Storage(error) => std::fmt::Display::fmt(error, f),
            Self::Read(error) => std::fmt::Display::fmt(error, f),
            Self::Publish(error) => std::fmt::Display::fmt(error, f),
            _ => f.write_str(self.text()),
        }
    }
}

impl std::error::Error for Failure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(error) => Some(error),
            Self::Read(error) => Some(error),
            Self::Publish(error) => Some(error),
            _ => None,
        }
    }
}

type Scope = [u8; 32];
type Held<K> = Population<Scope, u64, K>;

fn cursor(scope: Scope, tip: &SourceTip) -> Cursor<Scope, u64> {
    Cursor { scope, sequence: tip.position, cut: tip.timestamp_us }
}

fn add<K: Ord>(rows: &mut BTreeMap<K, i64>, key: K, change: i64, limit: usize) -> Result<(), Failure> {
    match population_step::summed(rows.get(&key).copied(), change) {
        Sum::Overflows => return Err(Failure::Budget),
        Sum::Emptied => { rows.remove(&key); }
        Sum::Weighs(weight) => { rows.insert(key, weight); }
    }
    if population_step::is_over(rows.len(), limit) { return Err(Failure::Budget); }
    Ok(())
}

fn checkpoint<K: Contribution>(
    journal: &mut JournalWindow<'_, impl JournalSource + ?Sized>, predecessor: Option<&SourceTip>, tip: &SourceTip, held: &Held<K>,
) -> Result<(), Failure> {
    let mut image = codec().serialize(&held.image()).map_err(|_| Failure::Budget)?;
    let result = derivation::checkpoint(journal, predecessor, tip, &image);
    image.fill(0);
    result.map(|_| ()).map_err(Failure::Publish)
}

/// Only the first complete answer reaches the caller.
fn deliver<T, O, E: From<Failure>>(
    window: JournalWindow<'_, impl JournalSource + ?Sized>,
    release: &mut Option<impl FnOnce(&SourceTip, O) -> Result<T, E>>, tip: &SourceTip, output: O,
) -> Result<Step<T>, E> {
    let publish = release.take().ok_or(Failure::Incomplete)?;
    window.release(|| publish(tip, output)).map_err(Failure::Read)?.map(Step::Published)
}

/// The selection of one attempt, with its scope as the image names it.
struct Goal {
    cut: TimedCut,
    scope: Scope,
    relations: Vec<Relation>,
    limit: usize,
}

impl Goal {
    fn of(mut selection: Selection<'_>) -> Result<Self, Failure> {
        if selection.scope.is_empty() { return Err(Failure::StaleSelection); }
        selection.relations.sort_unstable();
        let scope = Sha256::new_with_prefix(b"rtdb/population/v1\0").chain_update(selection.scope).finalize().into();
        Ok(Self { cut: selection.cut, scope, relations: selection.relations, limit: selection.max_keys.get() })
    }

    fn head(&self) -> u64 { self.cut.basis.position() }

    /// The population that the journal holds for `predecessor`, or none where a first one is due.
    fn registered<K: Contribution>(
        &self, journal: &dyn PublicationJournal, predecessor: Option<&SourceTip>,
    ) -> Result<Option<(SourceTip, Held<K>)>, Failure> {
        let active = match derivation::inspect(journal).map_err(Failure::Storage)? {
            Registration::Active { tip, image } => Some((tip, image)),
            Registration::Empty | Registration::Retired(_) => None,
        };
        let same = active.as_ref().is_some_and(|(tip, _)| predecessor == Some(tip) && tip.relations == self.relations);
        match population_step::opening(active, predecessor.is_some(), same) {
            Opening::Baseline => Ok(None),
            Opening::Resume((tip, image)) => self.restored(&tip, image).map(|held| Some((tip, held))),
            Opening::Refused => Err(Failure::WrongPredecessor),
        }
    }

    fn restored<K: Contribution>(&self, tip: &SourceTip, image: &[u8]) -> Result<Held<K>, Failure> {
        let saved: Image<Scope, u64, K> = codec().deserialize(image).map_err(|_| Failure::InvalidImage)?;
        if population_step::is_over(saved.weights.len(), self.limit) { return Err(Failure::Budget); }
        Held::restore(saved, &cursor(self.scope, tip)).map_err(Failure::Correction)
    }

    fn counted<P: Projection>(
        &self, projection: &P, tip: &SourceTip, records: Vec<Record>,
    ) -> Result<Held<P::Key>, P::Error> {
        let mut weights = BTreeMap::new();
        for record in records {
            add(&mut weights, projection.project(&record)?, 1, self.limit)?;
        }
        let held = Held::complete(None, None, cursor(self.scope, tip), weights, |_, _| false);
        Ok(held.map_err(Failure::Correction)?)
    }

    async fn install<P: Projection, T>(
        &self, journal: &mut JournalLoan<'_, impl JournalSource + ?Sized>, projection: &P,
        release: impl FnOnce(&SourceTip, P::Output) -> Result<T, P::Error>,
    ) -> Result<T, P::Error> {
        let request = Request::Baseline { relations: self.relations.clone(), dependencies: Default::default() };
        journal.with_capture(request, |sample, mut window| -> Result<T, P::Error> {
            let Observation::Baseline { tip, baseline: base } = sample.observation else {
                return Err(Failure::Incomplete.into());
            };
            if !population_step::stands_at(sample.head == self.cut, tip.position, self.head()) {
                return Err(Failure::StaleSelection.into());
            }
            projection.admit(&base.schema)?;
            let held = self.counted(projection, &tip, base.records)?;
            let mut state = P::State::default();
            projection.fold(&mut state, Input::Seed(held.weights().clone()))?;
            let answer = projection.result(state)?;
            checkpoint(&mut window, None, &tip, &held)?;
            window.release(|| release(&tip, answer)).map_err(Failure::Read)?
        }).await.map_err(Failure::Read)?
    }

    async fn retire(
        &self, journal: &mut JournalLoan<'_, impl JournalSource + ?Sized>,
        predecessor: Option<&SourceTip>,
    ) -> Result<Retirement, Failure> {
        let expected = predecessor.ok_or(Failure::WrongPredecessor)?;
        let request = Request::Reconcile { prior: expected.clone() };
        journal.with_capture(request, |sample, mut window| {
            let Observation::Reconciled { position, .. } = sample.observation else { return Err(Failure::Incomplete); };
            if !population_step::stands_at(sample.head == self.cut, position, self.head()) {
                return Err(Failure::StaleSelection);
            }
            derivation::retire(&mut window, expected, position).map_err(Failure::Publish)
        }).await.map_err(Failure::Read)?
    }
}

enum Step<T> {
    Shorten(u64),
    Continue(SourceTip),
    Retire,
    Published(T),
}

/// A held population on its way to the goal. A failure drops it in full.
struct Advance<'a, P: Projection> {
    goal: Goal,
    projection: &'a P,
    prior: SourceTip,
    held: Held<P::Key>,
    state: P::State,
    /// The projection has the weights that were held at the start.
    seeded: bool,
    /// The end of the page to ask for.
    through: u64,
}

impl<P: Projection> Advance<'_, P> {
    /// Let the source rule out invalidation before exposing even the seed
    /// to the projection. A retry with a smaller page cannot seed twice.
    fn seed(&mut self) -> Result<(), P::Error> {
        if self.seeded { return Ok(()); }
        self.projection.fold(&mut self.state, Input::Seed(self.held.weights().clone()))?;
        self.seeded = true;
        Ok(())
    }

    fn answer(&mut self) -> Result<P::Output, P::Error> {
        self.projection.result(std::mem::take(&mut self.state))
    }

    async fn step<T, F: FnOnce(&SourceTip, P::Output) -> Result<T, P::Error>>(
        &mut self, journal: &mut JournalLoan<'_, impl JournalSource + ?Sized>,
        predecessor: Option<&SourceTip>, release: &mut Option<F>,
    ) -> Result<Step<T>, P::Error> {
        let request = Request::Resume { prior: self.prior.clone(), through: Some(self.through) };
        journal.with_capture(request, |sample, window| -> Result<Step<T>, P::Error> {
            if sample.head != self.goal.cut { return Err(Failure::StaleSelection.into()); }
            let Observation::Resumed(reply) = sample.observation else { return Err(Failure::Incomplete.into()); };
            match reply {
                Continuation::Current(tip) => self.replay(window, &tip, release),
                Continuation::Changes((tip, turns)) => self.follow(tip, turns, window, predecessor, release),
                Continuation::Invalidated { .. } | Continuation::Collected { .. } => Ok(Step::Retire),
                Continuation::Replaced => Err(Failure::Replaced.into()),
                Continuation::BudgetExceeded { through } => Ok(Step::Shorten(through)),
            }
        }).await.map_err(Failure::Read)?
    }

    fn replay<T, F: FnOnce(&SourceTip, P::Output) -> Result<T, P::Error>>(
        &mut self, window: JournalWindow<'_, impl JournalSource + ?Sized>, tip: &SourceTip, release: &mut Option<F>,
    ) -> Result<Step<T>, P::Error> {
        if !population_step::stands_at(*tip == self.prior, tip.position, self.goal.head()) {
            return Err(Failure::Incomplete.into());
        }
        self.seed()?;
        let answer = self.answer()?;
        deliver(window, release, tip, answer)
    }

    fn follow<T, F: FnOnce(&SourceTip, P::Output) -> Result<T, P::Error>>(
        &mut self, tip: SourceTip, turns: Vec<Turn>, mut window: JournalWindow<'_, impl JournalSource + ?Sized>,
        predecessor: Option<&SourceTip>, release: &mut Option<F>,
    ) -> Result<Step<T>, P::Error> {
        let continues = continues(&self.prior, &tip, self.through);
        if !population_step::carries_on(tip.position, self.through, self.prior.position, continues) {
            return Err(Failure::Incomplete.into());
        }
        self.seed()?;
        for turn in turns { self.correct(turn)?; }
        if self.held.cursor() != &cursor(self.goal.scope, &tip) { return Err(Failure::Incomplete.into()); }
        if population_step::is_partial(self.through, self.goal.head()) { return Ok(Step::Continue(tip)); }
        let answer = self.answer()?;
        checkpoint(&mut window, predecessor, &tip, &self.held)?;
        deliver(window, release, &tip, answer)
    }

    fn correct(&mut self, turn: Turn) -> Result<(), P::Error> {
        if let Some(schema) = turn.schema { self.projection.admit(&schema)?; }
        let delta = self.delta(&turn.edits)?;
        let next = Cursor { scope: self.goal.scope, sequence: turn.position, cut: turn.timestamp_us };
        self.held = self.held.corrected(self.held.cursor(), next, &delta, |a, b| population_step::is_no_earlier(*a, *b))
            .map_err(Failure::Correction)?;
        if population_step::is_over(self.held.weights().len(), self.goal.limit) { return Err(Failure::Budget.into()); }
        self.projection.fold(&mut self.state, Input::Correction(delta))
    }

    /// A whole-population replacement may withdraw every old key
    /// and insert a disjoint set in the same turn.
    fn delta(&self, edits: &[Edit]) -> Result<BTreeMap<P::Key, i64>, P::Error> {
        let limit = population_step::turn_limit(self.goal.limit);
        let mut delta = BTreeMap::new();
        for edit in edits {
            let (before, after) = edit.images();
            if let Some(record) = before { add(&mut delta, self.projection.project(record)?, -1, limit)?; }
            if let Some(record) = after { add(&mut delta, self.projection.project(record)?, 1, limit)?; }
        }
        Ok(delta)
    }

    fn shorten(&mut self, next: u64) -> Result<(), Failure> {
        self.through = population_step::shortened(next, self.prior.position, self.through).ok_or(Failure::Budget)?;
        Ok(())
    }

    fn go_on(&mut self, tip: SourceTip) {
        self.prior = tip;
        self.through = self.goal.head();
    }
}

/// Install a fresh population, replay its current answer, or advance through
/// bounded native pages. Checkpoint once under the final observation guard.
/// Supplying a predecessor can never select a replacement population.
pub async fn maintain<P: Projection, T>(
    owner: &(impl derivation::JournalSource + ?Sized), selection: Selection<'_>, projection: &P,
    journal: &mut dyn PublicationJournal, predecessor: Option<&SourceTip>,
    release: impl FnOnce(&SourceTip, P::Output) -> Result<T, P::Error>,
) -> Result<T, P::Error> {
    let mut admitted = derivation::guard_journal(owner, journal).map_err(Failure::Read)?;
    let goal = Goal::of(selection)?;
    let Some((prior, held)) = goal.registered(admitted.view(), predecessor)? else {
        return goal.install(&mut admitted, projection, release).await;
    };
    let through = goal.head();
    let mut advance = Advance { goal, projection, prior, held, state: P::State::default(), seeded: false, through };
    let mut release = Some(release);
    loop {
        match advance.step(&mut admitted, predecessor, &mut release).await? {
            Step::Published(output) => return Ok(output),
            Step::Shorten(next) => advance.shorten(next)?,
            Step::Continue(tip) => advance.go_on(tip),
            Step::Retire => {
                return Err(Failure::Retired(advance.goal.retire(&mut admitted, predecessor).await?).into());
            }
        }
    }
}

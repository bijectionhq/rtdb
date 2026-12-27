//! Passive maintenance of one projected multiset. The selected attachment
//! contains the exact source tip, scope and positive weights together. An
//! interrupted advance leaves no partially corrected population to resume.
use std::{collections::BTreeMap, io, num::NonZeroUsize};

use bincode::Options;
use rtdb_typed::replication::{
    Cursor, population::{Contribution, Error as CorrectionError, Image, Population},
};
use rtdb_value::coord::TimedCut;
use sha2::{Digest as _, Sha256};

use super::{
    CommitError, archive::{Refusal, codec}, decisions::AttachmentJournal,
    derivation::{self, Registration, Retirement},
    transitions::{self, Continuation, Record, Relation, Source, SourceTip},
};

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

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Retired(_) => f.write_str("view retired; start a fresh baseline"),
            Self::Budget => f.write_str("population maintenance exceeds the budget"),
            Self::WrongPredecessor => f.write_str("wrong or missing view predecessor"),
            Self::Replaced => f.write_str("source replaced"),
            Self::StaleSelection => f.write_str("stale population selection"),
            Self::InvalidImage => f.write_str("invalid installed population"),
            Self::Incomplete => f.write_str("incomplete population suffix"),
            Self::Correction(error) => write!(f, "invalid population correction: {error:?}"),
            Self::Storage(error) => std::fmt::Display::fmt(error, f),
            Self::Read(error) => std::fmt::Display::fmt(error, f),
            Self::Publish(error) => std::fmt::Display::fmt(error, f),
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
    use std::collections::btree_map::Entry;
    match rows.entry(key) {
        Entry::Vacant(slot) => { slot.insert(change); }
        Entry::Occupied(mut slot) => {
            let next = slot.get().checked_add(change).ok_or(Failure::Budget)?;
            if next == 0 { slot.remove(); } else { slot.insert(next); }
        }
    }
    if rows.len() > limit { return Err(Failure::Budget); }
    Ok(())
}

fn checkpoint<K: Contribution>(
    journal: &mut AttachmentJournal, predecessor: Option<&SourceTip>, tip: &SourceTip, held: &Held<K>,
) -> Result<(), Failure> {
    let mut image = codec().serialize(&held.image()).map_err(|_| Failure::Budget)?;
    let result = derivation::checkpoint(journal, predecessor, tip, &image);
    image.fill(0);
    result.map(|_| ()).map_err(Failure::Publish)
}

/// Install a fresh population, replay its current answer, or advance through
/// bounded native pages. Checkpoint once under the final observation guard.
/// Supplying a predecessor can never select a replacement population.
pub async fn maintain<P: Projection, T>(
    owner: &dyn Source, mut selection: Selection<'_>, projection: &P,
    journal: &mut AttachmentJournal, predecessor: Option<&SourceTip>,
    release: impl FnOnce(&SourceTip, P::Output) -> Result<T, P::Error>,
) -> Result<T, P::Error> {
    selection.relations.sort_unstable();
    if selection.scope.is_empty() || owner.current_cut().map_err(Failure::Storage)? != selection.cut {
        return Err(Failure::StaleSelection.into());
    }
    let limit = selection.max_keys.get();
    let head = selection.cut.basis.position();
    let scope: Scope = Sha256::new_with_prefix(b"rtdb/population/v1\0").chain_update(selection.scope).finalize().into();
    let mut state = P::State::default();
    let image = derivation::inspect(journal).map_err(Failure::Storage)?;
    let (mut prior, mut held) = match (image, predecessor) {
        (Registration::Empty | Registration::Retired(_), None) => {
            let export = transitions::baseline(owner, selection.relations).await.map_err(Failure::Read)?;
            return export.publish(|tip, base| {
                if tip.position != head { return Err(Failure::StaleSelection.into()); }
                let mut weights = BTreeMap::new();
                for record in base.records {
                    add(&mut weights, projection.project(&record)?, 1, limit)?;
                }
                let held = Held::complete(None, None, cursor(scope, &tip), weights, |_, _| false)
                    .map_err(Failure::Correction)?;
                projection.fold(&mut state, Input::Seed(held.weights().clone()))?;
                let answer = projection.result(state)?;
                checkpoint(journal, None, &tip, &held)?;
                release(&tip, answer)
            });
        }
        (Registration::Active { tip, image }, Some(expected))
            if &tip == expected && tip.relations == selection.relations => {
                let saved: Image<Scope, u64, P::Key> = codec().deserialize(image).map_err(|_| Failure::InvalidImage)?;
                if saved.weights.len() > limit { return Err(Failure::Budget.into()); }
                let held = Held::restore(saved, &cursor(scope, &tip)).map_err(Failure::Correction)?;
                (tip, held)
            }
        _ => return Err(Failure::WrongPredecessor.into()),
    };
    // Let the source rule out invalidation before exposing even the seed
    // to the projection. A retry with a smaller page cannot seed twice.
    let mut seeded = false;
    let mut through = head;
    loop {
        let reply = transitions::resume(owner, &prior, through).await.map_err(Failure::Read)?;
        let export = match reply {
            Continuation::Current(export) => return export.publish(|tip, ()| {
                if tip.position != head { return Err(Failure::Incomplete.into()); }
                if !seeded { projection.fold(&mut state, Input::Seed(held.weights().clone()))?; }
                release(&tip, projection.result(state)?)
            }),
            Continuation::Changes(export) => export,
            Continuation::Invalidated { .. } | Continuation::Collected { .. } => {
                let expected = predecessor.ok_or(Failure::WrongPredecessor)?;
                let retired = transitions::with_closures(owner, expected, |at, _| {
                    if head != at { return Err(Failure::StaleSelection); }
                    derivation::retire(journal, expected, at).map_err(Failure::Publish)
                }).map_err(Failure::Read)??;
                return Err(Failure::Retired(retired).into());
            }
            Continuation::Replaced => return Err(Failure::Replaced.into()),
            Continuation::BudgetExceeded { through: next } => {
                if next <= prior.position || next >= through { return Err(Failure::Budget.into()); }
                through = next;
                continue;
            }
        };
        let apply = |tip: &SourceTip, turns: Vec<transitions::Turn>, held: &mut Held<P::Key>, state: &mut P::State| -> Result<(), P::Error> {
            if tip.position != through || tip.position <= prior.position { return Err(Failure::Incomplete.into()); }
            if !seeded { projection.fold(state, Input::Seed(held.weights().clone()))?; }
            // A whole-population replacement may withdraw every old key
            // and insert a disjoint set in the same turn.
            let delta_limit = limit.saturating_mul(2);
            for turn in turns {
                let mut delta = BTreeMap::new();
                for edit in turn.edits {
                    let (before, after) = edit.images();
                    if let Some(record) = before { add(&mut delta, projection.project(record)?, -1, delta_limit)?; }
                    if let Some(record) = after { add(&mut delta, projection.project(record)?, 1, delta_limit)?; }
                }
                let next = Cursor { scope, sequence: turn.position, cut: turn.timestamp_us };
                *held = held.corrected(held.cursor(), next, &delta, |a, b| a <= b).map_err(Failure::Correction)?;
                if held.weights().len() > limit { return Err(Failure::Budget.into()); }
                projection.fold(state, Input::Correction(delta))?;
            }
            if held.cursor() != &cursor(scope, tip) { return Err(Failure::Incomplete.into()); }
            Ok(())
        };
        if through == head {
            return export.publish(|tip, turns| {
                apply(&tip, turns, &mut held, &mut state)?;
                let answer = projection.result(state)?;
                checkpoint(journal, predecessor, &tip, &held)?;
                release(&tip, answer)
            });
        }
        prior = export.publish(|tip, turns| {
            apply(&tip, turns, &mut held, &mut state)?;
            Ok::<_, P::Error>(tip)
        })?;
        seeded = true;
        through = head;
    }
}

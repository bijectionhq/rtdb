//! A submission and all resolutions it induces share one publication epoch.
//! Admission never lends out the member mutably. Its consuming capability
//! dispatches exactly the request and retry identity checked under the lock.

use std::{collections::BTreeMap, sync::{Arc, Mutex}};

use rtdb_history::history_pin::RaisedFloor;
use rtdb_typed_model::{
    generation_floor::GenerationLease, judge::judge_step::RetryRoute,
    submit::{HistoryWindow, PreparedSubmission, Refusal, Submit},
};
use {rtdb_value::{coord::{DatabaseId, LogId, TimedCut, Version}, error::Anomaly, hash::Digest, timestamp::Timestamp}, rtdb_domain::{scope::DecisionScope, lapse::WitnessedLower, retry_identity::RetryIdentity}};

use crate::durable::LocalSubmission;
use super::{Registered, Standalone, register::{Mutation, WritePermit}};
use super::{FamilySet, FamilyWriters, Id, LocalClock, MemoryDatabase, invalid, transition::{FamilyMember, SettlementReport}};
use super::super::{StampRefusal, SubmitOrder, purge};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transaction_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transaction_w30_step;
pub(super) use transaction_step::names_member;
pub use transaction_w30_step::FamilyChange;

/// A passive turn over the installation's locked family state. Borrowing
/// mutable authority incurs a publication obligation before the first edit,
/// including stationary observations, refusals and lost replies. No change
/// to the head or to the caller's response can cancel that obligation.
pub struct FamilyTurn<'a, S> {
    state: &'a mut S,
    changed: Option<FamilyChange>,
}

impl<S> FamilyTurn<'_, S> {
    pub fn view(&self) -> &S { self.state }

    pub fn update(&mut self, kind: FamilyChange) -> &mut S {
        self.changed = Some(transaction_w30_step::owed_change(self.changed, kind));
        self.state
    }

    /// The publication owner must fence its state on an uncertain barrier.
    /// The action's return type is deliberately opaque, including errors.
    pub fn run<R, E>(
        state: &mut S, act: impl FnOnce(&mut FamilyTurn<'_, S>) -> R,
        publish: impl FnOnce(&mut S, FamilyChange) -> Result<(), E>,
    ) -> Result<R, E> {
        let mut turn = FamilyTurn { state, changed: None };
        let outcome = act(&mut turn);
        if let Some(kind) = turn.changed { publish(turn.state, kind)?; }
        Ok(outcome)
    }
}

pub struct Attempt<'a> {
    pub principal: Digest,
    pub key: &'a RetryIdentity,
    pub clock: LocalClock,
}

pub enum Admission<'a, T, E> {
    Expired,
    Invalid(E),
    Retained(&'a T, Replay<'a>),
    Fresh(Fresh<'a, T>),
}

/// The admission callback can reject or consume the capability once.
/// It cannot replace the bound request, choose a stamp, repeat the decision
/// or access a mutable database. The separate issuer hook owns installation.
pub struct Fresh<'a, T> {
    owner: &'a mut T,
    order: FamilyOrder<'a>,
}

impl<T> Fresh<'_, T> {
    pub fn execute<'a>(self, context: T::Context) -> T::Reply
    where T: FamilyIssuer<'a> {
        self.owner.issue(self.order, context)
    }
}

/// The trusted installation hook. A journaled member folds the clock and
/// executes the native order inside one journal turn, even on a lost reply.
pub trait FamilyIssuer<'a>: FamilyMember {
    type Context;
    type Reply;
    fn issue(&mut self, order: FamilyOrder<'_>, context: Self::Context) -> Self::Reply;
}

pub struct Replay<'a> {
    db: &'a MemoryDatabase,
    request: &'a Submit,
    principal: Digest,
}

impl Replay<'_> {
    /// A replay uses the same bound body, with its original physical ordinals.
    pub fn answer<R>(
        self, expects_versions: bool, cover: Option<u64>,
        project: impl FnOnce(&PreparedSubmission<'_>, SubmitOrder) -> R,
    ) -> Option<R> {
        let prepared = self.request.prepare_local(expects_versions, true)?;
        let answer = self.db.replay_ordered(prepared.request(), self.principal, cover);
        Some(project(&prepared, answer))
    }
}

pub struct FamilyOrder<'a> {
    authority: Mutation,
    predecessor: TimedCut,
    request: &'a Submit,
    principal: Digest,
    clock: LocalClock,
    previous: Option<Timestamp>,
    latest: Option<Timestamp>,
}

pub struct DecisionPolicy<'a> {
    pub visibility: &'a DecisionScope,
    pub lease: Option<&'a GenerationLease>,
    pub versions: Option<&'a rtdb_domain::table_versions::VersionExpectation>,
    pub cover: Option<u64>,
}

#[derive(Debug)]
pub enum OrderError {
    Stamp(StampRefusal),
    Envelope,
}

/// The earliest time that the window of a request admits.
fn opens(within: Option<HistoryWindow>) -> Option<Timestamp> {
    match within {
        Some(HistoryWindow::NotBefore(at) | HistoryWindow::Between { not_before: at, .. }) => Some(at),
        Some(HistoryWindow::Before(_)) | None => None,
    }
}

impl FamilyOrder<'_> {
    pub fn clock(&self) -> LocalClock { self.clock }

    /// The window belongs to the bound request. The host supplies admission
    /// policy and the projection for a single volatile or journaled decision.
    pub fn prepare<R>(
        self, policy: DecisionPolicy<'_>, install: impl FnOnce(LocalSubmission<'_>) -> R,
    ) -> Result<R, OrderError> {
        let opens = opens(self.request.within);
        let stamp = self.clock.fresh_stamp(self.previous, self.latest, opens).map_err(OrderError::Stamp)?;
        let prepared = self.request.prepare_local(policy.versions.is_some(), false).ok_or(OrderError::Envelope)?;
        Ok(install(LocalSubmission {
            authority: self.authority,
            predecessor: self.predecessor, prepared: &prepared, principal: self.principal, visibility: policy.visibility,
            stamp, witness: self.clock.witness(Some(stamp)), cover: policy.cover,
            lease: policy.lease, versions: policy.versions,
        }))
    }
}

/// Orders one prepared submission, with the ordinals of its own request.
fn submitted(db: &mut MemoryDatabase, submission: LocalSubmission<'_>) -> SubmitOrder {
    let prepared = submission.prepared();
    submission.order(db).ok().and_then(|(answer, _)| answer.submitted(prepared.ordinals()))
        .unwrap_or(SubmitOrder::Refused(Refusal::EvidenceUnavailable))
}

/// The request that is to be ordered is the one that was admitted, in the log of the database that was asked.
fn check_request(request: &Submit, key: &RetryIdentity, id: Id) -> Result<(), Anomaly> {
    let same_log = request.database_id == LogId::of(DatabaseId(id)).bytes();
    if !transaction_w30_step::binds_attempt(&request.retry_key == key, same_log) {
        return Err(invalid("The family request does not match the admitted database and retry identity"));
    }
    Ok(())
}

impl<'a> FamilyIssuer<'a> for MemoryDatabase {
    type Context = &'a DecisionScope;
    type Reply = Result<SubmitOrder, StampRefusal>;

    fn issue(&mut self, order: FamilyOrder<'_>, visibility: Self::Context) -> Self::Reply {
        if order.authority.require(self).is_err() { return Ok(SubmitOrder::Refused(Refusal::EvidenceUnavailable)); }
        if let Some(lower) = order.clock().witness(None) { self.witness_time(lower.as_timestamp()); }
        let policy = DecisionPolicy { visibility, lease: None, versions: None, cover: None };
        match order.prepare(policy, |submission| submitted(self, submission)) {
            Ok(answer) => Ok(answer),
            Err(OrderError::Stamp(error)) => Err(error),
            Err(OrderError::Envelope) => Ok(SubmitOrder::Refused(Refusal::Unsupported { feature: "local submission envelope".into() })),
        }
    }
}

#[derive(Debug)]
pub struct Collection {
    pub database: Id,
    pub requested: Version,
    pub raised: RaisedFloor<TimedCut>,
    pub keys_retained: bool,
}

#[derive(Debug, Default)]
pub struct Progress {
    pub settlement: SettlementReport,
    pub collections: Vec<Collection>,
    pub advanced: bool,
}

impl MemoryDatabase {
    pub fn has_pending_progress(&self) -> bool {
        let ledger = self.erasures.lock().expect("memory erase ledger");
        transaction_step::owes_progress(ledger.has_pending_members(), ledger.key_targets().len())
    }
}

impl FamilySet<Standalone> {
    pub fn transact<K: Ord + From<Id>, T: FamilyMember, E, R>(
        &mut self, id: Id, members: &mut BTreeMap<K, T>, attempt: Attempt<'_>,
        request: Result<&Submit, E>, apply: impl FnOnce(Admission<'_, T, E>) -> R,
    ) -> Result<(R, SettlementReport), Anomaly> {
        self.transact_authorized(Mutation::Standalone, id, members, attempt, request, apply)
    }

    /// Unticketed standalone submission, including the native retry
    /// comparison, input ordinal mapping and descendant settlement.
    pub fn submit(
        &mut self, id: Id, members: &mut BTreeMap<Id, MemoryDatabase>, request: &Submit,
        principal: Digest, visibility: &DecisionScope, clock: LocalClock,
    ) -> Result<(Result<SubmitOrder, StampRefusal>, SettlementReport), Anomaly> {
        let attempt = Attempt { principal, key: &request.retry_key, clock };
        self.transact(id, members, attempt, Ok::<_, std::convert::Infallible>(request), |admission| match admission {
            Admission::Expired => Ok(SubmitOrder::Refused(Refusal::KeyExpired)),
            Admission::Invalid(error) => match error {},
            Admission::Retained(_, replay) => Ok(replay.answer(false, None, |prepared, answer| {
                answer.submitted(prepared.ordinals())
            }).flatten().unwrap_or(SubmitOrder::Refused(Refusal::EvidenceUnavailable))),
            Admission::Fresh(fresh) => fresh.execute(visibility),
        })
    }
}

impl FamilySet<Registered> {
    pub fn transact_registered<K: Ord + From<Id>, T: FamilyMember, E, R>(
        &mut self, permit: WritePermit, id: Id, members: &mut BTreeMap<K, T>, attempt: Attempt<'_>,
        request: Result<&Submit, E>, apply: impl FnOnce(Admission<'_, T, E>) -> R,
    ) -> Result<(R, SettlementReport), Anomaly> {
        self.transact_authorized(Mutation::Registered(permit), id, members, attempt, request, apply)
    }
}

impl<A: FamilyWriters> FamilySet<A> {
    fn participant<'a, K: Ord + From<Id>, T: FamilyMember>(
        &self, id: Id, members: &'a BTreeMap<K, T>,
    ) -> Result<&'a T, Anomaly> {
        let member = members.get(&K::from(id)).ok_or_else(|| invalid("Missing family participant"))?;
        if !transaction_step::names_member(u128::from_be_bytes(member.view().id), u128::from_be_bytes(id)) {
            return Err(invalid("Wrong family participant"));
        }
        self.check_member(member.view())?;
        Ok(member)
    }

    /// A delayed clock reading cannot resurrect an expired attempt.
    /// On a fresh admission the owner folds time inside the same journal
    /// turn as the decision. Replay has no such mutable callback.
    fn fold_witness<K: Ord + From<Id>, T: FamilyMember>(
        &self, id: Id, members: &mut BTreeMap<K, T>, decides: bool, incoming: Option<WitnessedLower>,
    ) -> Result<(), Anomaly> {
        match transaction_step::prepare(decides, incoming) {
            transaction_step::Preparation::RequireTurn => self.check_turn(),
            transaction_step::Preparation::Witness(lower) => {
                members.get_mut(&K::from(id)).ok_or_else(|| invalid("Missing family participant"))?.witness(lower)
            }
            transaction_step::Preparation::Ready => Ok(()),
        }
    }

    /// A lost reply cannot suppress publication or settlement. A lowering
    /// error cannot mask key expiry. A mismatched body never reaches the host.
    fn transact_authorized<K: Ord + From<Id>, T: FamilyMember, E, R>(
        &mut self, authority: Mutation, id: Id, members: &mut BTreeMap<K, T>, attempt: Attempt<'_>,
        request: Result<&Submit, E>, apply: impl FnOnce(Admission<'_, T, E>) -> R,
    ) -> Result<(R, SettlementReport), Anomaly> {
        self.require_published(id)?;
        let Attempt { principal, key, clock } = attempt;
        let db = self.participant(id, members)?.view();
        authority.require(db)?;
        let incoming = clock.witness(None);
        let route = db.retry_route(principal, key, incoming.map(|time| time.as_timestamp()));
        if let Ok(body) = &request { check_request(body, key, id)?; }
        self.fold_witness(id, members, transaction_w30_step::will_decide(route == RetryRoute::Fresh, request.is_ok()), incoming)?;
        let owner = self.participant(id, members)?;
        let db = owner.view();
        let reply = match (route, request) {
            (RetryRoute::Expired, _) => apply(Admission::Expired),
            (_, Err(error)) => apply(Admission::Invalid(error)),
            (RetryRoute::Retained, Ok(request)) => apply(Admission::Retained(owner, Replay { db, request, principal })),
            (RetryRoute::Fresh, Ok(request)) => {
                let latest = self.ordered_time(id, |key| members.get(&K::from(key)).map(FamilyMember::view))?;
                let order = FamilyOrder {
                    authority,
                    predecessor: db.cut(), request, principal, clock, previous: db.state.time, latest: latest.map(|time| Timestamp(time.as_micros())),
                };
                let owner = members.get_mut(&K::from(id)).ok_or_else(|| invalid("Missing family participant"))?;
                apply(Admission::Fresh(Fresh { owner, order }))
            }
        };
        Ok((reply, self.finish(id, members)?))
    }

    fn finish<K: Ord + From<Id>, T: FamilyMember>(
        &mut self, id: Id, members: &mut BTreeMap<K, T>,
    ) -> Result<SettlementReport, Anomaly> {
        match self.begin() {
            Ok(mut turn) => turn.settle(id, members),
            Err(exhausted) => {
                // Capacity is immaterial to a retained answer. A pending
                // descendant still needs a publication position of its own.
                let owner = self.participant(id, members)?;
                let pending = owner.view().erasures.lock().expect("memory erase ledger").pending_members();
                let mut report = SettlementReport::default();
                for id in pending { report.deferred.push((id, exhausted.clone())); }
                Ok(report)
            }
        }
    }

    /// Resolve outstanding inherited writes without collecting masked history.
    /// Hosts use this when retaining erased history for a simulation.
    pub fn resolve<K: Ord + From<Id>, T: FamilyMember>(
        &mut self, participant: Id, members: &mut BTreeMap<K, T>,
    ) -> Result<SettlementReport, Anomaly> {
        if !self.participant(participant, members)?.view().has_pending_settlement() {
            return Ok(SettlementReport::default());
        }
        self.finish(participant, members)
    }

    /// Progress a volatile or jointly checkpointed family. Independent WAL
    /// owners use their own checkpoint and removal protocol for collection.
    /// No new head or epoch is required to release a key at an unchanged floor.
    pub fn progress<K: Ord + From<Id>, T: FamilyMember>(
        &mut self, participant: Id, members: &mut BTreeMap<K, T>,
    ) -> Result<Progress, Anomaly> {
        let owner = self.participant(participant, members)?;
        let ledger = Arc::clone(&owner.view().erasures);
        let mut report = Progress::default();
        if ledger.lock().expect("memory erase ledger").has_pending_members() {
            report.settlement = self.finish(participant, members)?;
            report.advanced = transaction_step::settled_any(report.settlement.resolved.len());
        }
        let targets = ledger.lock().expect("memory erase ledger").key_targets();
        for (database, requested) in targets {
            match self.collect_history(database, requested, members, &ledger) {
                Ok((collection, moved)) => {
                    report.advanced = transaction_step::advanced(report.advanced, moved, collection.keys_retained);
                    report.collections.push(collection);
                }
                Err(error) => report.settlement.deferred.push((database, error)),
            }
        }
        Ok(report)
    }

    /// Collects one purged history up to the requested floor, and tells whether its floor moved.
    fn collect_history<K: Ord + From<Id>, T: FamilyMember>(
        &mut self, database: Id, requested: Version, members: &mut BTreeMap<K, T>, ledger: &Arc<Mutex<purge::Family>>,
    ) -> Result<(Collection, bool), Anomaly> {
        let member = members.get_mut(&K::from(database)).ok_or_else(|| invalid("Missing purge history"))?;
        let db = member.family_database()?;
        let same_ledger = Arc::ptr_eq(ledger, &db.erasures);
        if !transaction_step::is_purge_history(u128::from_be_bytes(db.id), u128::from_be_bytes(database), same_ledger) {
            return Err(invalid("Wrong purge history"));
        }
        self.check_member(db)?;
        let before = db.retained_floor();
        let raised = db.reclaim(requested)?;
        let floor = db.retained_floor();
        member.record_collection();
        let db = self.participant(database, members)?.view();
        if db.retained_floor() != floor { return Err(invalid("Collection changed the retained floor")); }
        self.trim(database, floor.0)?;
        let keys_retained = ledger.lock().expect("memory erase ledger").names_keys_at(DatabaseId(database), requested);
        Ok((Collection { database, requested, raised, keys_retained }, before != floor))
    }
}

#[cfg(test)]
mod tests {
    use super::{FamilyChange, FamilyTurn};

    #[test]
    fn only_mutation_needs_a_barrier_and_an_unknown_reply_cannot_cancel_it() {
        let mut state = 0;
        let observed = FamilyTurn::run(&mut state, |turn| *turn.view(), |_, _| Err("unexpected publication"));
        assert_eq!(observed, Ok(0));
        let mut published = Vec::new();
        let reply = FamilyTurn::run(&mut state, |turn| {
            *turn.update(FamilyChange::Stationary) += 1;
            Err::<(), _>("lost")
        }, |state, change| {
            published.push((change, *state));
            Ok::<_, ()>(())
        });
        assert_eq!(reply, Ok(Err("lost")));
        assert_eq!(published, vec![(FamilyChange::Stationary, 1)]);
        let failed = FamilyTurn::run(&mut state, |turn| {
            *turn.update(FamilyChange::Decision) += 1;
            *turn.update(FamilyChange::Stationary) += 1;
            "acknowledged"
        }, |state, change| {
            published.push((change, *state));
            Err("uncertain barrier")
        });
        assert_eq!(failed, Err("uncertain barrier"));
        assert_eq!(published.last(), Some(&(FamilyChange::Decision, 3)));
    }
}

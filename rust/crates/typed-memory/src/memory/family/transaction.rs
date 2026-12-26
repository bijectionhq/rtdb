//! A submission and all resolutions it induces share one publication epoch.
//! Only a fresh attempt lends a mutable member to the host. A retry supplies
//! the original request to the same native receipt comparison as submit.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_history::history_pin::RaisedFloor;
use rtdb_typed::{judge::judge_step::RetryRoute, submit::{HistoryWindow, Refusal, Submit}};
use rtdb_value::{
    coord::{DatabaseId, TimedCut, Version}, error::Anomaly, hash::Digest, labels::DecisionVisibility,
    retry_identity::RetryIdentity, timestamp::Timestamp,
};

use super::{Families, Id, LocalClock, MemoryDatabase, invalid, transition::{FamilyMember, SettlementReport}};
use super::super::{StampRefusal, SubmitOrder};

pub struct Attempt<'a> {
    pub principal: Digest,
    pub key: &'a RetryIdentity,
    pub clock: LocalClock,
}

pub enum Admission<'a, T> {
    Expired,
    Retained(&'a T, Replay<'a>),
    Fresh(&'a mut T, FamilyOrder),
}

pub struct Replay<'a> {
    db: &'a MemoryDatabase,
    key: &'a RetryIdentity,
    principal: Digest,
}

impl Replay<'_> {
    /// Returns physical ordinals. Apply the prepared request's ordinal map once.
    pub fn answer(self, request: &Submit, cover: Option<u64>) -> SubmitOrder {
        if &request.retry_key != self.key {
            return SubmitOrder::Refused(Refusal::EvidenceUnavailable);
        }
        self.db.replay_ordered(request, self.principal, cover)
    }
}

pub struct FamilyOrder {
    clock: LocalClock,
    previous: Option<Timestamp>,
    latest: Option<Timestamp>,
}

impl FamilyOrder {
    pub fn clock(&self) -> LocalClock { self.clock }

    pub fn stamp(&self, opens: Option<Timestamp>) -> Result<Timestamp, StampRefusal> {
        self.clock.fresh_stamp(self.previous, self.latest, opens)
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
        ledger.has_pending_members() || !ledger.key_targets().is_empty()
    }
}

impl Families {
    fn participant<'a, K: Ord + From<Id>, T: FamilyMember>(
        &self, id: Id, members: &'a BTreeMap<K, T>,
    ) -> Result<&'a T, Anomaly> {
        let member = members.get(&K::from(id)).ok_or_else(|| invalid("Missing family participant"))?;
        if member.view().id != id { return Err(invalid("Wrong family participant")); }
        self.check_member(member.view())?;
        Ok(member)
    }

    /// The callback owns local submission and custody framing. A lost reply
    /// cannot suppress publication or settlement. At exhaustion only the
    /// immutable arms are accessible, even if a callback ignores the route.
    pub fn transact<K: Ord + From<Id>, T: FamilyMember, R>(
        &mut self, id: Id, members: &mut BTreeMap<K, T>, attempt: Attempt<'_>,
        apply: impl FnOnce(Admission<'_, T>) -> R,
    ) -> Result<(R, SettlementReport), Anomaly> {
        let Attempt { principal, key, clock } = attempt;
        let db = self.participant(id, members)?.view();
        let incoming = clock.witness(None);
        let route = db.retry_route(principal, key, incoming.map(|time| time.as_timestamp()));
        if route == RetryRoute::Fresh { self.check_turn()?; }
        // A delayed clock reading cannot resurrect an expired attempt.
        // On a fresh admission the owner folds time inside the same journal
        // turn as the decision. Replay has no such mutable callback.
        if route != RetryRoute::Fresh && let Some(lower) = incoming {
            members.get_mut(&K::from(id)).ok_or_else(|| invalid("Missing family participant"))?.witness(lower)?;
        }
        let owner = self.participant(id, members)?;
        let db = owner.view();
        let reply = match route {
            RetryRoute::Expired => apply(Admission::Expired),
            RetryRoute::Retained => apply(Admission::Retained(owner, Replay { db, key, principal })),
            RetryRoute::Fresh => {
                let latest = self.ordered_time(id, |key| members.get(&K::from(key)).map(FamilyMember::view))?;
                let order = FamilyOrder {
                    clock, previous: db.state.time, latest: latest.map(|time| Timestamp(time.as_micros())),
                };
                let owner = members.get_mut(&K::from(id)).ok_or_else(|| invalid("Missing family participant"))?;
                apply(Admission::Fresh(owner, order))
            }
        };
        Ok((reply, self.finish(id, members)?))
    }

    /// Unticketed standalone submission, including the native retry
    /// comparison, input ordinal mapping and descendant settlement.
    pub fn submit(
        &mut self, id: Id, members: &mut BTreeMap<Id, MemoryDatabase>, request: &Submit,
        principal: Digest, visibility: &DecisionVisibility, clock: LocalClock,
    ) -> Result<(Result<SubmitOrder, StampRefusal>, SettlementReport), Anomaly> {
        let attempt = Attempt { principal, key: &request.retry_key, clock };
        self.transact(id, members, attempt, |admission| Ok(match admission {
            Admission::Expired => SubmitOrder::Refused(Refusal::KeyExpired),
            Admission::Retained(_, replay) => {
                let Some(prepared) = request.prepare_local(false, true) else {
                    return Ok(SubmitOrder::Refused(Refusal::EvidenceUnavailable));
                };
                replay.answer(prepared.request(), None).submitted(prepared.ordinals())
                    .unwrap_or(SubmitOrder::Refused(Refusal::EvidenceUnavailable))
            }
            Admission::Fresh(db, order) => {
                if let Some(lower) = order.clock().witness(None) { db.witness_time(lower.as_timestamp()); }
                let opens = match request.within {
                    Some(HistoryWindow::NotBefore(at) | HistoryWindow::Between { not_before: at, .. }) => Some(at),
                    Some(HistoryWindow::Before(_)) | None => None,
                };
                db.submit_ordered(request, principal, visibility, order.stamp(opens)?, &Default::default())
            }
        }))
    }

    fn finish<K: Ord + From<Id>, T: FamilyMember>(
        &mut self, id: Id, members: &mut BTreeMap<K, T>,
    ) -> Result<SettlementReport, Anomaly> {
        match self.begin() {
            Ok(mut turn) => turn.settle(id, members),
            Err(exhausted) => {
                // Capacity is immaterial to a retained answer. A pending
                // descendant still needs a publication position of its own.
                let owner = members.get(&K::from(id)).ok_or_else(|| invalid("Missing family participant"))?;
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
            report.advanced = !report.settlement.resolved.is_empty();
        }
        let targets = ledger.lock().expect("memory erase ledger").key_targets();
        for (database, requested) in targets {
            let result = (|| {
                let member = members.get_mut(&K::from(database)).ok_or_else(|| invalid("Missing purge history"))?;
                let db = member.database();
                if db.id != database || !Arc::ptr_eq(&ledger, &db.erasures) {
                    return Err(invalid("Wrong purge history"));
                }
                self.check_member(db)?;
                let before = db.retained_floor();
                let raised = db.reclaim(requested)?;
                self.trim(database, db.retention.floor)?;
                let keys_retained = ledger.lock().expect("memory erase ledger")
                    .names_keys_at(DatabaseId(database), requested);
                report.advanced |= before != db.retained_floor() || !keys_retained;
                report.collections.push(Collection { database, requested, raised, keys_retained });
                Ok(())
            })();
            if let Err(error) = result { report.settlement.deferred.push((database, error)); }
        }
        Ok(report)
    }
}

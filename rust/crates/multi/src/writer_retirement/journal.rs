use std::collections::BTreeMap;

use bytes::Bytes;
use rtdb_server::multi::activation::WriterRetirementStream;
use rtdb_stream_journal::Lsn;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use uuid::Uuid;

use super::{
    WriterOwnerBinding,
    protocol::{
        Authorization, Decision, Fence, Membership, Receipt, RetirementCheck, Selection,
        SurvivorRepair, SurvivorReplacement,
    },
};

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Commission {
    pub owner: WriterOwnerBinding,
    pub application_journal: Uuid,
    pub application_root: Uuid,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(
    tag = "writer_retirement_v1",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(super) enum Record {
    Commissioned { commission: Commission },
    Reserved { selection: Selection },
    Fenced { fence: Fence },
    Decided { decision: Decision },
    Delivering { authorization: Authorization },
    RepairAuthorized { repair: SurvivorRepair },
    RepairCompleted { replacement: SurvivorReplacement },
    Completed { receipt: Receipt },
}

#[derive(Clone)]
pub(super) struct Pending {
    pub selection: Selection,
    pub fence: Option<Fence>,
    pub decision: Option<Decision>,
    pub membership: Option<Membership>,
    pub authorization: Option<Authorization>,
    pub repair: Option<SurvivorRepair>,
}

impl Pending {
    pub fn check(&self, check: &RetirementCheck) -> Result<()> {
        if self.decision.as_ref() != Some(&check.decision)
            || !check.membership.valid(&self.selection)
        {
            return Err(refused());
        }
        let current = &check.membership;
        let matches = match &self.membership {
            Some(previous) => {
                current.same_assignments(previous)
                    || self.authorization.is_some() && current.suppresses(previous, &self.selection)
            }
            None => current.initial(&check.decision),
        };
        matches.then_some(()).ok_or_else(refused)
    }

    fn ready_to_complete(&self) -> bool {
        self.repair.is_none()
            && self
                .authorization
                .as_ref()
                .zip(self.membership.as_ref())
                .is_some_and(|(auth, membership)| {
                    membership.same_assignments(&auth.check.membership)
                })
    }
}

#[derive(Clone)]
struct Completed {
    decision: Decision,
    receipt: Receipt,
}

pub(super) struct State {
    head: Lsn,
    commissioned: bool,
    pending: Option<Pending>,
    completed: BTreeMap<Uuid, Completed>,
    replacements: BTreeMap<Uuid, SurvivorReplacement>,
    completed_revision: u64,
}

impl Default for State {
    fn default() -> Self {
        Self {
            head: Lsn(0),
            commissioned: false,
            pending: None,
            completed: BTreeMap::new(),
            replacements: BTreeMap::new(),
            completed_revision: 0,
        }
    }
}

impl State {
    pub fn is_commissioned(&self) -> bool {
        self.commissioned
    }

    pub fn pending(&self, selection: &Selection) -> Result<&Pending> {
        self.pending
            .as_ref()
            .filter(|pending| pending.selection == *selection)
            .ok_or_else(refused)
    }

    pub fn decision(&self, operation: Uuid) -> Option<Decision> {
        if let Some(completed) = self.completed.get(&operation) {
            return Some(completed.decision.clone());
        }
        let pending = self.pending.as_ref()?;
        (pending.selection.request.operation == operation)
            .then(|| pending.decision.clone())
            .flatten()
    }

    pub fn authorize_repair(&self, repair: &SurvivorRepair) -> Result<bool> {
        if let Some(previous) = self.replacements.get(&repair.launch.attempt) {
            return (previous.repair == *repair)
                .then_some(false)
                .ok_or_else(refused);
        }
        let pending = self.pending(&repair.check.decision.selection)?;
        pending.check(&repair.check)?;
        if !repair.binds() {
            return Err(refused());
        }
        if let Some(previous) = &pending.repair {
            return (previous == repair).then_some(false).ok_or_else(refused);
        }
        Ok(true)
    }

    pub fn complete_repair(&self, replacement: &SurvivorReplacement) -> Result<bool> {
        if let Some(previous) = self.replacements.get(&replacement.repair.launch.attempt) {
            return (previous == replacement)
                .then_some(false)
                .ok_or_else(refused);
        }
        let pending = self.pending(&replacement.repair.check.decision.selection)?;
        if pending.repair.as_ref() != Some(&replacement.repair)
            || replacement.membership().is_none()
        {
            return Err(refused());
        }
        Ok(true)
    }

    fn classify(&self, record: &Record, commission: &Commission) -> Result<bool> {
        if let Record::Commissioned {
            commission: requested,
        } = record
        {
            return (requested == commission)
                .then_some(!self.commissioned)
                .ok_or_else(refused);
        }
        if !self.commissioned {
            return Err(refused());
        }
        let fresh = match record {
            Record::Commissioned { .. } => unreachable!(),
            Record::Reserved { selection } => {
                if let Some(pending) = &self.pending {
                    if pending.selection == *selection {
                        return Ok(false);
                    }
                    return Err(refused());
                }
                if !selection.valid(&commission.owner)
                    || selection.membership_revision < self.completed_revision
                    || self.completed.contains_key(&selection.request.operation)
                    || self.completed.values().any(|completed| {
                        completed.receipt.reservation == selection.id
                            || completed.receipt.removed.node == selection.request.victim.node
                    })
                {
                    return Err(refused());
                }
                true
            }
            Record::Fenced { fence } => {
                let pending = self.pending.as_ref().ok_or_else(refused)?;
                if !fence.binds(&pending.selection) {
                    return Err(refused());
                }
                match &pending.fence {
                    Some(previous) if previous == fence => false,
                    Some(_) => return Err(refused()),
                    None => true,
                }
            }
            Record::Decided { decision } => {
                if let Some(completed) = self.completed.get(&decision.selection.request.operation) {
                    return if completed.decision == *decision {
                        Ok(false)
                    } else {
                        Err(refused())
                    };
                }
                let pending = self.pending(&decision.selection)?;
                if pending.fence.as_ref() != Some(&decision.handoff.fence)
                    || !decision.handoff.binds(&decision.selection)
                {
                    return Err(refused());
                }
                match &pending.decision {
                    Some(previous) if previous == decision => false,
                    Some(_) => return Err(refused()),
                    None => true,
                }
            }
            Record::Delivering { authorization } => {
                let pending = self.pending(&authorization.check.decision.selection)?;
                pending.check(&authorization.check)?;
                if pending.repair.is_some() || !authorization.binds() {
                    return Err(refused());
                }
                pending.authorization.as_ref() != Some(authorization)
            }
            Record::RepairAuthorized { repair } => self.authorize_repair(repair)?,
            Record::RepairCompleted { replacement } => self.complete_repair(replacement)?,
            Record::Completed { receipt } => {
                if let Some(previous) = self.completed.get(&receipt.operation) {
                    return if previous.receipt == *receipt {
                        Ok(false)
                    } else {
                        Err(refused())
                    };
                }
                let pending = self.pending.as_ref().ok_or_else(refused)?;
                if !pending.ready_to_complete() || !receipt.binds(&pending.selection) {
                    return Err(refused());
                }
                true
            }
        };
        Ok(fresh)
    }

    fn apply(&mut self, head: Lsn, record: Record) {
        self.head = head;
        match record {
            Record::Commissioned { .. } => self.commissioned = true,
            Record::Reserved { selection } => {
                self.pending = Some(Pending {
                    selection,
                    fence: None,
                    decision: None,
                    membership: None,
                    authorization: None,
                    repair: None,
                });
            }
            Record::Fenced { fence } => {
                self.pending.as_mut().expect("classified reservation").fence = Some(fence)
            }
            Record::Decided { decision } => {
                self.pending
                    .as_mut()
                    .expect("classified reservation")
                    .decision = Some(decision)
            }
            Record::Delivering { authorization } => {
                let pending = self.pending.as_mut().expect("classified decision");
                pending.membership = Some(authorization.check.membership.clone());
                pending.authorization = Some(authorization);
            }
            Record::RepairAuthorized { repair } => {
                let pending = self.pending.as_mut().expect("classified repair");
                pending.membership = Some(repair.check.membership.clone());
                pending.repair = Some(repair);
            }
            Record::RepairCompleted { replacement } => {
                let pending = self.pending.as_mut().expect("classified replacement");
                pending.membership = replacement.membership();
                pending.repair = None;
                pending.authorization = None;
                self.replacements
                    .insert(replacement.repair.launch.attempt, replacement);
            }
            Record::Completed { receipt } => {
                let pending = self.pending.take().expect("classified delivery");
                let membership = pending.membership.expect("classified delivery");
                self.completed_revision = membership.revision.saturating_add(u64::from(
                    membership.desired == pending.selection.desired_before,
                ));
                let decision = pending.decision.expect("classified decision");
                self.completed
                    .insert(receipt.operation, Completed { decision, receipt });
            }
        }
    }
}

pub(super) struct RetirementJournal {
    stream: WriterRetirementStream,
    commission: Commission,
    observed: Mutex<State>,
}

impl RetirementJournal {
    pub fn new(stream: WriterRetirementStream, commission: Commission) -> Self {
        Self {
            stream,
            commission,
            observed: Mutex::default(),
        }
    }

    pub async fn read<T>(&self, inspect: impl FnOnce(&State) -> Result<T>) -> Result<T> {
        let mut observed = self.observed.lock().await;
        self.refresh(&mut observed).await?;
        inspect(&observed)
    }

    pub async fn write(&self, record: Record) -> Result<()> {
        let mut observed = self.observed.lock().await;
        for _ in 0..16 {
            self.refresh(&mut observed).await?;
            if !observed.classify(&record, &self.commission)? {
                return Ok(());
            }
            let bytes = Bytes::from(serde_json::to_vec(&record).map_err(|_| corrupt())?);
            let at = next(observed.head)?;
            if self.stream.compare_append(observed.head, bytes).await? {
                self.refresh(&mut observed).await?;
                return if observed.head >= at {
                    Ok(())
                } else {
                    Err(corrupt())
                };
            }
        }
        Err(unavailable())
    }

    async fn refresh(&self, state: &mut State) -> Result<()> {
        let head = self.stream.head().await?;
        if head < state.head {
            return Err(corrupt());
        }
        while state.head < head {
            let from = next(state.head)?;
            let page = self.stream.read(from, head, 64).await?;
            let before = state.head;
            for (at, bytes) in page.records {
                if at != next(state.head)? {
                    return Err(corrupt());
                }
                let record = serde_json::from_slice(&bytes).map_err(|_| corrupt())?;
                if !state
                    .classify(&record, &self.commission)
                    .map_err(|_| corrupt())?
                {
                    return Err(corrupt());
                }
                state.apply(at, record);
            }
            if state.head == before {
                return Err(unavailable());
            }
        }
        Ok(())
    }
}

fn next(head: Lsn) -> Result<Lsn> {
    head.0.checked_add(1).map(Lsn).ok_or_else(corrupt)
}

pub(super) fn refused() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.multi/writer-retirement",
        "The operation differs from the commissioned writer retirement or its next allowed step",
    )
}

fn unavailable() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb.multi/writer-retirement-journal",
        "The writer retirement history could not be read or changed at its current head",
    )
}

fn corrupt() -> Anomaly {
    Anomaly::fault(
        "rtdb.multi/writer-retirement-journal",
        "The signed writer retirement history is invalid for this commissioning",
    )
}

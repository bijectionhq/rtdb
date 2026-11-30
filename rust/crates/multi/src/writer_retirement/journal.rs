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
    protocol::{Decision, Fence, Receipt, Selection},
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
    Delivering { operation: Uuid },
    Completed { receipt: Receipt },
}

#[derive(Clone)]
pub(super) struct Pending {
    pub selection: Selection,
    pub fence: Option<Fence>,
    pub decision: Option<Decision>,
    pub delivering: bool,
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
    completed_revision: u64,
}

impl Default for State {
    fn default() -> Self {
        Self {
            head: Lsn(0),
            commissioned: false,
            pending: None,
            completed: BTreeMap::new(),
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
                    || selection.membership_revision <= self.completed_revision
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
            Record::Delivering { operation } => {
                let pending = self.pending.as_ref().ok_or_else(refused)?;
                if pending.selection.request.operation != *operation || pending.decision.is_none() {
                    return Err(refused());
                }
                !pending.delivering
            }
            Record::Completed { receipt } => {
                if let Some(previous) = self.completed.get(&receipt.operation) {
                    return if previous.receipt == *receipt {
                        Ok(false)
                    } else {
                        Err(refused())
                    };
                }
                let pending = self.pending.as_ref().ok_or_else(refused)?;
                if !pending.delivering || !receipt.binds(&pending.selection) {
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
                    delivering: false,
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
            Record::Delivering { .. } => {
                self.pending
                    .as_mut()
                    .expect("classified decision")
                    .delivering = true
            }
            Record::Completed { receipt } => {
                let pending = self.pending.take().expect("classified delivery");
                self.completed_revision = pending.selection.membership_revision;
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

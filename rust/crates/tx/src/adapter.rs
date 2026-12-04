//! Resolves adapter submissions against one authenticated log predecessor.

use std::collections::BTreeMap;

use rtdb_types::kernel::{Digest, Pos};
use rtdb_types::Timestamp;
use rtdb_types::adapter::{
    BoundedAdd, Branch, ChangeError, Condition, Guard, Head, Op, Predecessor, Recorded, Refusal,
    RetainedReceipt, Submit, Touch, Value, Write,
};
use sha2::{Digest as _, Sha256};

use crate::{
    system_time::{self, TimeRefusal, TimeReq},
    transact::encoding,
};

mod bounded_add;
mod frame;
pub use frame::SubmitFrame;

/// A departing writer's handoff: the epoch it departs from, the cut its last batch committed at, and what the successor's
/// seal needs.
///
/// The seal is the cell lifecycle's planned move on the successor node: its seal of the head register at `version`
/// to `Hot{successor}`, which installs head version `version + 1` as the successor's epoch, then
/// opening the writer on the `Won` that seal returns. A seal expecting any other version fails, so no other
/// seal lands between this handoff and that one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterHandoff {
    pub epoch: u64,
    pub cut: rtdb_types::applied_cut::Cut,
    /// The head register's version this writer's seat stands at: the version the successor's seal expects.
    pub version: u64,
    /// The departing writer's key, the `writer` of the `Hot` head the successor's seal replaces.
    pub last_writer: [u8; 32],
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BatchOutcome {
    Writes { branch: Branch, writes: Vec<Write> },
    Refused(Refusal),
}

#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedBatch {
    predecessor: Head,
    position: Pos,
    time: Timestamp,
    observed: Timestamp,
    principal: Digest,
    retry_key: Vec<u8>,
    fingerprint: Digest,
    outcome: BatchOutcome,
}

impl PreparedBatch {
    /// Binds the decided batch to its reserved log position without changing the cut its guards observed.
    pub(crate) fn at_log_position(mut self, position: Pos) -> Option<Self> {
        if position < self.position { return None; }
        self.predecessor.cut.through = Pos(position.0 - 1);
        self.position = position;
        Some(self)
    }

    pub fn predecessor(&self) -> Head {
        self.predecessor
    }
    pub fn position(&self) -> Pos {
        self.position
    }
    pub fn time(&self) -> Timestamp {
        self.time
    }
    pub fn observed(&self) -> Timestamp {
        self.observed
    }
    pub fn principal(&self) -> &Digest {
        &self.principal
    }
    pub fn retry_key(&self) -> &[u8] {
        &self.retry_key
    }
    pub fn fingerprint(&self) -> &Digest {
        &self.fingerprint
    }
    pub fn outcome(&self) -> &BatchOutcome {
        &self.outcome
    }
    pub fn into_outcome(self) -> BatchOutcome {
        self.outcome
    }
}

#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Resolution {
    Replay(Recorded),
    Validated {
        head: Head,
        branch: Branch,
        requested: Timestamp,
    },
    Append(PreparedBatch),
}

impl From<TimeRefusal> for Refusal {
    fn from(refusal: TimeRefusal) -> Self {
        match refusal {
            TimeRefusal::NotAfterPredecessor { predecessor } => Self::NotAfterPredecessor {
                predecessor: Timestamp(predecessor),
            },
            TimeRefusal::LeadsTooFar => Self::LeadsTooFar,
            TimeRefusal::Exhausted => Self::ClockExhausted,
        }
    }
}

fn guard_conflict(
    view: &impl Predecessor,
    head: Head,
    guard: &Guard,
    index: usize,
) -> Result<Option<Pos>, Refusal> {
    match guard {
        Guard::Absent(key) => Ok(view.value(key)?.map(|_| head.cut.through)),
        Guard::Unchanged {
            table,
            range,
            since,
        } => {
            let since = Pos(*since);
            let predecessor = head.cut.through;
            if predecessor < since {
                return Err(Refusal::BasisAfterPredecessor {
                    guard: index,
                    predecessor,
                });
            }
            let changes = view.changes(table, since).map_err(|error| match error {
                ChangeError::Retired { floor } => Refusal::BasisRetired {
                    guard: index,
                    floor,
                },
                ChangeError::Unavailable => Refusal::EvidenceUnavailable,
            })?;
            if changes.iter().any(|change| change.at > predecessor) {
                return Err(Refusal::EvidenceUnavailable);
            }
            Ok(changes
                .iter()
                .filter(|change| {
                    since < change.at
                        && match &change.touch {
                            Touch::Key(key) => range.includes(key),
                            Touch::Erase(scope) => range.overlaps(scope),
                        }
                })
                .map(|change| change.at)
                .min())
        }
    }
}

fn counter(
    current: Option<&Value>,
    spec: &BoundedAdd,
    mutation: usize,
) -> Result<Option<Write>, Refusal> {
    if spec.min > spec.max {
        return Err(Refusal::CounterBound { mutation });
    }
    let previous = match current {
        Some(Value::Counter(current)) => *current,
        None => 0,
        Some(Value::Bytes(_)) => return Err(Refusal::CounterType { mutation }),
    };
    Ok(bounded_add::checked(previous, spec.delta, spec.min, spec.max).map(|next| Write {
        key: spec.key.clone(),
        value: Some(Value::Counter(next)),
    }))
}

fn conditional_adds(
    view: &impl Predecessor,
    adds: &[BoundedAdd],
) -> Result<Option<Vec<Write>>, Refusal> {
    let mut writes = Vec::with_capacity(adds.len());
    for (mutation, spec) in adds.iter().enumerate() {
        writes.extend(counter(view.value(&spec.key)?, spec, mutation)?);
    }
    Ok((writes.len() == adds.len()).then_some(writes))
}

fn conditional_assertions(
    view: &impl Predecessor,
    head: Head,
    assertions: &[Guard],
    first_index: usize,
) -> Result<Option<Vec<Write>>, Refusal> {
    let mut passed = true;
    for (offset, assertion) in assertions.iter().enumerate() {
        passed &= guard_conflict(view, head, assertion, first_index + offset)?.is_none();
    }
    Ok(passed.then(Vec::new))
}

fn selected<'a>(
    view: &impl Predecessor,
    head: Head,
    submit: &'a Submit,
) -> Result<(Branch, Vec<Write>, &'a [Op]), Refusal> {
    let mut first_conflict = None;
    for (index, guard) in submit.guards.iter().enumerate() {
        if let Some(at) = guard_conflict(view, head, guard, index)? {
            first_conflict =
                Some(first_conflict.map_or((at, index), |first| (at, index).min(first)));
        }
    }
    if let Some((_, guard)) = first_conflict {
        return Err(Refusal::AssertFailed { guard });
    }
    let Some(alternative) = &submit.alternative else {
        return Ok((Branch::Primary, Vec::new(), &submit.ops));
    };
    let conditional_writes = match &alternative.condition {
        Condition::Assert(guard) => {
            conditional_assertions(view, head, std::slice::from_ref(guard), submit.guards.len())?
        }
        Condition::AssertAll(group) => {
            conditional_assertions(view, head, group.guards(), submit.guards.len())?
        }
        Condition::Add(spec) => conditional_adds(view, std::slice::from_ref(spec))?,
        Condition::AddGroup(group) => conditional_adds(view, group.adds())?,
    };
    Ok(match conditional_writes {
        Some(writes) => (Branch::Primary, writes, &submit.ops),
        None => (Branch::Alternative, Vec::new(), &alternative.on_false),
    })
}

fn materialize(
    view: &impl Predecessor,
    mut writes: Vec<Write>,
    ops: &[Op],
) -> Result<Vec<Write>, Refusal> {
    let mut latest: BTreeMap<_, _> = writes
        .iter()
        .enumerate()
        .map(|(index, write)| (write.key.clone(), index))
        .collect();
    for (mutation, op) in ops.iter().enumerate() {
        let current = |key| match latest.get(key) {
            Some(&index) => Ok(writes[index].value.as_ref()),
            None => view.value(key),
        };
        let write = match op {
            Op::Put { key, value } => {
                if matches!(current(key)?, Some(Value::Counter(_))) {
                    return Err(Refusal::CounterType { mutation });
                }
                Write {
                    key: key.clone(),
                    value: Some(Value::Bytes(value.clone())),
                }
            }
            Op::Delete(key) => Write {
                key: key.clone(),
                value: None,
            },
            Op::Add(spec) => counter(current(&spec.key)?, spec, mutation)?
                .ok_or(Refusal::CounterBound { mutation })?,
        };
        latest.insert(write.key.clone(), writes.len());
        writes.push(write);
    }
    Ok(writes)
}

pub(crate) fn fingerprint(submit: &Submit) -> Result<Digest, Refusal> {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.adapter.v1/submit\0");
    encoding::encode_into(&mut digest, submit).map_err(|_| Refusal::EvidenceUnavailable)?;
    Ok(digest.finalize().into())
}

/// Resolve without applying state or sampling a clock.
/// The log driver must confirm the same predecessor before appending, and publish an applied receipt only after read-back and application.
/// A validation answers at this head and leaves its retry key available for revalidation.
pub fn resolve(
    view: &impl Predecessor,
    principal: Digest,
    submit: &Submit,
    observed: Timestamp,
    lead_micros: u64,
) -> Result<Resolution, Refusal> {
    let head = view.head();
    if submit.database_id != head.cut.database_id.0 {
        return Err(Refusal::HistoryRegressed { head });
    }
    if !(16..=64).contains(&submit.retry_key.len()) {
        return Err(Refusal::InvalidKey);
    }
    match view.receipt(&principal, &submit.retry_key)? {
        None => {}
        Some(RetainedReceipt::Redacted { position }) => {
            return Err(Refusal::RetryUnverifiable { position });
        }
        Some(RetainedReceipt::Expired) => return Err(Refusal::KeyExpired),
        Some(RetainedReceipt::Comparable {
            fingerprint: original,
            recorded,
        }) => {
            return if original == fingerprint(submit)? {
                Ok(Resolution::Replay(recorded))
            } else {
                Err(Refusal::KeyConflict)
            };
        }
    }
    if head.time == Some(Timestamp::MAX) {
        return Err(Refusal::EvidenceUnavailable);
    }
    let (branch, writes, ops) = selected(view, head, submit)?;
    if writes.is_empty() && ops.is_empty() {
        return Ok(Resolution::Validated {
            head,
            branch,
            requested: submit.requested,
        });
    }
    let position = head
        .cut
        .through
        .0
        .checked_add(1)
        .map(Pos)
        .ok_or(Refusal::EvidenceUnavailable)?;
    let previous = head.time.map(|time| time.0);
    let lead = Some(lead_micros);
    let request = TimeReq::Explicit {
        requested: submit.requested.0,
        observed: observed.0,
    };
    let (time, outcome) = match system_time::assign(lead, previous, request) {
        Ok(time) => {
            let writes = materialize(view, writes, ops)?;
            (Timestamp(time), BatchOutcome::Writes { branch, writes })
        }
        // The caller can propose a new time under the same key after this check.
        Err(refusal @ TimeRefusal::NotAfterPredecessor { .. }) => return Err(refusal.into()),
        Err(refusal) => {
            let automatic = system_time::assign(lead, previous, TimeReq::Observed(observed.0))?;
            (Timestamp(automatic), BatchOutcome::Refused(refusal.into()))
        }
    };
    Ok(Resolution::Append(PreparedBatch {
        predecessor: head,
        position,
        time,
        observed,
        principal,
        retry_key: submit.retry_key.clone(),
        fingerprint: fingerprint(submit)?,
        outcome,
    }))
}

#[cfg(test)]
mod tests;

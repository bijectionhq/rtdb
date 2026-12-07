//! Resolves adapter submissions against one authenticated log predecessor.

use std::collections::BTreeMap;

use {rtdb_budget::kernel::Digest, rtdb_value::coord::Version};
use rtdb_value::timestamp::Timestamp;
use crate::adapter_request::{BoundedAdd, Branch, ChangeError, Condition, Guard, Head, Key, Op, Predecessor, Recorded, Refusal, RetainedReceipt, RowDeadlineEdit, RowDeadlineEdited, SaturatingAddResult, Submit, Touch, Value, Write};
use bytes::Bytes;
use sha2::{Digest as _, Sha256};

use crate::{
    system_time::TimeRefusal,
    time::{self, SystemTime},
    transact::encoding,
};

mod bounded_add;
mod frame;
pub mod judge_step;
pub use frame::SubmitFrame;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BatchOutcome {
    Writes { branch: Branch, writes: Vec<Write>, saturating_adds: Vec<SaturatingAddResult>, row_deadlines: Vec<RowDeadlineEdited> },
    Refused(Refusal),
}

#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedBatch {
    predecessor: Head,
    position: Version,
    time: Timestamp,
    observed: Timestamp,
    principal: Digest,
    retry_key: Vec<u8>,
    fingerprint: Digest,
    outcome: BatchOutcome,
}

impl PreparedBatch {
    /// Binds the decided batch to its reserved log position without changing the cut its guards observed.
    pub(crate) fn at_log_position(mut self, position: Version) -> Option<Self> {
        if position < self.position { return None; }
        self.predecessor.cut.through = Version(position.0 - 1);
        self.position = position;
        if let BatchOutcome::Writes { row_deadlines, .. } = &mut self.outcome {
            for edit in row_deadlines {
                if let Some(armed) = &mut edit.armed {
                    armed.event_id = deadline_event(&self.fingerprint, self.time, position, edit.mutation_ordinal);
                }
            }
        }
        Some(self)
    }

    pub fn predecessor(&self) -> Head {
        self.predecessor
    }
    pub fn position(&self) -> Version {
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
) -> Result<Option<Version>, Refusal> {
    match guard {
        Guard::Absent(key) => Ok(view.value(key)?.map(|_| head.cut.through)),
        Guard::Unchanged {
            table,
            range,
            since,
        } => {
            let since = Version(*since);
            let predecessor = head.cut.through;
            if let Err(predecessor) = judge_step::check_unchanged_basis(predecessor.0, since.0) {
                return Err(Refusal::BasisAfterPredecessor {
                    guard: index,
                    predecessor: Version(predecessor),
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
    let previous = counter_value(current, mutation)?;
    Ok(bounded_add::checked(previous, spec.delta, spec.min, spec.max).map(|next| Write {
        key: spec.key.clone(),
        value: Some(Value::Counter(next)),
    }))
}

fn counter_value(current: Option<&Value>, mutation: usize) -> Result<i64, Refusal> {
    match current {
        Some(Value::Counter(current)) => Ok(*current),
        None => Ok(0),
        Some(Value::Bytes(_)) => Err(Refusal::CounterType { mutation }),
    }
}

fn effective_delta(current: i64, requested: i64, min: i64, max: i64) -> i64 {
    let current = i128::from(current);
    let requested = i128::from(requested);
    let delta = if requested > 0 {
        requested.min((i128::from(max) - current).max(0))
    } else {
        requested.max((i128::from(min) - current).min(0))
    };
    delta as i64
}

fn byte_write(key: &Key, value: &Bytes, current: Option<&Value>, mutation: usize) -> Result<Write, Refusal> {
    if matches!(current, Some(Value::Counter(_))) {
        return Err(Refusal::CounterType { mutation });
    }
    Ok(Write { key: key.clone(), value: Some(Value::Bytes(value.clone())) })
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
    let mut checks = Vec::with_capacity(submit.guards.len());
    for (index, guard) in submit.guards.iter().enumerate() {
        match guard_conflict(view, head, guard, index) {
            Ok(None) => checks.push(judge_step::GuardCheck::Passed),
            Ok(Some(at)) => checks.push(judge_step::GuardCheck::Conflict { at: at.0 }),
            Err(Refusal::BasisAfterPredecessor { predecessor, .. }) => {
                checks.push(judge_step::GuardCheck::BasisAfterPredecessor {
                    predecessor: predecessor.0,
                });
                break;
            }
            Err(Refusal::BasisRetired { floor, .. }) => {
                checks.push(judge_step::GuardCheck::BasisRetired { floor: floor.0 });
                break;
            }
            Err(Refusal::EvidenceUnavailable) => {
                checks.push(judge_step::GuardCheck::EvidenceUnavailable);
                break;
            }
            Err(other) => return Err(other),
        }
    }
    judge_step::fold_guards(&checks).map_err(|refusal| match refusal {
        judge_step::GuardRefusal::BasisAfterPredecessor { guard, predecessor } => {
            Refusal::BasisAfterPredecessor {
                guard,
                predecessor: Version(predecessor),
            }
        }
        judge_step::GuardRefusal::BasisRetired { guard, floor } => Refusal::BasisRetired {
            guard,
            floor: Version(floor),
        },
        judge_step::GuardRefusal::EvidenceUnavailable => Refusal::EvidenceUnavailable,
        judge_step::GuardRefusal::AssertFailed { guard } => Refusal::AssertFailed { guard },
    })?;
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

pub(crate) fn deadline_event(fingerprint: &Digest, time: Timestamp, position: Version, ordinal: u32) -> uuid::Uuid {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.adapter.v1/row-deadline\0");
    digest.update(fingerprint);
    digest.update(time.0.to_be_bytes());
    digest.update(position.0.to_be_bytes());
    digest.update(ordinal.to_be_bytes());
    let bytes: Digest = digest.finalize().into();
    uuid::Builder::from_custom_bytes(bytes[..16].try_into().expect("a SHA-256 digest has sixteen bytes")).into_uuid()
}

pub(crate) fn row_deadline_receipt(
    edit: &RowDeadlineEdit, ordinal: usize, fingerprint: &Digest, time: Timestamp, position: Version,
) -> Result<RowDeadlineEdited, Refusal> {
    use rtdb_log::deadline::{row::{Armed, Edit, valid_time}, valid_role};
    let invalid = || Refusal::RowDeadline { mutation: ordinal };
    if !valid_role(&edit.address.role) || edit.address.key.bytes.len() > 4096 { return Err(invalid()); }
    let mutation_ordinal = u32::try_from(ordinal).map_err(|_| invalid())?;
    let armed = match edit.edit {
        Edit::Set { at_micros } | Edit::Move { at_micros, .. } if valid_time(at_micros) =>
            Some(Armed { at_micros, event_id: deadline_event(fingerprint, time, position, mutation_ordinal) }),
        Edit::Cancel { event_id } if !event_id.is_nil() => None,
        _ => return Err(invalid()),
    };
    if matches!(edit.edit, Edit::Move { event_id, .. } if event_id.is_nil()) { return Err(invalid()); }
    Ok(RowDeadlineEdited { mutation_ordinal, address: edit.address.clone(), armed })
}

struct BatchIdentity<'a> {
    fingerprint: &'a Digest,
    time: Timestamp,
    position: Version,
}

fn materialize(
    view: &impl Predecessor,
    branch: Branch,
    mut writes: Vec<Write>,
    ops: &[Op],
    identity: BatchIdentity<'_>,
) -> Result<BatchOutcome, Refusal> {
    let mut latest: BTreeMap<_, _> = writes
        .iter()
        .enumerate()
        .map(|(index, write)| (write.key.clone(), index))
        .collect();
    let mut saturating_adds = Vec::new();
    let mut row_deadlines = Vec::new();
    for (mutation, op) in ops.iter().enumerate() {
        let current = |key| match latest.get(key) {
            Some(&index) => Ok(writes[index].value.as_ref()),
            None => view.value(key),
        };
        let (write, crossing_write) = match op {
            Op::Put { key, value } => (Some(byte_write(key, value, current(key)?, mutation)?), None),
            Op::Delete(key) => (Some(Write { key: key.clone(), value: None }), None),
            Op::Add(spec) => (Some(counter(current(&spec.key)?, spec, mutation)?
                .ok_or(Refusal::CounterBound { mutation })?), None),
            Op::RowDeadline(edit) => {
                row_deadlines.push(row_deadline_receipt(edit, mutation, identity.fingerprint, identity.time, identity.position)?);
                (None, None)
            }
            Op::SaturatingAdd(spec) => {
                if spec.min > spec.max {
                    return Err(Refusal::CounterBound { mutation });
                }
                let before = counter_value(current(&spec.key)?, mutation)?;
                let eligible = match spec.if_predecessor_at_least {
                    Some(floor) => counter_value(view.value(&spec.key)?, mutation)? >= floor,
                    None => true,
                };
                let delta = if eligible {
                    effective_delta(before, spec.requested_delta, spec.min, spec.max)
                } else {
                    0
                };
                let after = before + delta;
                let crossing = spec.crossing.as_ref().filter(|crossing| before < crossing.at && after >= crossing.at);
                let crossing_write = crossing.map(|crossing| {
                    if crossing.put == spec.key {
                        return Err(Refusal::CounterType { mutation });
                    }
                    byte_write(&crossing.put, &crossing.value, current(&crossing.put)?, mutation)
                }).transpose()?;
                saturating_adds.push(SaturatingAddResult {
                    mutation_ordinal: u32::try_from(mutation).map_err(|_| Refusal::EvidenceUnavailable)?,
                    effective_delta: delta,
                    crossed: crossing.is_some(),
                });
                let write = (delta != 0).then(|| Write { key: spec.key.clone(), value: Some(Value::Counter(after)) });
                (write, crossing_write)
            }
        };
        for write in write.into_iter().chain(crossing_write) {
            latest.insert(write.key.clone(), writes.len());
            writes.push(write);
        }
    }
    for edit in row_deadlines.iter().filter(|edit| edit.armed.is_some()) {
        let key = &edit.address.key;
        let present = match latest.get(key) {
            Some(&index) => writes[index].value.is_some(),
            None => view.value(key)?.is_some(),
        };
        if !present { return Err(Refusal::RowDeadline { mutation: edit.mutation_ordinal as usize }); }
    }
    Ok(BatchOutcome::Writes { branch, writes, saturating_adds, row_deadlines })
}

pub(crate) fn fingerprint(submit: &Submit) -> Result<Digest, Refusal> {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.data.v1/submit\0");
    encoding::encode_into(&mut digest, submit).map_err(|_| Refusal::EvidenceUnavailable)?;
    Ok(digest.finalize().into())
}

/// Passive judge for one `Submit` at one ordered predecessor (Pass A §2).
///
/// Order: assign witnessed history time through `rtdb_tx::time::assign`, test
/// `submit.within`, then test guards, bounds and alternative selection. Holds
/// no state across calls.
#[derive(Clone, Copy, Debug, Default)]
pub struct SubmitJudge;

impl SubmitJudge {
    /// Judge one submission against `view` using a keeper-witnessed sample.
    pub fn judge(
        view: &impl Predecessor,
        principal: Digest,
        submit: &Submit,
        witnessed: &rtdb_log::Witnessed,
    ) -> Result<Resolution, Refusal> {
        let observed = witnessed.upper();
        Self::judge_at(view, principal, submit, observed, |previous| {
            let previous = previous
                .map(|micros| SystemTime::from_persisted(Timestamp(micros)))
                .transpose()
                .map_err(|_| Refusal::ClockExhausted)?;
            time::assign(previous, witnessed)
                .map(SystemTime::into_persisted)
                .map_err(|_| Refusal::ClockExhausted)
        })
    }

    /// Judge one submission against `view`, taking the assigned witnessed time from `assign_time`.
    pub fn judge_at(
        view: &impl Predecessor,
        principal: Digest,
        submit: &Submit,
        observed: Timestamp,
        assign_time: impl FnOnce(Option<i64>) -> Result<Timestamp, Refusal>,
    ) -> Result<Resolution, Refusal> {
        let head = view.head();
        if submit.database_id != head.cut.database_id.0 {
            return Err(Refusal::HistoryRegressed { head });
        }
        if !(16..=64).contains(&submit.retry_key.len()) {
            return Err(Refusal::InvalidKey);
        }
        let receipt_state = match view.receipt(&principal, &submit.retry_key)? {
            None => judge_step::ReceiptState::Absent,
            Some(RetainedReceipt::Redacted { position }) => {
                judge_step::ReceiptState::Redacted { position: position.0 }
            }
            Some(RetainedReceipt::Expired) => judge_step::ReceiptState::Expired,
            Some(RetainedReceipt::Comparable {
                fingerprint: original,
                recorded,
            }) => judge_step::ReceiptState::Comparable {
                fingerprint_matches: original == fingerprint(submit)?,
                recorded,
            },
        };
        match judge_step::decide_receipt(receipt_state) {
            judge_step::ReceiptStep::Proceed => {}
            judge_step::ReceiptStep::Replay(recorded) => return Ok(Resolution::Replay(recorded)),
            judge_step::ReceiptStep::RetryUnverifiable { position } => {
                return Err(Refusal::RetryUnverifiable {
                    position: Version(position),
                });
            }
            judge_step::ReceiptStep::KeyExpired => return Err(Refusal::KeyExpired),
            judge_step::ReceiptStep::KeyConflict => return Err(Refusal::KeyConflict),
        }
        let position = judge_step::next_position(head.cut.through.0, head.time.map(|time| time.0))
            .map(Version)
            .ok_or(Refusal::EvidenceUnavailable)?;
        let previous = head.time.map(|time| time.0);
        let time = assign_time(previous)?;
        let fingerprint = fingerprint(submit)?;
        if let judge_step::WindowDecision::Outside(side) = judge_step::judge_within(
            submit
                .within
                .map(crate::adapter_request::HistoryWindow::bounds),
            time.0,
        ) {
            return Ok(Resolution::Append(PreparedBatch {
                predecessor: head,
                position,
                time,
                observed,
                principal,
                retry_key: submit.retry_key.clone(),
                fingerprint,
                outcome: BatchOutcome::Refused(Refusal::OutsideWindow(side.into())),
            }));
        }
        let (branch, writes, ops) = selected(view, head, submit)?;
        if writes.is_empty() && ops.is_empty() {
            return Ok(Resolution::Validated { head, branch });
        }
        let outcome = materialize(
            view,
            branch,
            writes,
            ops,
            BatchIdentity {
                fingerprint: &fingerprint,
                time,
                position,
            },
        )?;
        Ok(Resolution::Append(PreparedBatch {
            predecessor: head,
            position,
            time,
            observed,
            principal,
            retry_key: submit.retry_key.clone(),
            fingerprint,
            outcome,
        }))
    }
}

#[cfg(test)]
mod tests;

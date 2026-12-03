//! Resolves adapter submissions against one authenticated journal predecessor.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rtdb_types::kernel::{Cut, Digest, Pos};
use rtdb_types::{TableRef, Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::{
    system_time::{self, TimeRefusal, TimeReq},
    transact::encoding,
};

mod bounded_add;
mod frame;
pub use frame::SubmitFrame;

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Key {
    pub table: TableRef,
    pub bytes: Bytes,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ByteRange {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
}

impl ByteRange {
    pub fn new(start: Vec<u8>, end: Option<Vec<u8>>) -> Option<Self> {
        end.as_ref()
            .is_none_or(|end| &start < end)
            .then_some(Self { start, end })
    }

    pub fn bounds(&self) -> (&[u8], Option<&[u8]>) {
        (&self.start, self.end.as_deref())
    }

    fn includes(&self, key: &[u8]) -> bool {
        self.start.as_slice() <= key && self.end.as_deref().is_none_or(|end| key < end)
    }

    fn overlaps(&self, other: &Self) -> bool {
        self.end.as_ref().is_none_or(|end| &other.start < end)
            && other.end.as_ref().is_none_or(|end| &self.start < end)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Guard {
    Unchanged {
        table: TableRef,
        range: ByteRange,
        since: u64,
    },
    Absent(Key),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BoundedAdd {
    pub key: Key,
    pub delta: i64,
    pub min: i64,
    pub max: i64,
}

impl BoundedAdd {
    fn checked(&self, previous: i64) -> Option<i64> {
        bounded_add::checked(previous, self.delta, self.min, self.max)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BoundedAddGroup(Vec<BoundedAdd>);

impl BoundedAddGroup {
    pub fn new(adds: Vec<BoundedAdd>) -> Option<Self> {
        let keys = adds.iter().map(|add| &add.key).collect::<BTreeSet<_>>();
        (!adds.is_empty() && keys.len() == adds.len()).then_some(Self(adds))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Op {
    Put { key: Key, value: Bytes },
    Delete(Key),
    Add(BoundedAdd),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct AssertionGroup(Vec<Guard>);

impl AssertionGroup {
    pub fn new(guards: Vec<Guard>) -> Option<Self> {
        (!guards.is_empty()).then_some(Self(guards))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Condition {
    Assert(Guard),
    Add(BoundedAdd),
    AddGroup(BoundedAddGroup),
    AssertAll(AssertionGroup),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Alternative {
    pub condition: Condition,
    pub on_false: Vec<Op>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Submit {
    pub incarnation: [u8; 32],
    pub retry_key: Vec<u8>,
    pub requested: Timestamp,
    pub guards: Vec<Guard>,
    pub ops: Vec<Op>,
    pub alternative: Option<Alternative>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Head {
    pub cut: Cut,
    pub time: Option<Timestamp>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Branch {
    Primary,
    Alternative,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    NotAfterPredecessor { predecessor: Timestamp },
    LeadsTooFar,
    ClockExhausted,
    BasisRetired { guard: usize, floor: Pos },
    BasisAfterPredecessor { guard: usize, predecessor: Pos },
    AssertFailed { guard: usize },
    CounterBound { mutation: usize },
    CounterType { mutation: usize },
    RetryUnverifiable { position: Pos },
    KeyConflict,
    KeyExpired,
    InvalidKey,
    HistoryRegressed { head: Head },
    EvidenceUnavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Recorded {
    Applied {
        head: Head,
        branch: Branch,
        batch_digest: Digest,
    },
    Refused {
        head: Head,
        cause: Refusal,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetainedReceipt {
    Comparable {
        fingerprint: Digest,
        recorded: Recorded,
    },
    Redacted {
        position: Pos,
    },
    Expired,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Value {
    Bytes(Bytes),
    Counter(i64),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Touch {
    Key(Vec<u8>),
    Erase(ByteRange),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Change {
    pub at: Pos,
    pub touch: Touch,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChangeError {
    Retired { floor: Pos },
    Unavailable,
}

/// The immutable authorized view of one confirmed predecessor.
/// `changes` certifies complete coverage of `(after, head]` for the table or returns an error.
/// The result includes every selected erase scope, including scopes that retired matching keys.
/// The receipt view applies retention at the last assigned batch time of this predecessor.
pub trait Predecessor {
    fn head(&self) -> Head;
    fn receipt(&self, principal: &Digest, key: &[u8]) -> Result<Option<RetainedReceipt>, Refusal>;
    fn changes(&self, table: &TableRef, after: Pos) -> Result<&[Change], ChangeError>;
    fn value(&self, key: &Key) -> Result<Option<&Value>, Refusal>;
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Write {
    pub key: Key,
    pub value: Option<Value>,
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
    Ok(spec.checked(previous).map(|next| Write {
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
            conditional_assertions(view, head, &group.0, submit.guards.len())?
        }
        Condition::Add(spec) => conditional_adds(view, std::slice::from_ref(spec))?,
        Condition::AddGroup(group) => conditional_adds(view, &group.0)?,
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

fn fingerprint(submit: &Submit) -> Result<Digest, Refusal> {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.adapter.v1/submit\0");
    encoding::encode_into(&mut digest, submit).map_err(|_| Refusal::EvidenceUnavailable)?;
    Ok(digest.finalize().into())
}

/// Resolve without applying state or sampling a clock.
/// The journal driver must confirm the same predecessor before appending, and publish an applied receipt only after read-back and application.
/// A validation answers at this head and leaves its retry key available for revalidation.
pub fn resolve(
    view: &impl Predecessor,
    principal: Digest,
    submit: &Submit,
    observed: Timestamp,
    lead_micros: u64,
) -> Result<Resolution, Refusal> {
    let head = view.head();
    if submit.incarnation != head.cut.incarnation.0 {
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

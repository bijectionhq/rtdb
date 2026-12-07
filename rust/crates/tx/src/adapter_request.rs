use std::collections::BTreeSet;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use {rtdb_value::{id::TableRef, timestamp::Timestamp, coord::Version}, rtdb_budget::kernel::{Cut, Digest, DatabaseId}};

/// The cell an adapter row holds its bytes in.
pub const VALUE_CELL: &str = "v";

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
    pub cut: rtdb_value::coord::TimedCut,
    /// The head register's version this writer's seat stands at: the version the successor's seal expects.
    pub version: u64,
    /// The departing writer's key, the `writer` of the `Hot` head the successor's seal replaces.
    pub last_writer: [u8; 32],
}

/// The writer evidence requested with an adapter submission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubmitSeal {
    ReceiptOnly,
    Exact,
}

/// The applied cut and adapter outcome from a submission.
pub struct AdapterReceipt {
    pub basis: rtdb_value::coord::Cut,
    pub system_time: Timestamp,
    pub adapter: Option<Evidence>,
}

/// The writer an adapter exchange binds to at admission: the log it appends to and its writer epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterWriter {
    pub db_log: DatabaseId,
    pub epoch: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Key {
    pub table: TableRef,
    pub bytes: Bytes,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RawByteRange")]
pub struct ByteRange {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
}

#[derive(Deserialize)]
struct RawByteRange {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
}

impl TryFrom<RawByteRange> for ByteRange {
    type Error = &'static str;

    fn try_from(raw: RawByteRange) -> Result<Self, Self::Error> {
        Self::new(raw.start, raw.end).ok_or("An adapter byte range must be non-empty")
    }
}

impl ByteRange {
    /// Every key of a table: the scope an erase or restore whose keys the view cannot name stands for.
    pub fn all() -> Self {
        Self { start: Vec::new(), end: None }
    }

    pub fn new(start: Vec<u8>, end: Option<Vec<u8>>) -> Option<Self> {
        end.as_ref()
            .is_none_or(|end| &start < end)
            .then_some(Self { start, end })
    }

    pub fn bounds(&self) -> (&[u8], Option<&[u8]>) {
        (&self.start, self.end.as_deref())
    }

    pub fn includes(&self, key: &[u8]) -> bool {
        self.start.as_slice() <= key && self.end.as_deref().is_none_or(|end| key < end)
    }

    pub fn overlaps(&self, other: &Self) -> bool {
        self.end.as_ref().is_none_or(|end| &other.start < end)
            && other.end.as_ref().is_none_or(|end| &self.start < end)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Guard {
    Unchanged {
        table: TableRef,
        range: ByteRange,
        since: u64,
    },
    Absent(Key),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BoundedAdd {
    pub key: Key,
    pub delta: i64,
    pub min: i64,
    pub max: i64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SaturatingBoundedAdd {
    pub key: Key,
    pub requested_delta: i64,
    pub min: i64,
    pub max: i64,
    pub if_predecessor_at_least: Option<i64>,
    pub crossing: Option<CounterCrossing>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CounterCrossing {
    pub at: i64,
    pub put: Key,
    pub value: Bytes,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SaturatingAddResult {
    pub mutation_ordinal: u32,
    pub effective_delta: i64,
    pub crossed: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RowDeadlineAddress {
    pub key: Key,
    pub role: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RowDeadlineEdit {
    pub address: RowDeadlineAddress,
    pub edit: rtdb_log::deadline::row::Edit,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RowDeadlineEdited {
    pub mutation_ordinal: u32,
    pub address: RowDeadlineAddress,
    pub armed: Option<rtdb_log::deadline::row::Armed>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Vec<BoundedAdd>")]
pub struct BoundedAddGroup(Vec<BoundedAdd>);

impl TryFrom<Vec<BoundedAdd>> for BoundedAddGroup {
    type Error = &'static str;

    fn try_from(adds: Vec<BoundedAdd>) -> Result<Self, Self::Error> {
        Self::new(adds).ok_or("An adapter counter group names distinct keys")
    }
}

impl BoundedAddGroup {
    pub fn adds(&self) -> &[BoundedAdd] { &self.0 }

    pub fn new(adds: Vec<BoundedAdd>) -> Option<Self> {
        let keys = adds.iter().map(|add| &add.key).collect::<BTreeSet<_>>();
        (!adds.is_empty() && keys.len() == adds.len()).then_some(Self(adds))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Op {
    Put { key: Key, value: Bytes },
    Delete(Key),
    Add(BoundedAdd),
    SaturatingAdd(SaturatingBoundedAdd),
    RowDeadline(RowDeadlineEdit),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Vec<Guard>")]
pub struct AssertionGroup(Vec<Guard>);

impl TryFrom<Vec<Guard>> for AssertionGroup {
    type Error = &'static str;

    fn try_from(guards: Vec<Guard>) -> Result<Self, Self::Error> {
        Self::new(guards).ok_or("An adapter assertion group is non-empty")
    }
}

impl AssertionGroup {
    pub fn guards(&self) -> &[Guard] {
        &self.0
    }

    pub fn new(guards: Vec<Guard>) -> Option<Self> {
        (!guards.is_empty()).then_some(Self(guards))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Condition {
    Assert(Guard),
    Add(BoundedAdd),
    AddGroup(BoundedAddGroup),
    AssertAll(AssertionGroup),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Alternative {
    pub condition: Condition,
    pub on_false: Vec<Op>,
}

/// The per-submit byte, mutation and guard limits owned by the write path.
/// The history window is not counted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SubmitEnvelope {
    pub max_guards: u32,
    pub max_mutations: u32,
    pub max_bytes: u32,
    pub max_bytes_per_operation: u32,
}

const MAX_SUBMIT_RECORDS: u32 = logkeeper_contract::MAX_APPEND_RECORDS as u32;
const MAX_SUBMIT_BYTES: u32 = 4 * 1024 * 1024;

pub const SUBMIT_ENVELOPE: SubmitEnvelope = SubmitEnvelope {
    max_guards: MAX_SUBMIT_RECORDS / 2,
    max_mutations: MAX_SUBMIT_RECORDS - MAX_SUBMIT_RECORDS / 2,
    max_bytes: MAX_SUBMIT_BYTES,
    max_bytes_per_operation: MAX_SUBMIT_BYTES / 2,
};

/// Which side of a [`HistoryWindow`] an assigned history time fell outside.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum WindowSide {
    Early,
    Late,
}

impl From<crate::adapter::judge_step::WindowViolation> for WindowSide {
    fn from(side: crate::adapter::judge_step::WindowViolation) -> Self {
        match side {
            crate::adapter::judge_step::WindowViolation::Early => Self::Early,
            crate::adapter::judge_step::WindowViolation::Late => Self::Late,
        }
    }
}

/// One non-empty witnessed history-time window `[not_before, before)`.
///
/// `Between` is constructible only with `not_before < before`, so an empty,
/// inverted or absent-bounds window cannot be built.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RawHistoryWindow")]
pub enum HistoryWindow {
    NotBefore(Timestamp),
    Before(Timestamp),
    Between { not_before: Timestamp, before: Timestamp },
}

#[derive(Deserialize)]
enum RawHistoryWindow {
    NotBefore(Timestamp),
    Before(Timestamp),
    Between { not_before: Timestamp, before: Timestamp },
}

impl TryFrom<RawHistoryWindow> for HistoryWindow {
    type Error = &'static str;

    fn try_from(raw: RawHistoryWindow) -> Result<Self, Self::Error> {
        match raw {
            RawHistoryWindow::NotBefore(t) => Ok(Self::NotBefore(t)),
            RawHistoryWindow::Before(t) => Ok(Self::Before(t)),
            RawHistoryWindow::Between { not_before, before } => {
                Self::between(not_before, before).ok_or("HistoryWindow requires not_before < before")
            }
        }
    }
}

impl HistoryWindow {
    pub(crate) fn bounds(self) -> crate::adapter::judge_step::WindowBounds {
        match self {
            Self::NotBefore(not_before) => {
                crate::adapter::judge_step::WindowBounds::NotBefore(not_before.0)
            }
            Self::Before(before) => crate::adapter::judge_step::WindowBounds::Before(before.0),
            Self::Between { not_before, before } => {
                crate::adapter::judge_step::WindowBounds::Between {
                    not_before: not_before.0,
                    before: before.0,
                }
            }
        }
    }

    pub fn between(not_before: Timestamp, before: Timestamp) -> Option<Self> {
        crate::adapter::judge_step::valid_between(not_before.0, before.0)
            .then_some(Self::Between { not_before, before })
    }

    pub fn from_bounds(not_before: Option<Timestamp>, before: Option<Timestamp>) -> Result<Option<Self>, &'static str> {
        match (not_before, before) {
            (None, None) => Ok(None),
            (Some(not_before), None) => Ok(Some(Self::NotBefore(not_before))),
            (None, Some(before)) => Ok(Some(Self::Before(before))),
            (Some(not_before), Some(before)) => Self::between(not_before, before)
                .map(Some)
                .ok_or("HistoryWindow requires not_before < before"),
        }
    }

    pub fn judge(self, assigned: Timestamp) -> Result<(), WindowSide> {
        crate::adapter::judge_step::judge_window(self.bounds(), assigned.0)
            .map_err(WindowSide::from)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Submit {
    pub database_id: [u8; 32],
    pub retry_key: Vec<u8>,
    pub guards: Vec<Guard>,
    pub ops: Vec<Op>,
    pub alternative: Option<Alternative>,
    pub within: Option<HistoryWindow>,
}

impl Submit {
    /// Every key a resolution may read the value of: its absent guards, counters and mutations, in either branch.
    pub fn keys(&self) -> impl Iterator<Item = &Key> {
        fn guard_key(guard: &Guard) -> Option<&Key> {
            match guard {
                Guard::Absent(key) => Some(key),
                Guard::Unchanged { .. } => None,
            }
        }
        fn op_keys(op: &Op) -> impl Iterator<Item = &Key> {
            let (key, crossing) = match op {
                Op::Put { key, .. } | Op::Delete(key) => (key, None),
                Op::RowDeadline(edit) => (&edit.address.key, None),
                Op::Add(add) => (&add.key, None),
                Op::SaturatingAdd(add) => (&add.key, add.crossing.as_ref().map(|crossing| &crossing.put)),
            };
            std::iter::once(key).chain(crossing)
        }
        let condition: Vec<&Key> = match self.alternative.as_ref().map(|alternative| &alternative.condition) {
            Some(Condition::Assert(guard)) => guard_key(guard).into_iter().collect(),
            Some(Condition::AssertAll(group)) => group.0.iter().filter_map(guard_key).collect(),
            Some(Condition::Add(add)) => vec![&add.key],
            Some(Condition::AddGroup(group)) => group.0.iter().map(|add| &add.key).collect(),
            None => Vec::new(),
        };
        self.guards.iter().filter_map(guard_key)
            .chain(condition)
            .chain(self.ops.iter().flat_map(op_keys))
            .chain(self.alternative.iter().flat_map(|alternative| alternative.on_false.iter().flat_map(op_keys)))
    }

    /// Every `(table, since)` an unchanged guard reads the changes of, in either branch.
    pub fn unchanged(&self) -> impl Iterator<Item = (&TableRef, Version)> {
        let conditional: &[Guard] = match self.alternative.as_ref().map(|alternative| &alternative.condition) {
            Some(Condition::Assert(guard)) => std::slice::from_ref(guard),
            Some(Condition::AssertAll(group)) => &group.0,
            _ => &[],
        };
        self.guards.iter().chain(conditional).filter_map(|guard| match guard {
            Guard::Unchanged { table, since, .. } => Some((table, Version(*since))),
            Guard::Absent(_) => None,
        })
    }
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

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Refusal {
    OutsideWindow(WindowSide),
    NotAfterPredecessor { predecessor: Timestamp },
    LeadsTooFar,
    ClockExhausted,
    BasisRetired { guard: usize, floor: Version },
    BasisAfterPredecessor { guard: usize, predecessor: Version },
    AssertFailed { guard: usize },
    CounterBound { mutation: usize },
    CounterType { mutation: usize },
    RowDeadline { mutation: usize },
    RetryUnverifiable { position: Version },
    KeyConflict,
    KeyExpired,
    InvalidKey,
    #[serde(skip)]
    HistoryRegressed { head: Head },
    EvidenceUnavailable,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Recorded {
    Applied {
        head: Head,
        branch: Branch,
        batch_digest: Digest,
        saturating_adds: Vec<SaturatingAddResult>,
        row_deadlines: Vec<RowDeadlineEdited>,
    },
    Refused {
        head: Head,
        cause: Refusal,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RetainedReceipt {
    Comparable {
        fingerprint: Digest,
        recorded: Recorded,
    },
    Redacted {
        position: Version,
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
    pub at: Version,
    pub touch: Touch,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChangeError {
    Retired { floor: Version },
    Unavailable,
}

/// The immutable authorized view of one confirmed predecessor.
/// `changes` certifies complete coverage of `(after, head]` for the table or returns an error.
/// The result includes every selected erase scope, including scopes that retired matching keys.
/// The receipt view applies retention at the last assigned batch time of this predecessor.
pub trait Predecessor {
    fn head(&self) -> Head;
    fn receipt(&self, principal: &Digest, key: &[u8]) -> Result<Option<RetainedReceipt>, Refusal>;
    fn changes(&self, table: &TableRef, after: Version) -> Result<&[Change], ChangeError>;
    fn value(&self, key: &Key) -> Result<Option<&Value>, Refusal>;
}

/// What a transaction receipt says of an adapter submission beyond its cut.
/// An applied batch carries its branch, the SHA-256 of its submit frame and its saturating add results.
/// A validation and an unrecorded refusal answer at the head and are never stored.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Evidence {
    Applied { branch: Branch, batch_digest: Digest, saturating_adds: Vec<SaturatingAddResult>, row_deadlines: Vec<RowDeadlineEdited> },
    Refused(Refusal),
    #[serde(skip)]
    Validated { head: Head, branch: Branch },
    #[serde(skip)]
    Unrecorded(Refusal),
}

impl Evidence {
    /// The recorded outcome of a batch applied at `head`; `None` for an answer that recorded nothing.
    pub fn recorded(&self, head: Head) -> Option<Recorded> {
        match self {
            Self::Applied { branch, batch_digest, saturating_adds, row_deadlines } => Some(Recorded::Applied {
                head, branch: *branch, batch_digest: *batch_digest, saturating_adds: saturating_adds.clone(),
                row_deadlines: row_deadlines.clone(),
            }),
            Self::Refused(cause) => Some(Recorded::Refused { head, cause: *cause }),
            Self::Validated { .. } | Self::Unrecorded(_) => None,
        }
    }
}

/// The principal a submission's receipt is scoped to, from the authenticated user id.
pub fn principal_digest(user_id: &str) -> Digest {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.adapter.v1.principal\0");
    digest.update(user_id.as_bytes());
    digest.finalize().into()
}

/// The transaction key a submission's receipt is recorded under: `H(principal ‖ retry_key)`, as the adapter erase scopes its own.
pub fn receipt_key(principal: &Digest, retry_key: &[u8]) -> Vec<u8> {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.adapter.v1.submit\0");
    digest.update(principal);
    digest.update(b"\0");
    digest.update(retry_key);
    digest.finalize().to_vec()
}

/// The digest an applied receipt names its batch by: SHA-256 of the submit frame its record carries.
pub fn batch_digest(frame: &[u8]) -> Digest {
    Sha256::digest(frame).into()
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Write {
    pub key: Key,
    pub value: Option<Value>,
}

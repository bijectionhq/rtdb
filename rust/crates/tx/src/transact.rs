use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
pub use rtdb_index::fold_meta::{
    BranchTable, CountRange, CustodyGroupId, CustodyOccurrence, CustodyPayload, CustodyRelease, CustodyReservation,
    CustodyResponseAdmission, CustodyPlacementId, CustodyTarget, DerivedCustodyReservation, GroupedCount, HoldRequest,
    IndexDefinition, PlacedOccurrence, PublicationRow, ReservationRequest, Visibility, RankedIndexDeclaration,
    RankedIndexDefinition, RankedIndexKind, ScopedHoldCommand, SourceBinding, SourceCursor,
};
pub use rtdb_index::store::{KeyRange, StoreBound, StoreWrite};
use rtdb_index::store::{
    DeriveWorkBudget, MAX_ORDERED_DERIVE_WORK, STORE_DERIVATION_WORK_BOUND as INDEX_DERIVATION_WORK_BOUND,
    StoreStamp, StoreWriterClaim, StoreWriterFence, StoreWriterHandoff, VALUE_COLUMN, check_bounds,
    check_denial_derives, check_derives, check_placeholders, claim_refused, decode_bound_value,
    closure_fence::{is_contribution_key, owns_address_key}, resolve_derives_capturing, resolve_derives_with_maintenance,
    stamp_writes, store_table,
};
use rtdb_types::{
    Anomaly, AnomalyCategory, EntityId, Interval, LogicalType, Result, StructFields, TableRef,
    TimeUnit, TimedLogCutoff, Timestamp, Value,
    rtdb_v1::{Basis, Claim, ClaimEvidence, ClaimRegion, ClaimVerifier, LabelScope, NativeCheckpointCustody, NativeCustodyFence,
        NativeDependentCustodyOrder, NativeDependentCustodyScope, WRITTEN_BASIS_COLUMN},
};
pub use rtdb_types::rtdb_v1::{ValidTime, ValidTimeBound};
use serde::{Deserialize, Serialize, Serializer};
use sha2::{Digest, Sha256};

mod adapter_resolve;
pub use adapter_resolve::{ADAPTER_CLOCK_REFUSED, ADAPTER_RECEIPT_RETENTION, adapter_receipt_retention, COUNTER_CELL as ADAPTER_COUNTER_CELL, VALUE_CELL as ADAPTER_VALUE_CELL};
mod address_close;
mod candidate;
pub use candidate::{BRANCHES_RETIRED, branches_retired};
mod codec;
use codec::record_receipt;
#[cfg(test)]
use codec::{APPOINTMENT_RECORD_VERSION, MANAGED_APPOINTMENT_RECORD_VERSION, RECORD_VERSION, TIMED_STORE_RECORD_VERSION};
mod custody_prepare;
mod custody_release;
mod decide;
pub mod encoding;
mod erase_apply;
mod funding;
pub mod db_writer;
pub use db_writer::{CUSTODY_BINDING_COLUMN, CUSTODY_GROUP_COLUMN, CUSTODY_PAYLOAD_COLUMN, Cut, Effect, FoldMeta, FoldMetaEffect, HeadState, ReadKey, ReadSet, receipts_table};
mod pipeline;
mod publication;
mod readmission_epochs;
pub use readmission_epochs::{ReadmissionEpochPart, ReadmissionEpochSeed, ReadmissionEpochSeeds};
mod receipts;
use receipts::{StoredReceipt, conflicting_key, replay, unknown_receipt, validate_key};
pub use receipts::{InstalledReceipt, Lookup, read_until};
mod state;
pub use state::{Applied, LATE_DURABILITY, PreparedAppend, Resolved, TransactState};
mod store_apply;
mod store_bound_group;
mod store_clock;
pub use store_clock::sample_store_clock;
mod store_resolve;
mod store_writer;
mod source;
pub mod system_tables;
pub mod workload;
use workload::Family as WorkloadFamily;

pub use address_close::{ClosureRoute, EpochCloseRetirementRequest, EpochPredecessorRoster, EpochRetirementProfile, FactCloseFollowup, FactClosePolicy, FactCloseRetirementRequest, LogicalFactId, NativeClosureCoverage, OriginalClosureRequest, OriginalEpochClose, OriginalFactClose, OriginalNativeReadiness, StoreAddressClose, StoreClose, StoreFactClose};
pub use custody_prepare::prepare_custody;
pub use custody_release::{CUSTODY_RELEASE_NAMESPACE, CustodyWriterFence, TrustedCustodyAdmission, TrustedCustodyCommand, TrustedCustodyRelease};
pub use pipeline::{Decision, Frame, Terminal, TransactPipeline, TxKey};
pub use funding::{DECISION_CLOCK_OFFER, FundedReceipt, FundingCommand, FundingInput, funding_invalid, funding_kernel_unavailable, funding_unsupported};
pub use funding::appointment::{AppointmentCommand, FUNDED_APPOINTMENT, appointment_invalid, appointment_unavailable};
use funding::{FundingDecision, resolve_funding};
use funding::appointment::{AppointmentDecision, check_appointment_effects, resolve_appointment};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Window {
    pub not_before: Option<Timestamp>,
    pub before: Option<Timestamp>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Transact {
    pub key: Vec<u8>,
    #[serde(serialize_with = "serialize_features")]
    pub require: Vec<String>,
    pub window: Window,
    pub guards: Vec<Guard>,
    pub ops: Vec<Op>,
    pub otherwise: Vec<Op>,
    #[serde(default)]
    pub requires: Vec<Guard>,
    #[serde(skip)]
    pub custody_request_digest: Option<[u8; 32]>,
    #[serde(skip)]
    pub request_memory: Option<Arc<rtdb_columnar::MemoryReservation>>,
}

const ADDRESS_CLOSE_CANONICAL: &[u8] = b"\xffrtdb.store.address-close.v4\0";
const FACT_CLOSE_CANONICAL: &[u8] = b"\xffrtdb.store.fact-close.v5\0";
const EPOCH_SEEDS_CANONICAL: &[u8] = b"\xffrtdb.store.readmission-epoch-seeds.v1\0";

impl Transact {
    /// The ordinary append payload of a single Store operation.
    pub fn store_append(&self) -> Option<&StoreAppend> {
        match self.ops.as_slice() {
            [Op::Store(append) | Op::StoreAddressCloses { append, .. } | Op::StoreCloses { append, .. }
                | Op::StoreReadmissionEpochs { append, .. }] => Some(append),
            _ => None,
        }
    }

    /// The principal and submission of a single adapter operation.
    pub fn adapter_submit(&self) -> Option<(&[u8; 32], &crate::adapter::Submit)> {
        match self.ops.as_slice() {
            [Op::Adapter { principal, submit }] => Some((principal, submit)),
            _ => None,
        }
    }

    /// The transaction an adapter submission by `principal` resolves as: its one operation, under its principal-scoped receipt key.
    pub fn adapter(principal: [u8; 32], submit: crate::adapter::Submit) -> Self {
        Self {
            key: crate::adapter::receipt_key(&principal, &submit.retry_key),
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            ops: vec![Op::Adapter { principal, submit }],
            otherwise: Vec::new(),
            requires: Vec::new(),
            custody_request_digest: None,
            request_memory: None,
        }
    }

    fn store_close_batch(&self) -> Option<address_close::CloseBatch<'_>> {
        match self.ops.as_slice() {
            [Op::StoreAddressCloses { closes, .. }] => Some(address_close::CloseBatch::Address(closes)),
            [Op::StoreCloses { closes, .. }] => Some(address_close::CloseBatch::WithFacts(closes)),
            _ => None,
        }
    }

    fn readmission_epoch_seeds(&self) -> Option<&ReadmissionEpochSeeds> {
        match self.ops.as_slice() {
            [Op::StoreReadmissionEpochs { seeds, .. }] => Some(seeds),
            _ => None,
        }
    }

    /// Whether the request only validates: no operations in either arm. It answers at
    /// the acquired basis and publishes no record. A store append is never one, even
    /// without writes: every outcome but `outside` is a receipt under its key
    /// ([`TransactState::resolve_store`]).
    pub fn validates_only(&self) -> bool {
        self.otherwise.is_empty() && self.ops.is_empty()
    }

    /// Whether this request, unfunded and under `workload` if any, decides a timed write: one
    /// whose caller reserves its terminal position with its own ([`Frame::timed`]).
    pub fn takes_terminal(&self, workload: Option<&workload::Admission>) -> bool {
        match workload {
            Some(admission) => admission.cutoff().is_some(),
            None => !self.validates_only() && self.window.before.is_some(),
        }
    }

    pub fn claims(&self) -> impl Iterator<Item = &Claim> {
        self.requires.iter().chain(&self.guards).filter_map(|guard| match guard {
            Guard::Unchanged(claim) => Some(claim),
            _ => None,
        })
    }

    pub fn logical_sha256(&self) -> Result<[u8; 32]> {
        Ok(Sha256::digest(self.canonical_request()?.as_bytes()).into())
    }

    pub fn canonical_request(&self) -> Result<CanonicalRequest> {
        let payload = encoding::encode(self)
            .map_err(|error| Anomaly::incorrect("rtdb/transaction-encoding", error.to_string()))?;
        Ok(CanonicalRequest(match self.store_close_batch() {
            Some(address_close::CloseBatch::Address(_)) => [ADDRESS_CLOSE_CANONICAL, payload.as_slice()].concat(),
            Some(address_close::CloseBatch::WithFacts(_)) => [FACT_CLOSE_CANONICAL, payload.as_slice()].concat(),
            None if self.readmission_epoch_seeds().is_some() => [EPOCH_SEEDS_CANONICAL, payload.as_slice()].concat(),
            None => payload,
        }))
    }

    /// Decode a request captured by an input log. The caller still resolves it
    /// at the writer's ordered prefix with the route's verified authority.
    pub fn decode_canonical_request(bytes: &[u8]) -> Result<Self> {
        let payload = strip_owned_store_domain(bytes);
        let request: Self = encoding::decode(payload).map_err(|error| {
            Anomaly::incorrect("rtdb/transaction-encoding", error.to_string())
        })?;
        validate_key(&request.key)?;
        if request.canonical_request()?.as_bytes() != bytes {
            return Err(Anomaly::incorrect("rtdb/transaction-encoding", "The logged transaction request is not canonical"));
        }
        Ok(request)
    }

    pub fn uses_custody(&self) -> bool { self.ops.iter().chain(&self.otherwise).any(Op::uses_custody) }

    pub fn uses_reviewed_custody(&self) -> bool {
        self.ops.iter().chain(&self.otherwise).any(Op::is_reviewed_custody)
    }

    /// The bytes the batch is admitted against `U` with: the length of its canonical encoding.
    pub fn admission_bytes(&self) -> Result<u64> {
        Ok(u64::try_from(self.canonical_request()?.as_bytes().len()).unwrap_or(u64::MAX))
    }

    /// The tables the request's ops write rows into: those whose level-0 backlog weighs on its admission.
    pub fn tables(&self) -> BTreeSet<TableRef> {
        self.ops.iter().filter_map(|op| match op {
            Op::Put { table, .. } | Op::Delete { table, .. } | Op::Erase { table, .. } | Op::EraseIids { table, .. }
            | Op::Declare { table, .. } | Op::PlaceCustodyRow { table, .. } => Some(table.clone()),
            _ => None,
        }).chain(self.adapter_submit().into_iter().flat_map(|(_, submit)| submit.keys().map(|key| key.table.clone())))
            .collect()
    }

    pub fn uses_erasure(&self) -> bool {
        self.ops.iter().chain(&self.otherwise).any(|op| matches!(op, Op::Erase { .. } | Op::EraseIids { .. }))
    }

    pub fn is_response_release(&self) -> bool {
        matches!(self.ops.as_slice(), [Op::CustodyRelease(_) | Op::AdmitCustodyResponse(_)])
            && self.otherwise.is_empty() && self.guards.is_empty()
            && matches!(self.requires.as_slice(), [Guard::Version { valid_at: Some(_), expect: Version::Written(_), .. }])
            && self.window == Window::default()
    }

    pub fn contains_response_release(&self) -> bool {
        self.ops.iter().chain(&self.otherwise).any(|op| matches!(op, Op::CustodyRelease(_) | Op::AdmitCustodyResponse(_)))
    }

    pub fn receipt_namespace(&self, scope: Option<[u8; 32]>) -> Option<[u8; 32]> {
        scope.or_else(|| self.is_response_release().then_some(CUSTODY_RELEASE_NAMESPACE))
            .or_else(|| self.contains_native_custody_transfer().then(native_checkpoint_namespace))
            .or_else(|| self.store_writer_change().map(|_| store_writer::receipt_namespace()))
            .or_else(|| self.contains_source_command().then(source::receipt_namespace))
    }

    pub fn contains_native_custody_transfer(&self) -> bool {
        self.ops.iter().chain(&self.otherwise)
            .any(|op| matches!(op, Op::NativeCustodyTransfer { .. } | Op::NativeDependentCustody(_)))
    }

    pub fn native_custody_transfer(custody: NativeCheckpointCustody, destination: Option<Basis>) -> Self {
        let key = native_custody_key(&custody, destination.is_some());
        Self {
            key, require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::NativeCustodyTransfer { custody, destination }], otherwise: Vec::new(),
            requires: Vec::new(), custody_request_digest: None, request_memory: None,
        }
    }

    pub fn native_dependent_custody(order: NativeDependentCustodyOrder) -> Self {
        Self {
            key: dependent_custody_key(&order), require: Vec::new(), window: Window::default(),
            guards: Vec::new(), ops: vec![Op::NativeDependentCustody(order)], otherwise: Vec::new(),
            requires: Vec::new(), custody_request_digest: None, request_memory: None,
        }
    }

    pub fn scoped_hold(command: ScopedHoldCommand) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"rtdb/v1/projected-hold\0");
        hash.update(command.id());
        hash.update([u8::from(matches!(&command, ScopedHoldCommand::Release { .. }))]);
        Self {
            key: hash.finalize().to_vec(), require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::ScopedHold(command)], otherwise: Vec::new(), requires: Vec::new(),
            custody_request_digest: None, request_memory: None,
        }
    }

    pub fn require_sealed_custody(&self, features: &[&str]) -> Result<()> {
        if !self.has_unsealed_custody() { return Ok(()); }
        Err(if features.contains(&ROW_CUSTODY) {
            Anomaly::incorrect("rtdb/custody-payload", "Protected columns must be sealed before admission")
        } else {
            feature_required(ROW_CUSTODY)
        })
    }

    fn has_unsealed_custody(&self) -> bool {
        self.ops.iter().chain(&self.otherwise).any(|op| {
            op.put_rows().any(|row| {
                !row.protected_columns.is_empty() && (row.custody_payload.is_none()
                    || row.protected_columns.iter().any(|column| row.cells.get(column).is_some()))
            })
        })
    }
}

fn strip_owned_store_domain(bytes: &[u8]) -> &[u8] {
    bytes.strip_prefix(EPOCH_SEEDS_CANONICAL)
        .or_else(|| bytes.strip_prefix(ADDRESS_CLOSE_CANONICAL))
        .or_else(|| bytes.strip_prefix(FACT_CLOSE_CANONICAL)).unwrap_or(bytes)
}

/// A [`Transact`]'s canonical encoding, as its logs record it, digests cover it
/// and peers forward it. [`Transact::decode_canonical_request`] decodes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CanonicalRequest(Vec<u8>);

impl CanonicalRequest {
    fn is_store_close(&self) -> bool {
        self.0.starts_with(ADDRESS_CLOSE_CANONICAL) || self.0.starts_with(FACT_CLOSE_CANONICAL)
    }

    fn is_epoch_seed(&self) -> bool {
        self.0.starts_with(EPOCH_SEEDS_CANONICAL)
    }

    fn payload(&self) -> &[u8] {
        strip_owned_store_domain(self.as_bytes())
    }
    pub fn as_bytes(&self) -> &[u8] { &self.0 }

    pub fn decode(&self) -> Result<Transact> { Transact::decode_canonical_request(&self.0) }
}

impl Serialize for CanonicalRequest {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for CanonicalRequest {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct Bytes;
        impl<'de> serde::de::Visitor<'de> for Bytes {
            type Value = CanonicalRequest;
            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("canonical request bytes")
            }
            fn visit_bytes<E: serde::de::Error>(self, bytes: &[u8]) -> std::result::Result<Self::Value, E> {
                Ok(CanonicalRequest(bytes.to_vec()))
            }
            fn visit_byte_buf<E: serde::de::Error>(self, bytes: Vec<u8>) -> std::result::Result<Self::Value, E> {
                Ok(CanonicalRequest(bytes))
            }
            // A JSON carrier writes the bytes as an array of numbers.
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error> {
                let mut bytes = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(1 << 20));
                while let Some(byte) = seq.next_element()? { bytes.push(byte); }
                Ok(CanonicalRequest(bytes))
            }
        }
        deserializer.deserialize_bytes(Bytes)
    }
}

fn serialize_features<S: Serializer>(features: &[String], serializer: S) -> std::result::Result<S::Ok, S::Error> {
    // Flight already orders and deduplicates its feature list.
    if features.windows(2).all(|pair| pair[0] < pair[1]) {
        return features.serialize(serializer);
    }
    features.iter().collect::<BTreeSet<_>>().serialize(serializer)
}

fn serialize_cells<S: Serializer>(cells: &StructFields<Cell>, serializer: S) -> std::result::Result<S::Ok, S::Error> {
    if cells.keys().is_sorted() {
        return cells.serialize(serializer);
    }
    cells.iter().collect::<BTreeMap<_, _>>().serialize(serializer)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Guard {
    Unchanged(Claim),
    Version {
        table: TableRef,
        id: EntityId,
        valid_at: Option<Timestamp>,
        expect: Version,
    },
    CountAtMost { range: CountRange, when: When },
    /// The store contract's read validation: nothing in `range` of the store
    /// relation was written or erased after `since`.
    Unwritten { range: KeyRange, since: Basis },
    /// The store's final private guard names an exact retained dependency.
    RetainedStoreBasis { basis: Basis },
    StoreWriter { database_id: [u8; 16], fence: StoreWriterFence },
    SetStoreWriter { database_id: [u8; 16], fence: StoreWriterFence },
    HandoffStoreWriter { database_id: [u8; 16], handoff: StoreWriterHandoff },
    ClaimStoreWriter { database_id: [u8; 16], fence: StoreWriterFence, attempt: [u8; 16] },
    StoreWriterGeneration { database_id: [u8; 16], fence: StoreWriterFence, generation: u64, claim: [u8; 16] },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Version { Absent, Present, Written(Basis) }

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum When { Before, After }

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Cell { Value(Value), TxTime, TxBasis }

impl Cell {
    fn resolve(&self, cut: Cut) -> Value {
        match self {
            Self::Value(value) => value.clone(),
            Self::TxTime => Value::Timestamp {
                value: cut.system_time.0, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()),
            },
            Self::TxBasis => Value::Binary(cut.basis.to_bytes().to_vec()),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Row {
    pub id: EntityId,
    pub valid: Option<ValidTime>,
    #[serde(serialize_with = "serialize_cells")]
    pub cells: StructFields<Cell>,
    pub custody_group: Option<CustodyGroupId>,
    #[serde(default, serialize_with = "serialize_features")]
    pub protected_columns: Vec<String>,
    pub custody_payload: Option<CustodyPayload>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Put { table: TableRef, rows: Vec<Row>, if_absent: bool },
    Delete { table: TableRef, ids: Vec<EntityId>, valid: Option<ValidTime> },
    /// `permit_digest` is the adapter erase's permit, kept in the erase record for audit and never judged.
    Erase {
        table: TableRef,
        ids: Vec<EntityId>,
        permit_digest: Option<[u8; 32]>,
    },
    Declare { table: TableRef, change: Declaration },
    /// Retired with in-database branches (OD-ST2); each refuses [`BRANCHES_RETIRED`].
    Fork { child: String, from: (String, Basis), writable: bool, expires_at: Option<Timestamp> },
    Renew { branch: String, expires_at: Timestamp },
    Merge { from: String, into: String },
    DropBranch { branch: String },
    CreateCustodyGroup { group: CustodyGroupId },
    RevokeCustodyGroup { group: CustodyGroupId, inventory_sha256: [u8; 32] },
    ReserveCustodyPlacement { group: CustodyGroupId, reservation: ReservationRequest },
    PlaceCustodyRow { table: TableRef, row: Row, placement: CustodyPlacement },
    /// A reviewed placement reads its source on a review branch: retired with branches.
    ReserveReviewedCustodyPlacement { group: CustodyGroupId, reservation: ReservationRequest },
    LandCustodyBranch { branch: String, placements: Vec<ReviewedCustodyPlacement> },
    ScopedHold(ScopedHoldCommand),
    /// `rtdb.store.v1.Append`'s writes and window: the request's only operation,
    /// resolved by [`TransactState::resolve_store`], never executed as an operation.
    Store(StoreAppend),
    // Keep the native-only tags occupied so later canonical operations can
    // be decoded without renumbering earlier request fingerprints.
    #[serde(deserialize_with = "reject_native_operation")]
    CustodyRelease(CustodyRelease),
    #[serde(deserialize_with = "reject_native_operation")]
    AdmitCustodyResponse(CustodyResponseAdmission),
    #[serde(deserialize_with = "reject_native_operation")]
    NativeCustodyTransfer { custody: NativeCheckpointCustody, destination: Option<Basis> },
    #[serde(deserialize_with = "reject_native_operation")]
    NativeDependentCustody(NativeDependentCustodyOrder),
    StoreAddressCloses { append: StoreAppend, closes: Vec<StoreAddressClose> },
    StoreCloses { append: StoreAppend, closes: Vec<StoreClose> },
    StoreReadmissionEpochs { append: StoreAppend, seeds: ReadmissionEpochSeeds },
    /// Erases rows by their keyed iids: how a descendant applies an ancestor's erasure notice, which names no id.
    #[serde(deserialize_with = "reject_native_operation")]
    EraseIids { table: TableRef, iids: Vec<rtdb_types::Iid> },
    /// An `rtdb.adapter.v1` submission by the authenticated `principal`: the request's only operation, resolved by
    /// [`adapter_resolve::resolve_adapter`] against the prefetched view and never executed as an operation.
    Adapter { principal: [u8; 32], submit: crate::adapter::Submit },
    /// The writer's binding of the database's external source ([`Transact::bind_source`]).
    #[serde(deserialize_with = "reject_native_operation")]
    BindSource { binding: SourceBinding, cursor: Option<SourceCursor> },
    /// The cursor an ingested batch takes the source to, read under the binding made at `bound_at`
    /// ([`Transact::source_ingest`]).
    #[serde(deserialize_with = "reject_native_operation")]
    AdvanceSource { bound_at: u64, end: SourceCursor },
}

fn reject_native_operation<'de, D: serde::Deserializer<'de>, T>(_: D) -> std::result::Result<T, D::Error> {
    Err(serde::de::Error::custom("A writer-only operation cannot be decoded from a request"))
}

/// A store append (`dev/doc/ordered-bytes-store.adoc`): its writes, with stamp
/// placeholders the resolver fills at the ordering point, its atomic bounded
/// counter updates (`bounds`), and its clock window, judged against the clock
/// sample the stamp carries. No writes or bounds only validates.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreAppend {
    pub writes: Vec<StoreWrite>,
    #[serde(default)]
    pub bounds: Vec<StoreBound>,
    #[serde(default)]
    pub derives: Vec<Vec<u8>>,
    pub window: Window,
    #[serde(default)]
    pub alternative: Option<StoreDenial>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreDenial {
    pub check: StoreDenialCheck,
    pub writes: Vec<StoreWrite>,
    pub derives: Vec<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoreDenialCheck {
    Claims(BTreeSet<Vec<u8>>),
    Bound(usize),
    BoundGroup,
}

/// The clock sample is before the store window's `not_before`.
pub const STORE_OUTSIDE_EARLY: &str = "rtdb.store/outside-early";
/// The clock sample is at or past the store window's `before`.
pub const STORE_OUTSIDE_LATE: &str = "rtdb.store/outside-late";
/// A `Bound` check left `[min, max]` or overflowed `i64`; nothing was written.
pub const STORE_BOUND: &str = "rtdb.store/bound";
/// A derive's unique claim, filled at the stamp, counted a second claimant
/// (Bijection T7-4, `store::derive::claim_exceeded`); nothing was written.
pub const STORE_CLAIM: &str = "rtdb.store/claim";
pub const STORE_CLOSED_BY_OWN_ERASURE: &str = "rtdb.store/closed-by-own-erasure";
/// Code of a store append whose ordered derivation work exhausted its budget.
pub const STORE_DERIVATION_WORK_BOUND: &str = INDEX_DERIVATION_WORK_BOUND;
/// A store-ordered denial selected and committed its alternative effects.
pub const STORE_DENIAL_COMMITTED: &str = "rtdb.store/denial-committed";

/// Defence in depth for an ordering point that failed to wait for its clock.
fn store_time_order() -> Anomaly {
    Anomaly::fault("rtdb.tx/system-time", "The ordering clock is behind the last Store reading")
}

fn timed_store_shape() -> Anomaly {
    Anomaly::incorrect("rtdb.store/timed-append-shape", "A timed Store append needs a write and a finite window covering its log cutoff")
}

fn timed_store_refused() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/timed-append-refused", "The timed Store append cannot stage its accepted effects")
}

fn store_append_shape() -> Anomaly {
    Anomaly::incorrect("rtdb.store/append-shape", "A store append carries only its store operation and read guards")
}

fn invalid_scoped_hold() -> Anomaly {
    Anomaly::incorrect("rtdb/scoped-hold", "Projected retention requires the exact verified scope")
}

fn native_custody_key(custody: &NativeCheckpointCustody, installed: bool) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/native-checkpoint-command\0");
    hash.update(custody.reservation.target.database_id);
    hash.update([u8::from(installed)]);
    hash.finalize().to_vec()
}

fn native_checkpoint_namespace() -> [u8; 32] {
    Sha256::digest(b"rtdb/v1/native-checkpoint-receipt\0").into()
}

fn dependent_custody_key(order: &NativeDependentCustodyOrder) -> Vec<u8> {
    native_dependent_key(order.scope(), matches!(order, NativeDependentCustodyOrder::Dispose(_))).to_vec()
}

pub fn native_dependent_disposition_key(scope: NativeDependentCustodyScope) -> [u8; 32] {
    native_dependent_key(scope, true)
}

fn native_dependent_key(scope: NativeDependentCustodyScope, disposition: bool) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/native-dependent-custody-command\0");
    hash.update(scope.reservation.source.basis.to_bytes());
    hash.update(scope.reservation.source.pin);
    hash.update(scope.reservation.source.manifest_sha256);
    hash.update(scope.reservation.target.request);
    hash.update(scope.reservation.reserved_at.to_bytes());
    hash.update(scope.destination.to_bytes());
    hash.update(scope.source_enrolled_at.to_bytes());
    hash.update(scope.group);
    hash.update(scope.checkpoint_group_sha256);
    hash.update([u8::from(disposition)]);
    hash.finalize().into()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CustodyPlacement {
    pub placement_id: CustodyPlacementId,
    pub reservation: Option<[u8; 32]>,
    #[serde(default)]
    pub derived: Option<DerivedCustodyReservation>,
    pub carrier_column: String,
    pub link_column: Option<String>,
    pub commitments: Option<CustodyPlacementCommitments>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct CustodyPlacementCommitments {
    pub carrier_sha256: [u8; 32],
    pub link_sha256: Option<[u8; 32]>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReviewedCustodyPlacement {
    pub table: TableRef,
    pub row: Row,
    pub placement: CustodyPlacement,
    pub reserved_at: Basis,
    pub reserve_key: Vec<u8>,
}

impl Op {
    fn put_rows(&self) -> impl Iterator<Item = &Row> {
        let ordinary = match self {
            Self::Put { rows, .. } => rows.as_slice(),
            Self::PlaceCustodyRow { row, .. } => std::slice::from_ref(row),
            _ => &[],
        };
        let landing = match self {
            Self::LandCustodyBranch { placements, .. } => placements.as_slice(),
            _ => &[],
        };
        ordinary.iter().chain(landing.iter().map(|placement| &placement.row))
    }

    fn is_reviewed_custody(&self) -> bool {
        matches!(self, Self::ReserveReviewedCustodyPlacement { .. } | Self::LandCustodyBranch { .. })
    }

    fn uses_custody(&self) -> bool {
        match self {
            Self::CreateCustodyGroup { .. } | Self::RevokeCustodyGroup { .. }
            | Self::ReserveCustodyPlacement { .. } | Self::PlaceCustodyRow { .. }
            | Self::ReserveReviewedCustodyPlacement { .. } | Self::LandCustodyBranch { .. }
            | Self::CustodyRelease(_) | Self::AdmitCustodyResponse(_) => true,
            Self::Put { rows, .. } => rows.iter().any(|row| row.custody_group.is_some() || !row.protected_columns.is_empty()),
            _ => false,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Declaration {
    Schema(StructFields<LogicalType>),
    Index(IndexDefinition),
    RankedIndex { name: String, definition: RankedIndexDefinition },
    Ttl(Option<u64>),
    Constraint { name: String, range: Option<CountRange> },
    GroupedConstraint { name: String, rule: GroupedCount },
    Drop,
    Visibility(Visibility),
    SingleLabelPerTx,
    /// Lets the adapter's erase action name the table.
    Erasable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Then,
    Otherwise { failed: Vec<usize> },
    Refused { error: Anomaly },
    StoreDenied,
    StoreWriterClosed { epoch: u64, final_cut: Cut, previous: Option<StoreWriterClaim> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub key: Vec<u8>,
    pub basis: Basis,
    pub system_time: Timestamp,
    pub outcome: Outcome,
    pub replayed: bool,
    #[serde(default)]
    pub erasure: Option<Erasure>,
    #[serde(default)]
    pub decision_clock: Option<FundedReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_reading: Option<Timestamp>,
    /// An adapter submission's outcome beyond its cut; its record restores it from the submit frame it carries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adapter: Option<crate::adapter::Evidence>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Erasure {
    Pending,
    Armed { unreadable_by: Timestamp },
}

pub const TIMED_TRANSACT: &str = "timed-transact";
pub const LINEARIZABLE: &str = "linearizable";
pub const TRANSACT_REQUIRES: &str = "transact.requires";
pub const RELATIVE_VALID_TIME: &str = "transact.relative-valid-time";
pub const ROW_CUSTODY: &str = "row-custody";
pub const REVIEWED_CUSTODY_PLACEMENT: &str = "transact.custody-reviewed-placement";
pub const PHYSICAL_ERASURE: &str = "erasure";
pub const COUNT_RANGE_CONSTRAINT: &str = "declare.constraint.count-range";
pub const GROUPED_COUNT_CONSTRAINT: &str = "declare.constraint.grouped-count";
pub const REQUIREMENT_FAILED: &str = "rtdb/requirement-failed";

#[derive(Clone, Copy)]
pub struct ScopedTransact<'a> {
    pub receipt_namespace: [u8; 32],
    pub labels: &'a LabelScope,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TimedStoreEvidence {
    before: Timestamp,
    certificate_sha256: [u8; 32],
}

impl From<TimedLogCutoff> for TimedStoreEvidence {
    fn from(cutoff: TimedLogCutoff) -> Self {
        Self { before: cutoff.before(), certificate_sha256: cutoff.certificate_sha256() }
    }
}

impl TimedStoreEvidence {
    fn cutoff(self) -> Result<TimedLogCutoff> {
        TimedLogCutoff::new(self.before, self.certificate_sha256).map_err(|_| invalid_record())
    }

    fn fingerprint(self, request: &CanonicalRequest) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(b"rtdb.store/timed-append/v1\0");
        digest.update(self.before.0.to_be_bytes());
        digest.update(self.certificate_sha256);
        digest.update(request.as_bytes());
        digest.finalize().into()
    }

    fn check_request(self, request: &Transact) -> Result<()> {
        let append = request.store_append().ok_or_else(timed_store_shape)?;
        let (Some(start), Some(end)) = (append.window.not_before, append.window.before) else {
            return Err(timed_store_shape());
        };
        if append.writes.is_empty() || request.store_close_batch().is_some() || request.readmission_epoch_seeds().is_some()
            || start >= self.before || self.before > end
            || request.window != Window::default() || !request.otherwise.is_empty()
            || !request.require.is_empty() || !request.requires.is_empty() || request.custody_request_digest.is_some()
        {
            return Err(timed_store_shape());
        }
        Ok(())
    }

    fn check_receipt(self, receipt: &Receipt) -> Result<()> {
        self.cutoff()?;
        if !receipt.store_reading.is_some_and(|reading| store_apply::timed_store_may_publish(
            receipt.outcome == Outcome::Then, reading.0, self.before.0,
        ))
            || receipt.decision_clock.is_some() || receipt.erasure.is_some()
        {
            return Err(invalid_record());
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub enum TransactionRecord {
    Tx(ResolvedTransact),
    Settle { tx_lsn: u64 },
    Refuse { tx_lsn: u64 },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResolvedTransact {
    fingerprint: [u8; 32],
    #[serde(with = "record_receipt")]
    receipt: Receipt,
    effects: Vec<Effect>,
    before: Option<Timestamp>,
    receipt_namespace: Option<[u8; 32]>,
    admitted_at: Timestamp,
    workload: Option<WorkloadFamily>,
    workload_digest: Option<[u8; 32]>,
    request: Option<CanonicalRequest>,
    #[serde(skip)]
    timed_store: Option<TimedStoreEvidence>,
    /// The encoded submit frame of an adapter submission, which its record carries beside the transaction.
    #[serde(skip)]
    adapter_frame: Option<Vec<u8>>,
}

impl ResolvedTransact {
    /// The ordered admission uses the request key, writer clock and canonical fingerprint.
    pub fn admission(&self) -> (&[u8], Timestamp, [u8; 32]) {
        (&self.receipt.key, self.admitted_at, self.fingerprint)
    }

    pub fn canonical_request(&self) -> Option<&CanonicalRequest> { self.request.as_ref() }

    pub fn effects(&self) -> &[Effect] { &self.effects }

    /// The rows its puts and deletes write; a put without an `_id` is refused.
    pub fn written_rows(&self) -> Result<BTreeSet<(TableRef, EntityId)>> {
        self.effects.iter().filter_map(|effect| match effect {
            Effect::Put { table, cells, .. } => Some(cells.get("_id")
                .ok_or_else(|| Anomaly::incorrect("rtdb/transaction-row", "A put has no _id"))
                .and_then(|id| id.entity_id())
                .map(|id| (table.clone(), id))),
            Effect::Delete { table, id, .. } => Some(Ok((table.clone(), id.clone()))),
            Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::Meta(_) | Effect::StoreReading(_) | Effect::StoreKey(_)
            | Effect::StoreSize { .. } | Effect::CountGroup { .. } => None,
        }).collect()
    }

    /// Whether it changes anything other than individual rows: an erase, or a fold metadata effect.
    pub fn has_non_row_writes(&self) -> bool {
        self.effects.iter().any(|effect| matches!(effect, Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::Meta(_)))
    }

    pub fn erases(&self) -> bool { self.effects.iter().any(Effect::is_erase) }

    pub fn receipt(&self) -> &Receipt { &self.receipt }

    pub fn needs_terminal(&self) -> bool { self.before.is_some() }

    pub fn immediate_clear_cut(&self) -> Option<Cut> {
        (self.before.is_none() && self.timed_store.is_none() && self.receipt.erasure.is_none()
            && self.receipt.decision_clock.is_none() && self.receipt.store_reading.is_none()
            && self.receipt_namespace.is_none() && self.workload.is_none()
            && matches!(self.receipt.outcome, Outcome::Then | Outcome::Otherwise { .. } | Outcome::Refused { .. }))
            .then_some(Cut { basis: self.receipt.basis, system_time: self.receipt.system_time })
    }

    pub fn receipt_namespace(&self) -> Option<[u8; 32]> { self.receipt_namespace }

    /// The deadline a funded original's terminal settles against: the log cutoff, or for a decision already
    /// refused, its own system time, so that its terminal refuses.
    pub(crate) fn funded_before(&self) -> Result<Option<Timestamp>> {
        if !self.receipt.decision_clock.is_some_and(|funding| funding.takes_terminal()) { return Ok(None); }
        Ok(Some(self.funded_guard()?.map_or(self.receipt.system_time, |(_, _, cutoff)| cutoff.before())))
    }

    pub fn funded_guard(&self) -> Result<Option<(Timestamp, Timestamp, rtdb_types::TimedLogCutoff)>> {
        if let Some(funding) = self.receipt.decision_clock
            && !matches!(self.receipt.outcome, Outcome::Refused { .. })
        {
            if funding.is_appointment() { return funding.appointment_guard(); }
            return funding.log_guard();
        }
        Ok(None)
    }

}

fn native_custody_command_error() -> Anomaly {
    Anomaly::incorrect("rtdb/native-checkpoint-command", "Native transfer requires one private ordered custody command")
}

fn invalid_record() -> Anomaly {
    Anomaly::fault("rtdb/invalid-resolved-transaction", "The record cannot be applied at the committed position")
}

fn pending_error() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb/transaction-pending", "The timed transaction is waiting for a terminal record")
}

fn feature_required(feature: &str) -> Anomaly {
    Anomaly::unsupported("rtdb/feature-required", format!("Required feature {feature} is unavailable"))
}

#[cfg(test)]
mod tests;

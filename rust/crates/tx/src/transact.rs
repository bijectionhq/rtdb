use rtdb_fold_persisted::scoped_hold::ScopedHoldCommand;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
use rtdb_fold_persisted::custody_release::{CustodyGroupId, CustodyWriterFence, CustodyRelease, CustodyResponseAdmission};
pub(crate) use rtdb_fold_persisted::meta::{BranchTable, CountRange, CustodyOccurrence, CustodyReservation, CustodyPlacementId, CustodyTarget, DerivedCustodyReservation, GroupedCount, IndexDefinition, PlacedOccurrence, ReservationRequest, Visibility, RankedIndexDeclaration, RankedIndexDefinition, RankedIndexKind, Reinstated};
use rtdb_format::source::{SourceBinding, SourceCursor};
use rtdb_format::protected_row::CustodyPayload;
use rtdb_store::read::KeyRange;
use rtdb_store::append::{StoreBound, StoreDenial, StoreDenialCheck, StoreWrite};
use rtdb_fold_persisted::store::{DeriveWorkBudget, MAX_ORDERED_DERIVE_WORK, STORE_DERIVATION_WORK_BOUND as INDEX_DERIVATION_WORK_BOUND, StoreStamp, VALUE_COLUMN, check_bounds, check_denial_derives, check_derives, check_placeholders, claim_refused, decode_bound_value, closure_fence::{is_contribution_key, owns_address_key}, resolve_derives_capturing, resolve_derives_with_maintenance, stamp_writes};
use rtdb_fold_persisted::meta::store_rows::store_table;
use rtdb_store::writer::{StoreWriterClaim, StoreWriterFence, StoreWriterHandoff};
use {rtdb_reclaim::erase::settlement::Erasure, crate::transaction_api::settlement::Outcome};
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, Place, TableRef}, time::{Interval, TimedLogCutoff}, logical::{LogicalType, TimeUnit}, ordered::StructFields, timestamp::Timestamp, value::Value, coord::Cut as Basis},
    rtdb_keys::claims::{Claim, ClaimEvidence, ClaimRegion, ClaimVerifier},
    rtdb_format::protected_row::WRITTEN_BASIS_COLUMN,
    rtdb_budget::kernel::LabelScope,
};
pub use rtdb_fold_persisted::valid_time::{ValidTime, ValidTimeBound};
use serde::{Deserialize, Serialize, Serializer};
use sha2::{Digest, Sha256};

mod adapter_resolve;
pub use adapter_resolve::{ADAPTER_CLOCK_REFUSED, ADAPTER_RECEIPT_RETENTION, adapter_receipt_retention};
mod address_close;
mod candidate;
pub use candidate::check_search_index_name;
use crate::transaction_api::{BRANCHES_RETIRED, branches_retired};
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
pub use db_writer::{Effect, HeadState};
use rtdb_fold_core::temporal::time_map::receipts_table;
use rtdb_value::coord::TimedCut as Cut;
pub(crate) use rtdb_fold_persisted::meta::{FoldMeta, FoldMetaEffect};
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet};
pub mod peer;
mod pipeline;
mod publication;
mod readmission_epochs;
pub use readmission_epochs::{ReadmissionEpochPart, ReadmissionEpochSeed, ReadmissionEpochSeeds};
mod receipts;
use receipts::{StoredReceipt, conflicting_key, replay, unknown_receipt, validate_key};
pub use receipts::{InstalledReceipt, Lookup, read_until};
mod state;
pub use state::{Applied, PreparedAppend, Resolved, TransactState};
mod store_apply;
mod store_bound_group;
mod store_clock;
pub use store_clock::sample_store_clock;
mod store_resolve;
mod store_writer;
mod source;
pub mod system_tables;
pub mod workload;
use crate::transaction_api::workload::Family as WorkloadFamily;

pub use address_close::{ClosureRoute, EpochCloseRetirementRequest, EpochPredecessorRoster, EpochRetirementProfile, FactCloseFollowup, FactClosePolicy, FactCloseRetirementRequest, LogicalFactId, NativeClosureCoverage, OriginalClosureRequest, OriginalEpochClose, OriginalFactClose, OriginalNativeReadiness, StoreAddressClose, StoreClose, StoreFactClose};
pub use custody_prepare::prepare_custody;
pub use custody_release::{CUSTODY_RELEASE_NAMESPACE, custody_writer_matches, custody_writer_read_key};
pub use pipeline::{Decision, Frame, GrantedTime, Terminal, TransactPipeline, TxKey};
pub use funding::{FundedReceipt, FundingCommand, FundingInput, funding_invalid};
pub use funding::appointment::{AppointmentCommand, appointment_invalid, appointment_unavailable};
use funding::{FundingDecision, resolve_funding};
use funding::appointment::{AppointmentDecision, AppointmentResolve, check_appointment_effects, resolve_appointment};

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
    pub request_memory: Option<Arc<rtdb_budget::memory::MemoryReservation>>,
    /// The place the request's receipt is anchored at (SHARD-v1 §11 F8), `Home` unless it names one. Its canonical
    /// encoding carries an anchor place ahead of the payload, so a home request keeps its bytes.
    #[serde(skip)]
    pub anchor: Place,
}

/// The code an anchored request is refused with where only an ordinary transaction may anchor its receipt.
pub const ANCHOR_UNSUPPORTED: &str = "rtdb.place/anchor-unsupported";

const ADDRESS_CLOSE_CANONICAL: &[u8] = b"\xffrtdb.store.address-close.v4\0";
const FACT_CLOSE_CANONICAL: &[u8] = b"\xffrtdb.store.fact-close.v5\0";
const EPOCH_SEEDS_CANONICAL: &[u8] = b"\xffrtdb.store.readmission-epoch-seeds.v1\0";
/// Precedes an anchored request's canonical encoding, followed by its anchor place's 4 bytes.
const ANCHOR_CANONICAL: &[u8] = b"\xffrtdb.place.anchor.v1\0";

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
    pub fn adapter_submit(&self) -> Option<(&[u8; 32], &crate::adapter_request::Submit)> {
        match self.ops.as_slice() {
            [Op::Adapter { principal, submit }] => Some((principal, submit)),
            _ => None,
        }
    }

    /// The transaction an adapter submission by `principal` resolves as: its one operation, under its principal-scoped receipt key.
    pub fn adapter(principal: [u8; 32], submit: crate::adapter_request::Submit) -> Self {
        Self {
            key: crate::adapter_request::receipt_key(&principal, &submit.retry_key),
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            ops: vec![Op::Adapter { principal, submit }],
            otherwise: Vec::new(),
            requires: Vec::new(),
            custody_request_digest: None,
            request_memory: None, anchor: Default::default(),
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

    pub fn is_row_or_catalog_write(&self) -> bool {
        !self.validates_only()
            && self.custody_request_digest.is_none()
            && self.ops.iter().chain(&self.otherwise).all(|op| match op {
                Op::Put { rows, .. } => rows.iter().all(|row| row.custody_group.is_none()),
                Op::Delete { .. } | Op::Declare { .. } => true,
                _ => false,
            })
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

    fn retry_fingerprint(&self, canonical: &CanonicalRequest) -> [u8; 32] {
        self.custody_request_digest.unwrap_or_else(|| Sha256::digest(canonical.as_bytes()).into())
    }

    pub fn canonical_request(&self) -> Result<CanonicalRequest> {
        let payload = encoding::encode(self)
            .map_err(|error| Anomaly::incorrect("rtdb/transaction-encoding", error.to_string()))?;
        let request = match self.store_close_batch() {
            Some(address_close::CloseBatch::Address(_)) => [ADDRESS_CLOSE_CANONICAL, payload.as_slice()].concat(),
            Some(address_close::CloseBatch::WithFacts(_)) => [FACT_CLOSE_CANONICAL, payload.as_slice()].concat(),
            None if self.readmission_epoch_seeds().is_some() => [EPOCH_SEEDS_CANONICAL, payload.as_slice()].concat(),
            None => payload,
        };
        Ok(CanonicalRequest(match self.anchor {
            Place::Home => request,
            Place::At(place) => [ANCHOR_CANONICAL, place.as_slice(), request.as_slice()].concat(),
        }))
    }

    /// Decode a request captured by an input log. The caller still resolves it
    /// at the writer's ordered prefix with the route's verified authority.
    pub fn decode_canonical_request(bytes: &[u8]) -> Result<Self> {
        let payload = strip_owned_store_domain(bytes);
        let mut request: Self = encoding::decode(payload).map_err(|error| {
            Anomaly::incorrect("rtdb/transaction-encoding", error.to_string())
        })?;
        request.anchor = split_anchor(bytes).0;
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
            | Op::ErasePlaced { table, .. } | Op::DeletePlaced { table, .. } | Op::Declare { table, .. } | Op::PlaceCustodyRow { table, .. } => Some(table.clone()),
            _ => None,
        }).chain(self.adapter_submit().into_iter().flat_map(|(_, submit)| submit.keys().map(|key| key.table.clone())))
            .collect()
    }

    pub fn uses_erasure(&self) -> bool {
        self.ops.iter().chain(&self.otherwise).any(|op| matches!(op, Op::Erase { .. } | Op::EraseIids { .. } | Op::EraseScope { .. } | Op::ErasePlaced { .. }))
    }

    /// Whether every operation, either branch, is erasure: an erase, or a custody group's revocation, which owes the
    /// destroy of its key. What a suspended database still admits.
    pub fn erasure_only(&self) -> bool {
        !self.ops.is_empty()
            && self.ops.iter().chain(&self.otherwise).all(|op| matches!(op,
                Op::ErasePlaced { .. } | Op::Erase { .. } | Op::EraseIids { .. } | Op::EraseScope { .. } | Op::RevokeCustodyGroup { .. }))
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
            .or_else(|| self.store_writer_change().map(|_| store_writer::receipt_namespace()))
            .or_else(|| self.contains_source_command().then(source::receipt_namespace))
    }

    pub fn scoped_hold(command: ScopedHoldCommand) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"rtdb/v1/projected-hold\0");
        hash.update(command.id());
        hash.update([u8::from(matches!(&command, ScopedHoldCommand::Release { .. }))]);
        Self {
            key: hash.finalize().to_vec(), require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::ScopedHold(command)], otherwise: Vec::new(), requires: Vec::new(),
            custody_request_digest: None, request_memory: None, anchor: Default::default(),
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

/// A canonical request's anchor place and the encoding that follows it: `Home` and the whole encoding unless it
/// begins with [`ANCHOR_CANONICAL`].
fn split_anchor(bytes: &[u8]) -> (Place, &[u8]) {
    match bytes.strip_prefix(ANCHOR_CANONICAL).and_then(|rest| rest.split_first_chunk::<4>()) {
        Some((place, rest)) => (Place::At(*place), rest),
        None => (Place::Home, bytes),
    }
}

fn strip_owned_store_domain(bytes: &[u8]) -> &[u8] {
    let bytes = split_anchor(bytes).1;
    bytes.strip_prefix(EPOCH_SEEDS_CANONICAL)
        .or_else(|| bytes.strip_prefix(ADDRESS_CLOSE_CANONICAL))
        .or_else(|| bytes.strip_prefix(FACT_CLOSE_CANONICAL)).unwrap_or(bytes)
}

/// A [`Transact`]'s canonical encoding, as its logs record it, digests cover it
/// and peers forward it inside [`peer`]'s encoding. [`Transact::decode_canonical_request`] decodes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CanonicalRequest(Vec<u8>);

impl CanonicalRequest {
    fn is_store_close(&self) -> bool {
        let bytes = split_anchor(&self.0).1;
        bytes.starts_with(ADDRESS_CLOSE_CANONICAL) || bytes.starts_with(FACT_CLOSE_CANONICAL)
    }

    fn is_epoch_seed(&self) -> bool {
        split_anchor(&self.0).1.starts_with(EPOCH_SEEDS_CANONICAL)
    }

    /// The place the request anchored its receipt at.
    pub fn anchor(&self) -> Place { split_anchor(&self.0).0 }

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
    StoreAddressCloses { append: StoreAppend, closes: Vec<StoreAddressClose> },
    StoreCloses { append: StoreAppend, closes: Vec<StoreClose> },
    StoreReadmissionEpochs { append: StoreAppend, seeds: ReadmissionEpochSeeds },
    /// Erases rows by their keyed iids: how a descendant applies an ancestor's erasure notice, which names no id.
    #[serde(deserialize_with = "reject_native_operation")]
    EraseIids { table: TableRef, iids: Vec<rtdb_value::id::Iid> },
    /// An `rtdb.data.v1` submission by the authenticated `principal`: the request's only operation, resolved by
    /// [`adapter_resolve::resolve_adapter`] against the prefetched view and never executed as an operation.
    Adapter { principal: [u8; 32], submit: crate::adapter_request::Submit },
    /// The writer's binding of the database's external source ([`Transact::bind_source`]).
    #[serde(deserialize_with = "reject_native_operation")]
    BindSource { binding: SourceBinding, cursor: Option<SourceCursor> },
    /// The cursor an ingested batch takes the source to, read under the binding made at `bound_at`
    /// ([`Transact::source_ingest`]).
    #[serde(deserialize_with = "reject_native_operation")]
    AdvanceSource { bound_at: u64, end: SourceCursor, reinstated: Vec<Reinstated> },
    /// An erase by predicate that names no row of this database: it fixes the erase's admission time and owes a ledger
    /// entry naming `table`, whose predicate every database forked from this one resolves against its own rows.
    #[serde(deserialize_with = "reject_native_operation")]
    EraseScope { table: TableRef, permit_digest: Option<[u8; 32]> },
    /// The writer's stop of the database's external source ([`Transact::unbind_source`]).
    #[serde(deserialize_with = "reject_native_operation")]
    UnbindSource,
    /// Erases rows of a table placed by a column other than `_id`, each named by its `_id` and the locality value that
    /// places it (SHARD-v1 §7), as [`Op::Erase`] erases a home table's rows by `_id`. `permit_digest` is as there.
    ErasePlaced {
        table: TableRef,
        rows: Vec<PlacedEntity>,
        permit_digest: Option<[u8; 32]>,
    },
    /// Deletes rows of a table placed by a column other than `_id` over `valid`, each named by its `_id` and the
    /// locality value that places it (SHARD-v1 §7), as [`Op::Delete`] deletes a home table's rows by `_id`. A row
    /// assigned a new locality value moves: its transaction deletes it here at its old place and puts it at its new one.
    DeletePlaced {
        table: TableRef,
        rows: Vec<PlacedEntity>,
        valid: Option<ValidTime>,
    },
}

/// A row of a placed table named by its `_id` and the locality value whose place keys it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PlacedEntity {
    pub id: EntityId,
    pub locality: EntityId,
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
    /// Removes the table's ordered or ranked index of that name.
    DropIndex(String),
    /// Fixes the table's placement class (SHARD-v1 §7): only a table that holds no definition and no row yet may be
    /// placed, and a class once held never changes.
    Place(rtdb_value::id::PlacementClass),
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
    pub adapter: Option<crate::adapter_request::Evidence>,
}

pub const LINEARIZABLE: &str = "linearizable";
pub const RELATIVE_VALID_TIME: &str = "transact.relative-valid-time";
pub const REVIEWED_CUSTODY_PLACEMENT: &str = "transact.custody-reviewed-placement";
pub const COUNT_RANGE_CONSTRAINT: &str = "declare.constraint.count-range";
pub const GROUPED_COUNT_CONSTRAINT: &str = "declare.constraint.grouped-count";
use crate::transaction_api::{DECISION_CLOCK_OFFER, FUNDED_APPOINTMENT, REQUIREMENT_FAILED, ROW_CUSTODY, TIMED_TRANSACT, TRANSACT_REQUIRES};

#[derive(Clone, Copy)]
pub struct ScopedTransact<'a> {
    pub receipt_namespace: [u8; 32],
    pub labels: &'a LabelScope,
}

/// One funded request at its reserved frame and sampled time.
pub struct FundedDecisionInput<'a> {
    pub frame: Frame,
    pub request: &'a Transact,
    pub now: Timestamp,
    pub features: &'a [&'a str],
    pub authority: Option<ScopedTransact<'a>>,
    pub funding: FundingInput,
    pub record_limit: usize,
}

/// Two Store appends reserved together, with the timed effect immediately after its companion.
pub struct TimedStorePair<'a> {
    pub position: u64,
    pub companion: &'a Transact,
    pub effect: &'a Transact,
    pub now: Timestamp,
    pub commit_ts: Option<Timestamp>,
    pub features: &'a [&'a str],
    pub cutoff: TimedLogCutoff,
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
    /// Settles the timed transaction at version `tx`.
    Settle { #[serde(rename = "tx_lsn")] tx: u64 },
    /// Refuses the timed transaction at version `tx`.
    Refuse { #[serde(rename = "tx_lsn")] tx: u64 },
}

/// `table`'s placement class: the one the transaction declared, else `head`'s.
fn class_of(
    declared: &BTreeMap<TableRef, rtdb_value::id::PlacementClass>, head: &HeadState, table: &TableRef,
) -> rtdb_value::id::PlacementClass {
    declared.get(table).cloned().unwrap_or_else(|| head.snapshot.placement(table).clone())
}

/// The place of `id`'s row of `table`, whose placement class is `class` (SHARD-v1 §7): `Home` for a table not placed,
/// otherwise its iid's four-byte prefix, from its locality value, which `cells` holds for a put.
fn row_place(
    keys: &rtdb_keys::lineage::LineageKeys, table: &TableRef, class: &rtdb_value::id::PlacementClass, id: &EntityId,
    cells: Option<&StructFields<Value>>,
) -> Result<Place> {
    if class.is_home() {
        return Ok(Place::Home);
    }
    let iid = rtdb_fold_persisted::live::row_iid(keys, table, class, id, cells)?;
    let mut place = [0; 4];
    place.copy_from_slice(&iid.0[..4]);
    Ok(Place::At(place))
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
    commit_ts: Timestamp,
    workload: Option<WorkloadFamily>,
    workload_digest: Option<[u8; 32]>,
    request: Option<CanonicalRequest>,
    #[serde(skip)]
    timed_store: Option<TimedStoreEvidence>,
    /// The encoded submit frame of an adapter submission, which its record carries beside the transaction.
    #[serde(skip)]
    adapter_frame: Option<Vec<u8>>,
    /// Whether its receipt row lies at a place the applying shard does not own, so applying it writes no receipt row
    /// (SHARD-v1 §9 step 2): set only by [`ResolvedTransact::retaining_places`]; false in every record a log holds.
    #[serde(skip)]
    receipt_elsewhere: bool,
}

impl ResolvedTransact {
    /// The ordered admission uses the request key, writer clock and canonical fingerprint.
    pub fn admission(&self) -> (&[u8], Timestamp, [u8; 32]) {
        (&self.receipt.key, self.admitted_at, self.fingerprint)
    }

    /// The batch's recorded keeper-witnessed commit timestamp, weighting census moments.
    pub fn commit_ts(&self) -> Timestamp { self.commit_ts }

    pub fn canonical_request(&self) -> Option<&CanonicalRequest> { self.request.as_ref() }

    /// The place its receipt row is anchored at: the one its request named, else `Home`.
    pub fn anchor(&self) -> Place { self.request.as_ref().map_or(Place::Home, CanonicalRequest::anchor) }

    pub fn adapter_frame(&self) -> Option<&[u8]> { self.adapter_frame.as_deref() }

    pub fn effects(&self) -> &[Effect] { &self.effects }

    /// This transaction as a shard taking over places from another stream applies it (SHARD-v1 V8, §9 step 2): each row
    /// effect whose row lies at a place `owns` holds, every definition and placement class, which every shard applies,
    /// and the Store and erase-scope effects only where `owns` holds `Home`, where every Store and the erase ledger
    /// are. A row's place is its iid's prefix for a placed table and `Home` otherwise, its class read from `head`, or
    /// from the transaction's own `Place` effect where it declares one. Its receipt row moves with its anchor place:
    /// applied only where `owns` holds [`ResolvedTransact::anchor`], so a home-anchored receipt stays with home's
    /// owner and a receipt anchored at a moved place moves with it. A transaction whose rows and receipt all lie in
    /// `owns` is unchanged.
    pub fn retaining_places(&self, head: &HeadState, owns: impl Fn(Place) -> bool) -> Result<Self> {
        let keys = head.snapshot.lineage_keys();
        let mut declared: BTreeMap<TableRef, rtdb_value::id::PlacementClass> = BTreeMap::new();
        let mut effects = Vec::with_capacity(self.effects.len());
        for effect in &self.effects {
            let class = |table: &TableRef| class_of(&declared, head, table);
            let keep = match effect {
                Effect::Meta(_) => true,
                Effect::Place { .. } => true,
                Effect::Put { table, cells, .. } => {
                    let id = cells.get("_id")
                        .ok_or_else(|| Anomaly::incorrect("rtdb/transaction-row", "A put has no _id"))?.owned_entity_id()?;
                    owns(row_place(keys, table, &class(table), &id, Some(cells))?)
                }
                Effect::Delete { table, id, .. } | Effect::Erase { table, id } => owns(row_place(keys, table, &class(table), id, None)?),
                Effect::EraseIid { table, iid } | Effect::DeletePlaced { table, iid, .. } => owns(if class(table).is_home() {
                    Place::Home
                } else {
                    let mut place = [0; 4];
                    place.copy_from_slice(&iid.0[..4]);
                    Place::At(place)
                }),
                Effect::StoreReading(_) | Effect::StoreKey(_) | Effect::StoreSize { .. } | Effect::CountGroup { .. }
                | Effect::EraseScope { .. } => owns(Place::Home),
                Effect::CensusIndex { table, rows } => {
                    if class(table).is_home() {
                        if owns(Place::Home) {
                            effects.push(effect.clone());
                        }
                    } else {
                        let kept: Vec<_> = rows.iter().filter(|(iid, _)| {
                            let mut place = [0; 4];
                            place.copy_from_slice(&iid.0[..4]);
                            owns(Place::At(place))
                        }).cloned().collect();
                        if !kept.is_empty() {
                            effects.push(Effect::CensusIndex { table: table.clone(), rows: kept });
                        }
                    }
                    continue;
                }
            };
            if keep {
                effects.push(effect.clone());
            }
            if let Effect::Place { table, placement } = effect {
                declared.insert(table.clone(), placement.clone());
            }
        }
        let receipt_elsewhere = self.receipt_elsewhere || !owns(self.anchor());
        Ok(Self { effects, receipt_elsewhere, ..self.clone() })
    }

    /// Marks whether this transaction's receipt row lies outside the applying shard:
    /// used when folding a cross-shard share whose effects its coordinator already split
    /// for the participant, so only the shard owning the anchor writes the receipt row.
    pub fn with_receipt_elsewhere(mut self, elsewhere: bool) -> Self {
        self.receipt_elsewhere = self.receipt_elsewhere || elsewhere;
        self
    }

    /// Whether applying it writes no receipt row, its anchor place lying outside the shard that applies it.
    pub fn receipt_elsewhere(&self) -> bool { self.receipt_elsewhere }

    /// The rows its puts and deletes write; a put without an `_id` is refused.
    pub fn written_rows(&self) -> Result<BTreeSet<(TableRef, EntityId)>> {
        self.effects.iter().filter_map(|effect| match effect {
            Effect::Put { table, cells, .. } => Some(cells.get("_id")
                .ok_or_else(|| Anomaly::incorrect("rtdb/transaction-row", "A put has no _id"))
                .and_then(|id| id.entity_id())
                .map(|id| (table.clone(), id))),
            Effect::Delete { table, id, .. } | Effect::DeletePlaced { table, id, .. } => Some(Ok((table.clone(), id.clone()))),
            Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::EraseScope { .. } | Effect::Meta(_) | Effect::StoreReading(_)
            | Effect::StoreKey(_) | Effect::StoreSize { .. } | Effect::CountGroup { .. } | Effect::Place { .. }
            | Effect::CensusIndex { .. } => None,
        }).collect()
    }

    /// Whether it changes anything other than individual rows: an erase, or a fold metadata effect.
    pub fn has_non_row_writes(&self) -> bool {
        self.effects.iter().any(|effect| matches!(effect, Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::EraseScope { .. } | Effect::Meta(_) | Effect::Place { .. }))
    }

    pub fn erases(&self) -> bool { self.effects.iter().any(Effect::is_erase) }

    /// Whether it commits anything but erasure: what no record a suspended database appends may carry. A size or group
    /// tally follows the row effects of its record, an erase's included, and commits nothing of its own.
    pub fn writes_beyond_erasure(&self) -> bool {
        self.effects.iter().any(|effect| match effect {
            Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::EraseScope { .. } | Effect::StoreSize { .. } | Effect::CountGroup { .. }
            | Effect::Meta(rtdb_fold_persisted::meta::FoldMetaEffect::RevokeCustodyGroup { .. }) => false,
            Effect::Put { .. } | Effect::Delete { .. } | Effect::Meta(_) | Effect::StoreReading(_) | Effect::StoreKey(_) => true,
            Effect::Place { .. } | Effect::DeletePlaced { .. } | Effect::CensusIndex { .. } => true,
        })
    }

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

    pub fn funded_guard(&self) -> Result<Option<(Timestamp, Timestamp, rtdb_value::time::TimedLogCutoff)>> {
        if let Some(funding) = self.receipt.decision_clock
            && !matches!(self.receipt.outcome, Outcome::Refused { .. })
        {
            if funding.is_appointment() { return funding.appointment_guard(); }
            return funding.log_guard();
        }
        Ok(None)
    }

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

//! Flight SQL query tickets sealed via `rtdb_session::portable::Sealed<T>` under
//! the pool-scoped `SessionStateKeyring` (Pass N §3.4, I09-16).
//!
//! Run tickets are unbound and redeemed under the redeemer's principal and live access check;
//! inspection and transaction tickets are session-bound; binding is structural in the ticket variant.
//! Replaces XTDB JSON tickets, the `params` placeholder, and `XTDB_BASE64`.

use std::collections::{BTreeMap, BTreeSet};
use std::{mem::size_of, sync::Arc};

use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
pub use rtdb_session::IidRange;
use rtdb_session::{PartitionSliceSpec, connection::CallerOwner, session::QueryBasis};
use rtdb_session::portable::{PortableBinding, Sealed, SessionStateKeyring};
use rtdb_storage_encoding::{coord::Cut as LogCut, position::TimeBasis};
use rtdb_value::{error::{Anomaly, Code, IncorrectKind, Kind}, instant_text::Instant, time::Interval, timestamp::Timestamp};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tonic::Status;

use crate::flight_step::{self, TicketKind};
use rtdb_wire::grpc::anomaly as status;
use rtdb_grpc_flight::arrow as wire;
use rtdb_grpc::status::invalid;

#[path = "ticket_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ticket_step;

const INVALID_TICKET_CODE: Code = Code::new(
    "rtdb.flight-sql/invalid-ticket",
    Kind::Incorrect(IncorrectKind::Invalid),
);

/// Maximum number of comma-separated entries accepted in `x-rtdb-read-filter`.
pub const MAX_READ_FILTER_ENTRIES: usize = 256;

/// Authenticated disjoint partition slice embedded inside a parallel Flight SQL [`TicketBasis`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionSlice {
    pub index: u32,
    pub count: u32,
    pub iid_range: Option<IidRange>,
    pub erase_mask_digest: [u8; 32],
}

impl PartitionSlice {
    /// Validates `count >= 1`, `index < count`, and `start <= end` when `iid_range` is present.
    pub fn validate(&self) -> Result<(), Status> {
        self.into_spec().validate().map_err(|_| invalid_ticket())
    }

    /// Generates `count` disjoint contiguous partition slices covering `[Iid::MIN, Iid::MAX]`,
    /// each committed to `erase_mask_digest`.
    pub fn disjoint_slices(count: u32, erase_mask_digest: [u8; 32]) -> Result<Vec<Self>, Status> {
        PartitionSliceSpec::disjoint_slices(count, erase_mask_digest)
            .map(|slices| slices.into_iter().map(Self::from_spec).collect())
            .map_err(|_| invalid_ticket())
    }

    pub fn into_spec(self) -> PartitionSliceSpec {
        PartitionSliceSpec {
            index: self.index,
            count: self.count,
            iid_range: self.iid_range,
            erase_mask_digest: self.erase_mask_digest,
        }
    }

    fn from_spec(spec: PartitionSliceSpec) -> Self {
        Self {
            index: spec.index,
            count: spec.count,
            iid_range: spec.iid_range,
            erase_mask_digest: spec.erase_mask_digest,
        }
    }
}

/// A Flight SQL query ticket.
/// `Run` tickets are unbound across sessions/nodes in the pool. `PartitionRun` tickets are
/// principal-bound across stateless analytical reader nodes in the pool. `Inspect` and
/// `Transaction` tickets are session-bound.
pub(crate) enum Ticket {
    Run(QueryRun),
    PartitionRun(QueryRun),
    Inspect(Inspection),
    Transaction(TransactionQuery),
    Empty,
}

/// A statement query and the read basis it was described at.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct QueryRun {
    pub database: String,
    pub sql: String,
    pub search_path: Vec<String>,
    pub basis: TicketBasis,
    pub params: Option<Bytes>,
    /// The columns that the query was announced with (`announced_digest`).
    pub columns: [u8; 32],
}

/// A control inspection such as `SHOW`, bound to the session that described it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Inspection {
    pub database: String,
    pub transaction: Option<Bytes>,
    pub sql: String,
    pub search_path: Vec<String>,
}

/// A query over the issuing transaction's live read basis and staged writes.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TransactionQuery {
    pub transaction: Bytes,
    pub sql: String,
    pub search_path: Vec<String>,
    pub params: Option<Bytes>,
    /// The columns that the query was announced with (`announced_digest`).
    pub columns: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_filter: Option<BTreeSet<Vec<u8>>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TicketBasis {
    pub current_time: Instant,
    pub timezone: String,
    pub snapshot_time: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_range: Option<Interval>,
    pub cut: Cut,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<PartitionSlice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_filter: Option<BTreeSet<Vec<u8>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reader_scope_digest: Option<[u8; 32]>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum Cut {
    Snapshot(String),
    Visible(BTreeMap<String, Option<Instant>>),
    Exact(LogCut),
}

impl TicketBasis {
    pub fn exact_cut(&self) -> Option<LogCut> {
        match self.cut {
            Cut::Exact(cut) => Some(cut),
            _ => None,
        }
    }

    /// `databases` are those the node now holds, so that one attached after the cut was captured stays empty.
    /// `search_path` is that of the session when it described the query.
    pub fn query_basis<C>(&self, databases: BTreeSet<String>, search_path: Vec<String>) -> QueryBasis<C> {
        let (snapshot, resume_token) = match &self.cut {
            Cut::Snapshot(token) => (TimeBasis::default(), Some(token.clone())),
            Cut::Exact(_) => (TimeBasis::default(), None),
            Cut::Visible(visible) => (
                TimeBasis {
                    databases: databases
                        .into_iter()
                        .chain(visible.keys().cloned())
                        .map(|name| {
                            let time = visible
                                .get(&name)
                                .copied()
                                .flatten()
                                .unwrap_or_else(|| Instant::from(Timestamp::MIN));
                            (name, vec![Some(time)])
                        })
                        .collect(),
                },
                None,
            ),
        };
        QueryBasis {
            snapshot,
            capture: None,
            resume_token,
            await_floor: None,
            snapshot_time: self.snapshot_time,
            current_time: self.current_time,
            timezone: self.timezone.clone(),
            search_path,
        }
    }
}

impl QueryRun {
    fn bound(&self) -> Option<usize> {
        ticket_step::total(&[
            ticket_step::text(self.database.len())?,
            ticket_step::text(self.sql.len())?,
            names_bound(&self.search_path)?,
            ticket_step::text(self.basis.timezone.len())?,
            self.basis.cut.bound()?,
            ticket_step::partition(self.basis.partition.is_some(), size_of::<PartitionSlice>())?,
            self.columns.len(),
            read_filter_bound(self.basis.read_filter.as_ref())?,
        ])
    }
}

impl Inspection {
    fn bound(&self) -> Option<usize> {
        ticket_step::total(&[
            ticket_step::text(self.database.len())?,
            ticket_step::text(self.sql.len())?,
            names_bound(&self.search_path)?,
            self.transaction.as_ref().map_or(0, Bytes::len),
        ])
    }
}

impl TransactionQuery {
    fn bound(&self) -> Option<usize> {
        ticket_step::total(&[
            ticket_step::text(self.sql.len())?,
            names_bound(&self.search_path)?,
            self.transaction.len(),
            self.columns.len(),
            read_filter_bound(self.read_filter.as_ref())?,
        ])
    }
}

impl Cut {
    fn bound(&self) -> Option<usize> {
        match self {
            Self::Snapshot(token) => ticket_step::text(token.len()),
            Self::Exact(_) => Some(size_of::<LogCut>()),
            Self::Visible(databases) =>
                databases.keys().try_fold(0usize, |bytes, name| ticket_step::with_visible(bytes, name.len())),
        }
    }
}

fn names_bound(names: &[String]) -> Option<usize> {
    names.iter().try_fold(8usize, |bytes, name| ticket_step::with_text(bytes, name.len()))
}

/// A size that `ticket_step` answers, refused where no length holds it.
fn allocation(bytes: Option<usize>) -> Result<usize, Status> {
    bytes.ok_or_else(|| invalid("Flight allocation size overflow"))
}

/// Sealing context for encoding and decoding Flight SQL tickets under `SessionStateKeyring`.
pub(crate) struct Binding<'a> {
    pub keyring: &'a SessionStateKeyring,
    pub session: &'a str,
    pub owner: CallerOwner,
    /// Stable principal receipt namespace authenticating cross-node parallel partition tickets.
    pub principal_namespace: [u8; 32],
}

impl Binding<'_> {
    fn session_binding(&self, purpose: &'static str) -> PortableBinding {
        let owner_tag = match self.owner {
            CallerOwner::Anonymous => format!("anon:{}", self.session),
            CallerOwner::Authenticated(id) => format!("auth:{id}:{}", self.session),
        };
        PortableBinding::new(purpose).for_principal(owner_tag)
    }

    fn run_binding() -> PortableBinding {
        PortableBinding::new("flight-ticket-run")
    }

    fn partition_binding(&self) -> PortableBinding { self.partition_binding_under(&evaluation()) }

    /// The slices of one query make one answer, so only a build that evaluates as the issuer does opens a slice.
    fn partition_binding_under(&self, evaluation: &str) -> PortableBinding {
        PortableBinding::new("flight-ticket-partition-run")
            .for_principal(format!("{} {evaluation}", hex_bytes(&self.principal_namespace)))
    }

    fn empty_binding() -> PortableBinding {
        PortableBinding::new("flight-ticket-empty")
    }
}

/// The tables that a build brings to the evaluation of SQL: its time zones, and the Unicode version of its standard library,
/// which decides `UPPER` and `LOWER`. A change of the SQL rules themselves is not in it.
fn evaluation() -> String {
    let (major, minor, update) = char::UNICODE_VERSION;
    format!("tzdb {} unicode {major}.{minor}.{update}", rtdb_value::zone::TZDB.sha256)
}

fn hex_bytes(bytes: &[u8; 32]) -> String {
    bytes.iter()
        .flat_map(|byte| [byte >> 4, byte & 0x0f])
        .filter_map(|nibble| char::from_digit(nibble.into(), 16))
        .collect()
}

const TAG_EMPTY: u8 = 0;
const TAG_RUN: u8 = 1;
const TAG_INSPECT: u8 = 2;
const TAG_TRANSACTION: u8 = 3;
const TAG_PARTITION_RUN: u8 = 4;

#[derive(Serialize, Deserialize)]
struct EmptyPayload;

impl Ticket {
    fn kind(&self) -> TicketKind {
        match self {
            Self::Empty => TicketKind::Empty,
            Self::Run(_) => TicketKind::Run,
            Self::Inspect(_) => TicketKind::Inspect,
            Self::Transaction(_) => TicketKind::Transaction,
            Self::PartitionRun(_) => TicketKind::PartitionRun,
        }
    }

    /// The columns that the answer to this ticket was announced with. An inspection has the same ones always.
    pub fn announced(&self) -> Option<[u8; 32]> {
        if !flight_step::ticket_has_announced_columns(self.kind()) {
            return None;
        }
        match self {
            Self::Run(run) | Self::PartitionRun(run) => Some(run.columns),
            Self::Transaction(query) => Some(query.columns),
            Self::Inspect(_) | Self::Empty => None,
        }
    }

    pub fn empty(keyring: &SessionStateKeyring, memory: &Arc<MemoryBudget>) -> Result<Bytes, Status> {
        let sealed = Sealed::seal(&EmptyPayload, keyring, &Binding::empty_binding(), None).map_err(status)?;
        let mut out = Vec::with_capacity(1 + sealed.as_bytes().len());
        out.push(TAG_EMPTY);
        out.extend_from_slice(sealed.as_bytes());
        let charge = memory.reserve(wire::add(out.capacity(), 64)?).map_err(status)?;
        Ok(wire::retain(out, charge))
    }

    /// Bounds ticket fields excluding independently charged parameter IPC.
    pub fn fields_bound(&self) -> Result<usize, Status> {
        allocation(self.body_bound().and_then(ticket_step::framed))
    }

    fn body_bound(&self) -> Option<usize> {
        match self {
            Self::Empty => Some(0),
            Self::Inspect(inspection) => inspection.bound(),
            Self::Transaction(query) => query.bound(),
            Self::Run(run) | Self::PartitionRun(run) => run.bound(),
        }
    }

    pub fn encode(&self, binding: &Binding<'_>, memory: &Arc<MemoryBudget>) -> Result<Bytes, Status> {
        let (tag, body) = match self {
            Self::Empty => return Self::empty(binding.keyring, memory),
            Self::Run(run) => {
                if run.basis.partition.is_some() {
                    return Err(invalid_ticket());
                }
                validate_run_basis(&run.basis)?;
                (TAG_RUN, Self::seal_payload(run, binding, &Binding::run_binding())?)
            }
            Self::PartitionRun(run) => {
                if !flight_step::partition_run_admitted(run.basis.partition.is_some(), run.basis.exact_cut().is_some()) {
                    return Err(invalid_ticket());
                }
                let slice = run.basis.partition.ok_or_else(invalid_ticket)?;
                slice.validate()?;
                validate_run_basis(&run.basis)?;
                (TAG_PARTITION_RUN, Self::seal_payload(run, binding, &binding.partition_binding())?)
            }
            Self::Inspect(inspection) => (TAG_INSPECT, Self::seal_payload(inspection, binding, &binding.session_binding("flight-ticket-inspect"))?),
            Self::Transaction(query) => {
                validate_transaction_query(query)?;
                (TAG_TRANSACTION, Self::seal_payload(query, binding, &binding.session_binding("flight-ticket-transaction"))?)
            }
        };
        let mut out = Vec::with_capacity(1 + body.len());
        out.push(tag);
        out.extend_from_slice(&body);
        let charge = memory.reserve(wire::add(out.capacity(), 128)?).map_err(status)?;
        Ok(wire::retain(out, charge))
    }

    fn seal_payload<T: Serialize + DeserializeOwned>(payload: &T, binding: &Binding<'_>, scope: &PortableBinding) -> Result<Vec<u8>, Status> {
        Ok(Sealed::seal(payload, binding.keyring, scope, None).map_err(status)?.into_bytes())
    }

    /// Decodes a sealed ticket. `Run` tickets are unbound across sessions in the pool;
    /// `Inspect` and `Transaction` tickets are bound to the issuing session and owner.
    pub fn decode(bytes: &Bytes, binding: &Binding<'_>) -> Result<Self, Status> {
        let (&tag, body) = bytes.split_first().ok_or_else(invalid_ticket)?;
        match flight_step::ticket_tag_kind(tag).ok_or_else(invalid_ticket)? {
            TicketKind::Empty => decode_empty_ticket(body, binding),
            TicketKind::Run => decode_run_ticket(body, binding),
            TicketKind::PartitionRun => decode_partition_run_ticket(body, binding),
            TicketKind::Inspect => decode_inspect_ticket(body, binding),
            TicketKind::Transaction => decode_transaction_ticket(body, binding),
        }
    }
}

fn decode_empty_ticket(body: &[u8], binding: &Binding<'_>) -> Result<Ticket, Status> {
    let sealed = Sealed::<EmptyPayload>::from_bytes(body.to_vec());
    let _ = sealed.open(binding.keyring, &Binding::empty_binding()).map_err(|_| invalid_ticket())?;
    Ok(Ticket::Empty)
}

fn decode_run_ticket(body: &[u8], binding: &Binding<'_>) -> Result<Ticket, Status> {
    let sealed = Sealed::<QueryRun>::from_bytes(body.to_vec());
    let run = sealed.open(binding.keyring, &Binding::run_binding()).map_err(|_| invalid_ticket())?;
    if run.basis.partition.is_some() { return Err(invalid_ticket()); }
    rtdb_value::zone::ZoneId::parse(&run.basis.timezone).map_err(|_| invalid_ticket())?;
    validate_run_basis(&run.basis)?;
    Ok(Ticket::Run(run))
}

fn decode_partition_run_ticket(body: &[u8], binding: &Binding<'_>) -> Result<Ticket, Status> {
    let sealed = Sealed::<QueryRun>::from_bytes(body.to_vec());
    let run = sealed.open(binding.keyring, &binding.partition_binding()).map_err(|_| invalid_ticket())?;
    rtdb_value::zone::ZoneId::parse(&run.basis.timezone).map_err(|_| invalid_ticket())?;
    if !flight_step::partition_run_admitted(run.basis.partition.is_some(), run.basis.exact_cut().is_some()) {
        return Err(invalid_ticket());
    }
    let slice = run.basis.partition.ok_or_else(invalid_ticket)?;
    slice.validate()?;
    validate_run_basis(&run.basis)?;
    Ok(Ticket::PartitionRun(run))
}

fn decode_inspect_ticket(body: &[u8], binding: &Binding<'_>) -> Result<Ticket, Status> {
    let sealed = Sealed::<Inspection>::from_bytes(body.to_vec());
    let inspection = sealed
        .open(binding.keyring, &binding.session_binding("flight-ticket-inspect"))
        .map_err(|_| Status::not_found("unknown query ticket"))?;
    Ok(Ticket::Inspect(inspection))
}

fn decode_transaction_ticket(body: &[u8], binding: &Binding<'_>) -> Result<Ticket, Status> {
    let query = Sealed::<TransactionQuery>::from_bytes(body.to_vec())
        .open(binding.keyring, &binding.session_binding("flight-ticket-transaction"))
        .map_err(|_| Status::not_found("unknown query ticket"))?;
    validate_transaction_query(&query)?;
    Ok(Ticket::Transaction(query))
}

pub(crate) fn invalid_ticket() -> Status {
    status(Anomaly::from_code(INVALID_TICKET_CODE, "invalid ticket"))
}

/// Parses an `x-rtdb-cut` header of the exact form `<32-lower-hex-database-id>:<u64-position>`.
pub fn parse_cut_header(value: &str) -> rtdb_value::error::Result<LogCut> {
    let invalid = || {
        Anomaly::from_code(
            crate::errors::INVALID_CUT_HEADER,
            "x-rtdb-cut must have format <32-lower-hex-database-id>:<u64-position>",
        )
    };
    let (db_hex, pos_str) = value.split_once(':').ok_or_else(invalid)?;
    if !flight_step::cut_header_shape_valid(db_hex.len(), !pos_str.is_empty(), pos_str.bytes().all(|b| b.is_ascii_digit())) {
        return Err(invalid());
    }
    let hex_nibble = |b: u8| flight_step::lower_hex_nibble(b).ok_or_else(invalid);
    let (pairs, _) = db_hex.as_bytes().as_chunks::<2>();
    let mut db_id = [0u8; 16];
    for (byte, [hi, lo]) in db_id.iter_mut().zip(pairs) {
        *byte = (hex_nibble(*hi)? << 4) | hex_nibble(*lo)?;
    }
    let position = pos_str.parse::<u64>().map_err(|_| invalid())?;
    Ok(LogCut::new(db_id, position))
}

fn is_valid_read_filter_bytes(bytes: &[u8]) -> bool {
    flight_step::read_filter_label_valid(bytes.len())
}

fn validate_read_filter_set(labels: &BTreeSet<Vec<u8>>) -> bool {
    flight_step::read_filter_set_valid(labels.len(), labels.iter().all(|label| is_valid_read_filter_bytes(label)))
}

fn read_filter_bound(labels: Option<&BTreeSet<Vec<u8>>>) -> Option<usize> {
    labels.map_or(Some(0), |set| {
        set.iter().try_fold(8usize, |bytes, label| ticket_step::with_text(bytes, label.len()))
    })
}

fn validate_run_basis(basis: &TicketBasis) -> Result<(), Status> {
    let valid_at_ok = basis.valid_at.is_none_or(|ts| Interval::at(ts).is_ok());
    let read_filter_ok = basis.read_filter.as_ref().is_none_or(validate_read_filter_set);
    if !flight_step::run_basis_valid(
        basis.valid_at.is_some(),
        valid_at_ok,
        basis.valid_range.is_some(),
        basis.read_filter.is_some(),
        read_filter_ok,
        basis.reader_scope_digest.is_some(),
    ) {
        return Err(invalid_ticket());
    }
    Ok(())
}

fn validate_transaction_query(query: &TransactionQuery) -> Result<(), Status> {
    let valid_at_ok = query.valid_at.is_none_or(|ts| Interval::at(ts).is_ok());
    let read_filter_ok = query.read_filter.as_ref().is_none_or(validate_read_filter_set);
    if !flight_step::transaction_query_valid(
        query.valid_at.is_some(),
        valid_at_ok,
        query.read_filter.is_some(),
        read_filter_ok,
    ) {
        return Err(invalid_ticket());
    }
    Ok(())
}

fn parse_signed_micros(value: &str, code: Code, message: &'static str) -> rtdb_value::error::Result<Timestamp> {
    let invalid = || Anomaly::from_code(code, message);
    let digits = value.strip_prefix('-').unwrap_or(value);
    if !ticket_step::is_decimal(digits.len(), digits.bytes().all(|b| b.is_ascii_digit())) {
        return Err(invalid());
    }
    let micros = value.parse::<i64>().map_err(|_| invalid())?;
    Ok(Timestamp(micros))
}

/// Parses an optional `x-rtdb-valid-at` header as a signed decimal `i64` epoch microsecond timestamp.
pub fn parse_valid_at_header(value: &str) -> rtdb_value::error::Result<Timestamp> {
    let ts = parse_signed_micros(
        value,
        crate::errors::INVALID_VALID_AT_HEADER,
        "x-rtdb-valid-at must be a signed decimal i64 epoch microsecond timestamp",
    )?;
    Interval::at(ts).map_err(|_| {
        Anomaly::from_code(
            crate::errors::INVALID_VALID_AT_HEADER,
            "x-rtdb-valid-at must be a signed decimal i64 epoch microsecond timestamp",
        )
    })?;
    Ok(ts)
}

/// Parses an optional `x-rtdb-valid-from` header as a signed decimal `i64` epoch microsecond timestamp.
pub fn parse_valid_from_header(value: &str) -> rtdb_value::error::Result<Timestamp> {
    parse_signed_micros(
        value,
        crate::errors::INVALID_VALID_TIME_RANGE_HEADER,
        "x-rtdb-valid-from must be a signed decimal i64 epoch microsecond timestamp",
    )
}

/// Parses an optional `x-rtdb-valid-to` header as a signed decimal `i64` epoch microsecond timestamp.
pub fn parse_valid_to_header(value: &str) -> rtdb_value::error::Result<Timestamp> {
    parse_signed_micros(
        value,
        crate::errors::INVALID_VALID_TIME_RANGE_HEADER,
        "x-rtdb-valid-to must be a signed decimal i64 epoch microsecond timestamp",
    )
}

/// Parses an optional `x-rtdb-read-filter` header as a non-empty comma-separated list of
/// lowercase hex-encoded physical label bytes, bounded to [`MAX_READ_FILTER_ENTRIES`].
pub fn parse_read_filter_header(value: &str) -> rtdb_value::error::Result<BTreeSet<Vec<u8>>> {
    if value.is_empty() {
        return Err(invalid_read_filter());
    }
    let mut labels = BTreeSet::new();
    for (index, segment) in value.split(',').enumerate() {
        labels.insert(decode_read_filter_segment(index + 1, segment)?);
    }
    if labels.is_empty() {
        return Err(invalid_read_filter());
    }
    Ok(labels)
}

fn invalid_read_filter() -> Anomaly {
    Anomaly::from_code(
        crate::errors::INVALID_READ_FILTER_HEADER,
        "x-rtdb-read-filter must be a non-empty comma-separated list of lowercase hex labels",
    )
}

fn decode_read_filter_segment(count: usize, segment: &str) -> rtdb_value::error::Result<Vec<u8>> {
    let all_hex = segment.bytes().all(|b| flight_step::lower_hex_nibble(b).is_some());
    if !flight_step::read_filter_hex_segment_valid(count, segment.len(), all_hex) {
        return Err(invalid_read_filter());
    }
    let mut label = Vec::with_capacity(segment.len() / 2);
    for pair in segment.as_bytes().as_chunks::<2>().0 {
        let digits = std::str::from_utf8(pair).map_err(|_| invalid_read_filter())?;
        label.push(u8::from_str_radix(digits, 16).map_err(|_| invalid_read_filter())?);
    }
    Ok(label)
}

fn build_valid_range(
    valid_at: Option<Timestamp>,
    valid_from: Option<Timestamp>,
    valid_to: Option<Timestamp>,
) -> Result<Option<Interval>, Status> {
    if !flight_step::valid_time_headers_compatible(valid_at.is_some(), valid_from.is_some(), valid_to.is_some()) {
        return Err(status(Anomaly::from_code(
            crate::errors::INVALID_VALID_TIME_RANGE_HEADER,
            "x-rtdb-valid-at cannot be combined with x-rtdb-valid-from or x-rtdb-valid-to",
        )));
    }
    if !ticket_step::states_range(valid_from.is_some(), valid_to.is_some()) {
        return Ok(None);
    }
    let from = valid_from.unwrap_or(Timestamp::MIN);
    let to = valid_to.unwrap_or(Timestamp::MAX);
    Interval::new(from, to).map(Some).map_err(|_| {
        status(Anomaly::from_code(
            crate::errors::INVALID_VALID_TIME_RANGE_HEADER,
            "x-rtdb-valid-from must not exceed x-rtdb-valid-to",
        ))
    })
}

/// Request-scoped read hints extracted from Flight SQL metadata headers on `GetFlightInfo` / `GetSchema`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct FlightReadHints {
    pub exact_cut: Option<LogCut>,
    pub valid_at: Option<Timestamp>,
    pub valid_range: Option<Interval>,
    pub read_filter: Option<BTreeSet<Vec<u8>>>,
}

impl FlightReadHints {
    pub fn from_metadata(metadata: &tonic::metadata::MetadataMap) -> Result<Self, Status> {
        let exact_cut = single_ascii_header(metadata, crate::CUT_HEADER, crate::errors::INVALID_CUT_HEADER)?
            .map(parse_cut_header).transpose().map_err(status)?;
        let valid_at = single_ascii_header(metadata, crate::VALID_AT_HEADER, crate::errors::INVALID_VALID_AT_HEADER)?
            .map(parse_valid_at_header).transpose().map_err(status)?;
        let valid_from = single_ascii_header(metadata, crate::VALID_FROM_HEADER, crate::errors::INVALID_VALID_TIME_RANGE_HEADER)?
            .map(parse_valid_from_header).transpose().map_err(status)?;
        let valid_to = single_ascii_header(metadata, crate::VALID_TO_HEADER, crate::errors::INVALID_VALID_TIME_RANGE_HEADER)?
            .map(parse_valid_to_header).transpose().map_err(status)?;
        let valid_range = build_valid_range(valid_at, valid_from, valid_to)?;
        let read_filter = single_ascii_header(metadata, crate::READ_FILTER_HEADER, crate::errors::INVALID_READ_FILTER_HEADER)?
            .map(parse_read_filter_header).transpose().map_err(status)?;
        Ok(Self { exact_cut, valid_at, valid_range, read_filter })
    }

    pub fn reject_for_control(&self) -> Result<(), Status> {
        if self.exact_cut.is_some() {
            return Err(status(Anomaly::from_code(
                crate::errors::INVALID_CUT_HEADER,
                "x-rtdb-cut only supports read queries",
            )));
        }
        if self.valid_at.is_some() {
            return Err(status(Anomaly::from_code(
                crate::errors::INVALID_VALID_AT_HEADER,
                "x-rtdb-valid-at only supports read queries",
            )));
        }
        if self.valid_range.is_some() {
            return Err(status(Anomaly::from_code(
                crate::errors::INVALID_VALID_TIME_RANGE_HEADER,
                "x-rtdb-valid-from and x-rtdb-valid-to only support read queries",
            )));
        }
        if self.read_filter.is_some() {
            return Err(status(Anomaly::from_code(
                crate::errors::INVALID_READ_FILTER_HEADER,
                "x-rtdb-read-filter only supports read queries",
            )));
        }
        Ok(())
    }

    pub fn reject_for_dml(&self) -> Result<(), Status> {
        if self.exact_cut.is_some() {
            return Err(status(Anomaly::from_code(
                crate::errors::INVALID_CUT_HEADER,
                "x-rtdb-cut cannot be used with DML statements",
            )));
        }
        if self.valid_at.is_some() {
            return Err(status(Anomaly::from_code(
                crate::errors::INVALID_VALID_AT_HEADER,
                "x-rtdb-valid-at cannot be used with DML statements",
            )));
        }
        if self.valid_range.is_some() {
            return Err(status(Anomaly::from_code(
                crate::errors::INVALID_VALID_TIME_RANGE_HEADER,
                "x-rtdb-valid-from and x-rtdb-valid-to cannot be used with DML statements",
            )));
        }
        if self.read_filter.is_some() {
            return Err(status(Anomaly::from_code(
                crate::errors::INVALID_READ_FILTER_HEADER,
                "x-rtdb-read-filter cannot be used with DML statements",
            )));
        }
        Ok(())
    }

    pub fn reject_for_transaction(&self) -> Result<(), Status> {
        if self.exact_cut.is_some() {
            return Err(status(Anomaly::from_code(
                crate::errors::INVALID_CUT_HEADER,
                "x-rtdb-cut cannot be combined with a transaction query",
            )));
        }
        if self.valid_range.is_some() {
            return Err(status(Anomaly::from_code(
                crate::errors::INVALID_VALID_TIME_RANGE_HEADER,
                "x-rtdb-valid-from and x-rtdb-valid-to cannot be combined with a transaction query",
            )));
        }
        Ok(())
    }
}

fn single_ascii_header<'a>(
    metadata: &'a tonic::metadata::MetadataMap,
    name: &'static str,
    code: Code,
) -> Result<Option<&'a str>, Status> {
    let mut values = metadata.get_all(name).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(status(Anomaly::from_code(
            code,
            format!("Duplicate {name} header is not permitted"),
        )));
    }
    let text = first
        .to_str()
        .map_err(|_| status(Anomaly::from_code(code, format!("Non-ASCII {name} header value"))))?;
    Ok(Some(text))
}

pub(crate) fn timestamp(time: Timestamp) -> Result<String, Status> {
    rtdb_value::instant_text::Instant::from(time).to_iso_string().map_err(status)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_session::portable::SessionStateKey;
    use uuid::Uuid;

    fn binding<'a>(session: &'a str, owner: CallerOwner, keyring: &'a SessionStateKeyring) -> Binding<'a> {
        Binding { keyring, session, owner, principal_namespace: [0x01; 32] }
    }

    fn principal_binding<'a>(
        session: &'a str, owner: CallerOwner, principal_namespace: [u8; 32], keyring: &'a SessionStateKeyring,
    ) -> Binding<'a> {
        Binding { keyring, session, owner, principal_namespace }
    }

    fn run(cut: Cut, params: Option<Bytes>) -> Ticket {
        Ticket::Run(QueryRun {
            database: "rtdb".into(),
            sql: "SELECT ?".into(),
            search_path: vec!["public".into(), "other".into()],
            basis: TicketBasis {
                current_time: Instant::new(-1, 999_999_999).unwrap(),
                timezone: "Europe/Paris".into(),
                snapshot_time: Some(Timestamp(-1)),
                valid_at: None,
                valid_range: None,
                cut,
                partition: None,
                read_filter: None,
                reader_scope_digest: None,
            },
            params,
            columns: [0xcc; 32],
        })
    }

    #[test]
    fn sealed_run_ticket_round_trips_across_sessions_and_key_rotation() {
        let memory = MemoryBudget::new(1 << 20);
        let k1 = SessionStateKey::new(1, [0x11; 32]);
        let k2 = SessionStateKey::new(2, [0x22; 32]);
        let old_ring = SessionStateKeyring::new(k1.clone());
        let rotated = SessionStateKeyring::new(k2).with_previous(k1);
        let owner = CallerOwner::Authenticated(Uuid::from_bytes([7; 16]));
        let issuer = binding("session-a", owner, &old_ring);
        let redeemer = binding("session-b", CallerOwner::Anonymous, &rotated);

        let instant = Instant::new(1, 234_567_001).unwrap();
        let cut = Cut::Visible(BTreeMap::from([("empty".to_owned(), None), ("rtdb".to_owned(), Some(instant))]));
        let params = Bytes::from_static(b"\xff\x00\x83\x59");
        {
            let encoded = run(cut, Some(params.clone())).encode(&issuer, &memory).unwrap();
            let Ok(Ticket::Run(decoded)) = Ticket::decode(&encoded, &redeemer) else { panic!("run ticket") };
            assert_eq!((decoded.database.as_str(), decoded.sql.as_str()), ("rtdb", "SELECT ?"));
            assert_eq!(decoded.search_path, ["public", "other"]);
            assert_eq!(decoded.params, Some(params));
            let Cut::Visible(cut) = &decoded.basis.cut else { panic!("visible cut") };
            assert_eq!((cut["empty"], cut["rtdb"]), (None, Some(instant)));
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn sealed_inspection_ticket_is_session_bound_and_rejects_other_sessions_or_tampering() {
        let memory = MemoryBudget::new(1 << 20);
        let ring = SessionStateKeyring::new(SessionStateKey::new(1, [0x55; 32]));
        let other_ring = SessionStateKeyring::new(SessionStateKey::new(1, [0x66; 32]));
        let owner = CallerOwner::Authenticated(Uuid::from_bytes([7; 16]));
        let signer = binding("session", owner, &ring);

        let inspection = Inspection {
            database: "rtdb".into(),
            transaction: Some(Bytes::from_static(b"tx-handle")),
            sql: "SHOW search_path".into(),
            search_path: vec!["public".into()],
        };
        let encoded = Ticket::Inspect(inspection.clone()).encode(&signer, &memory).unwrap();
        let Ok(Ticket::Inspect(decoded)) = Ticket::decode(&encoded, &signer) else { panic!("inspect ticket") };
        assert_eq!(decoded, inspection);

        for other in [
            binding("other", owner, &ring),
            binding("session", CallerOwner::Anonymous, &ring),
            binding("session", owner, &other_ring),
        ] {
            assert_eq!(Ticket::decode(&encoded, &other).err().unwrap().code(), tonic::Code::NotFound);
        }

        let mut tampered = encoded.to_vec();
        let last = tampered.len() - 1;
        tampered[last] ^= 0xFF;
        assert_eq!(Ticket::decode(&Bytes::from(tampered), &signer).err().unwrap().code(), tonic::Code::NotFound);
    }

    #[test]
    fn legacy_unsealed_json_tickets_are_refused() {
        let ring = SessionStateKeyring::new(SessionStateKey::new(1, [0x11; 32]));
        let signer = binding("session", CallerOwner::Anonymous, &ring);
        let legacy = Bytes::from_static(br#"{"type":"empty"}"#);
        let error = Ticket::decode(&legacy, &signer).err().unwrap();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn parallel_partition_tickets_round_trip_across_stateless_readers_for_same_principal_and_key_rotation() {
        let memory = MemoryBudget::new(1 << 20);
        let k1 = SessionStateKey::new(1, [0x31; 32]);
        let k2 = SessionStateKey::new(2, [0x32; 32]);
        let issuer_ring = SessionStateKeyring::new(k1.clone());
        let reader_ring = SessionStateKeyring::new(k2).with_previous(k1);
        let principal_a = [0xaa; 32];
        let cut = LogCut::new([0x0b; 16], 42);
        let erase_digest = [0xee; 32];
        let scope_digest = [0xcc; 32];

        let issuer = principal_binding("coord-session", CallerOwner::Authenticated(Uuid::from_bytes([1; 16])), principal_a, &issuer_ring);
        let reader = principal_binding("reader-session", CallerOwner::Authenticated(Uuid::from_bytes([2; 16])), principal_a, &reader_ring);

        let slices = PartitionSlice::disjoint_slices(4, erase_digest).unwrap();
        assert_eq!(slices.len(), 4);
        assert_eq!(slices[0].iid_range.unwrap().start, rtdb_storage_encoding::id::Iid::MIN);
        assert_eq!(slices[3].iid_range.unwrap().end, rtdb_storage_encoding::id::Iid::MAX);

        for slice in slices {
            let ticket = Ticket::PartitionRun(QueryRun {
                database: "analytics".into(),
                sql: "SELECT _id, amount FROM orders".into(),
                search_path: vec!["public".into()],
                basis: TicketBasis {
                    current_time: Instant::new(100, 0).unwrap(),
                    timezone: "UTC".into(),
                    snapshot_time: None,
                    valid_at: Some(Timestamp(1_700_000_000_000_000)),
                    valid_range: None,
                    cut: Cut::Exact(cut),
                    partition: Some(slice),
                    read_filter: None,
                    reader_scope_digest: Some(scope_digest),
                },
                params: None,
                columns: [0xcc; 32],
            });
            let encoded = ticket.encode(&issuer, &memory).unwrap();
            let Ok(Ticket::PartitionRun(decoded)) = Ticket::decode(&encoded, &reader) else {
                panic!("expected PartitionRun ticket");
            };
            assert_eq!(decoded.basis.exact_cut(), Some(cut));
            assert_eq!(decoded.basis.valid_at, Some(Timestamp(1_700_000_000_000_000)));
            assert_eq!(decoded.basis.partition, Some(slice));
            assert_eq!(decoded.basis.reader_scope_digest, Some(scope_digest));
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn partition_ticket_refuses_tampering_wrong_key_cross_principal_replay_and_out_of_bounds_slices() {
        let memory = MemoryBudget::new(1 << 20);
        let ring = SessionStateKeyring::new(SessionStateKey::new(1, [0x44; 32]));
        let other_ring = SessionStateKeyring::new(SessionStateKey::new(1, [0x99; 32]));
        let principal_a = [0x11; 32];
        let principal_b = [0x22; 32];
        let owner = CallerOwner::Authenticated(Uuid::from_bytes([7; 16]));
        let issuer = principal_binding("s1", owner, principal_a, &ring);
        let cut = LogCut::new([0x0c; 16], 10);
        let slice = PartitionSlice::disjoint_slices(2, [0xdd; 32]).unwrap()[0];

        let run = QueryRun {
            database: "analytics".into(),
            sql: "SELECT * FROM events".into(),
            search_path: vec!["public".into()],
            basis: TicketBasis {
                current_time: Instant::new(10, 0).unwrap(),
                timezone: "UTC".into(),
                snapshot_time: None,
                valid_at: None,
                valid_range: None,
                cut: Cut::Exact(cut),
                partition: Some(slice),
                read_filter: None,
                reader_scope_digest: Some([0x55; 32]),
            },
            params: None,
            columns: [0xcc; 32],
        };

        // A slice that a build with other tables issued is refused.
        let mut foreign = vec![TAG_PARTITION_RUN];
        foreign.extend(Ticket::seal_payload(&run, &issuer, &issuer.partition_binding_under("tzdb of another build")).unwrap());
        let refused = Ticket::decode(&Bytes::from(foreign), &issuer).err().unwrap();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);

        // Sealing a partitioned QueryRun under unbound Ticket::Run is refused.
        assert_eq!(Ticket::Run(run.clone()).encode(&issuer, &memory).unwrap_err().code(), tonic::Code::InvalidArgument);

        let encoded = Ticket::PartitionRun(run.clone()).encode(&issuer, &memory).unwrap();

        // Cross-principal replay is cryptographically refused.
        let other_principal = principal_binding("s2", owner, principal_b, &ring);
        assert_eq!(Ticket::decode(&encoded, &other_principal).err().unwrap().code(), tonic::Code::InvalidArgument);

        // Wrong keyring is refused.
        let wrong_ring = principal_binding("s1", owner, principal_a, &other_ring);
        assert_eq!(Ticket::decode(&encoded, &wrong_ring).err().unwrap().code(), tonic::Code::InvalidArgument);

        // Ciphertext tampering is refused.
        let mut tampered = encoded.to_vec();
        let last = tampered.len() - 1;
        tampered[last] ^= 0x55;
        assert_eq!(Ticket::decode(&Bytes::from(tampered), &issuer).err().unwrap().code(), tonic::Code::InvalidArgument);

        // Downgrading tag from TAG_PARTITION_RUN to TAG_RUN is refused.
        let mut downgraded = encoded.to_vec();
        downgraded[0] = TAG_RUN;
        assert_eq!(Ticket::decode(&Bytes::from(downgraded), &issuer).err().unwrap().code(), tonic::Code::InvalidArgument);

        // Out-of-bounds slices and non-Exact cuts are refused on encode.
        for bad_slice in [
            PartitionSlice { index: 0, count: 0, iid_range: None, erase_mask_digest: [0; 32] },
            PartitionSlice { index: 2, count: 2, iid_range: None, erase_mask_digest: [0; 32] },
            PartitionSlice {
                index: 0,
                count: 2,
                iid_range: Some(IidRange { start: rtdb_storage_encoding::id::Iid([9; 16]), end: rtdb_storage_encoding::id::Iid([1; 16]) }),
                erase_mask_digest: [0; 32],
            },
        ] {
            let mut bad_run = run.clone();
            bad_run.basis.partition = Some(bad_slice);
            assert_eq!(Ticket::PartitionRun(bad_run).encode(&issuer, &memory).unwrap_err().code(), tonic::Code::InvalidArgument);
        }

        let mut no_exact_cut = run;
        no_exact_cut.basis.cut = Cut::Snapshot("tok".into());
        assert_eq!(Ticket::PartitionRun(no_exact_cut).encode(&issuer, &memory).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn cut_and_valid_at_headers_parse_strictly_and_reject_malformed_values() {
        let cut = parse_cut_header("0123456789abcdef0123456789abcdef:42").unwrap();
        assert_eq!(
            cut,
            LogCut::new(
                [0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef],
                42,
            )
        );
        assert_eq!(
            parse_cut_header("00000000000000000000000000000000:0").unwrap(),
            LogCut::new([0; 16], 0),
        );
        assert_eq!(
            parse_cut_header("ffffffffffffffffffffffffffffffff:18446744073709551615").unwrap(),
            LogCut::new([0xff; 16], u64::MAX),
        );
        for bad_cut in [
            "",
            "0123456789abcdef0123456789abcdef",
            "0123456789abcdef0123456789abcdef:",
            "0123456789ABCDEF0123456789abcdef:42",
            "01234567-89ab-cdef-0123-456789abcdef:42",
            "0123456789abcdef:42",
            " 0123456789abcdef0123456789abcdef:42",
            "0123456789abcdef0123456789abcdef:42 ",
            "0123456789abcdef0123456789abcdef:-1",
            "0123456789abcdef0123456789abcdef:+1",
            "0123456789abcdef0123456789abcdef:42:0",
            "0123456789abcdef0123456789abcdef:18446744073709551616",
            "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz:1",
        ] {
            assert_eq!(
                parse_cut_header(bad_cut).unwrap_err().code,
                crate::errors::INVALID_CUT_HEADER,
                "expected invalid cut for {bad_cut:?}",
            );
        }

        assert_eq!(parse_valid_at_header("0").unwrap(), Timestamp(0));
        assert_eq!(parse_valid_at_header("1700000000000000").unwrap(), Timestamp(1_700_000_000_000_000));
        assert_eq!(parse_valid_at_header("-1000000").unwrap(), Timestamp(-1_000_000));
        assert_eq!(parse_valid_at_header(&i64::MIN.to_string()).unwrap(), Timestamp(i64::MIN));
        for bad_valid in [
            "",
            "-",
            "+100",
            " 100",
            "100 ",
            "12.34",
            "abc",
            "9223372036854775807", // Timestamp::MAX has no next()
            "9223372036854775808",
            "-9223372036854775809",
        ] {
            assert_eq!(
                parse_valid_at_header(bad_valid).unwrap_err().code,
                crate::errors::INVALID_VALID_AT_HEADER,
                "expected invalid valid-at for {bad_valid:?}",
            );
        }

        // Metadata extraction rejects duplicate headers cleanly.
        let mut meta = tonic::metadata::MetadataMap::new();
        meta.insert(crate::CUT_HEADER, "0123456789abcdef0123456789abcdef:7".parse().unwrap());
        meta.insert(crate::VALID_AT_HEADER, "123456".parse().unwrap());
        let hints = FlightReadHints::from_metadata(&meta).unwrap();
        assert_eq!(hints.exact_cut, Some(LogCut::new([0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef], 7)));
        assert_eq!(hints.valid_at, Some(Timestamp(123_456)));

        meta.append(crate::CUT_HEADER, "0123456789abcdef0123456789abcdef:8".parse().unwrap());
        assert_eq!(FlightReadHints::from_metadata(&meta).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn read_filter_and_valid_time_range_headers_parse_strictly_and_reject_invalid_combinations() {
        let parsed = parse_read_filter_header("610062,2c,ff").unwrap();
        assert_eq!(
            parsed,
            BTreeSet::from([
                b"a\0b".to_vec(),
                vec![44],
                vec![255],
            ]),
        );
        // Duplicate entries within one header canonicalize cleanly while raw count stays bounded.
        assert_eq!(
            parse_read_filter_header("74656e616e743a61,74656e616e743a61").unwrap(),
            BTreeSet::from([b"tenant:a".to_vec()]),
        );
        // Exactly MAX_READ_FILTER_ENTRIES succeeds; MAX_READ_FILTER_ENTRIES + 1 fails.
        let at_limit = (0..MAX_READ_FILTER_ENTRIES)
            .map(|i| format!("{i:04x}"))
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(parse_read_filter_header(&at_limit).unwrap().len(), MAX_READ_FILTER_ENTRIES);
        let over_limit = (0..=MAX_READ_FILTER_ENTRIES)
            .map(|i| format!("{i:04x}"))
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(
            parse_read_filter_header(&over_limit).unwrap_err().code,
            crate::errors::INVALID_READ_FILTER_HEADER,
        );
        let oversized_label = "a".repeat(2 * MAX_READ_FILTER_LABEL_BYTES + 2);
        for bad_scope in [
            "",
            ",",
            "AA", "abc", "tenant:a", "00,",
            ",tenant:a",
            "tenant:a,,tenant:b",
            " tenant:a",
            "tenant:a ",
            "tenant:a, tenant:b",
            "tenant:*",
            "tenant a",
            "tenant;drop",
            "tenant'a",
            "tenant\\a",
            &oversized_label,
        ] {
            assert_eq!(
                parse_read_filter_header(bad_scope).unwrap_err().code,
                crate::errors::INVALID_READ_FILTER_HEADER,
                "expected an invalid read filter for {bad_scope:?}",
            );
        }

        // Duplicate x-rtdb-read-filter headers are rejected.
        let mut dup_scope = tonic::metadata::MetadataMap::new();
        dup_scope.insert(crate::READ_FILTER_HEADER, "61".parse().unwrap());
        dup_scope.append(crate::READ_FILTER_HEADER, "62".parse().unwrap());
        assert_eq!(
            FlightReadHints::from_metadata(&dup_scope).unwrap_err().code(),
            tonic::Code::InvalidArgument,
        );

        // Valid-time range headers parse strictly, including negative pre-1970 timestamps.
        assert_eq!(parse_valid_from_header("-1577836800000000").unwrap(), Timestamp(-1_577_836_800_000_000));
        assert_eq!(parse_valid_to_header("1700000000000000").unwrap(), Timestamp(1_700_000_000_000_000));
        for bad_ts in ["", "-", "+10", " 10", "10 ", "1.5", "abc", "9223372036854775808", "-9223372036854775809"] {
            assert_eq!(
                parse_valid_from_header(bad_ts).unwrap_err().code,
                crate::errors::INVALID_VALID_TIME_RANGE_HEADER,
            );
            assert_eq!(
                parse_valid_to_header(bad_ts).unwrap_err().code,
                crate::errors::INVALID_VALID_TIME_RANGE_HEADER,
            );
        }

        // Full [from, to), half-open [from, MAX), and half-open [MIN, to) windows.
        let mut meta = tonic::metadata::MetadataMap::new();
        meta.insert(crate::VALID_FROM_HEADER, "-1000".parse().unwrap());
        meta.insert(crate::VALID_TO_HEADER, "2000".parse().unwrap());
        meta.insert(crate::READ_FILTER_HEADER, "74656e616e743a61,74656e616e743a62".parse().unwrap());
        let hints = FlightReadHints::from_metadata(&meta).unwrap();
        assert_eq!(hints.valid_at, None);
        assert_eq!(hints.valid_range, Some(Interval::from_micros(-1000, 2000).unwrap()));
        assert_eq!(
            hints.read_filter,
            Some(BTreeSet::from([b"tenant:a".to_vec(), b"tenant:b".to_vec()])),
        );
        assert_eq!(hints.reject_for_transaction().unwrap_err().code(), tonic::Code::InvalidArgument);
        assert_eq!(hints.reject_for_dml().unwrap_err().code(), tonic::Code::InvalidArgument);
        assert_eq!(hints.reject_for_control().unwrap_err().code(), tonic::Code::InvalidArgument);

        let mut from_only = tonic::metadata::MetadataMap::new();
        from_only.insert(crate::VALID_FROM_HEADER, "500".parse().unwrap());
        assert_eq!(
            FlightReadHints::from_metadata(&from_only).unwrap().valid_range,
            Some(Interval::new(Timestamp(500), Timestamp::MAX).unwrap()),
        );

        let mut to_only = tonic::metadata::MetadataMap::new();
        to_only.insert(crate::VALID_TO_HEADER, "500".parse().unwrap());
        assert_eq!(
            FlightReadHints::from_metadata(&to_only).unwrap().valid_range,
            Some(Interval::new(Timestamp::MIN, Timestamp(500)).unwrap()),
        );

        // Inverted range (valid_from > valid_to) is refused with InvalidArgument.
        let mut inverted = tonic::metadata::MetadataMap::new();
        inverted.insert(crate::VALID_FROM_HEADER, "2000".parse().unwrap());
        inverted.insert(crate::VALID_TO_HEADER, "1000".parse().unwrap());
        assert_eq!(
            FlightReadHints::from_metadata(&inverted).unwrap_err().code(),
            tonic::Code::InvalidArgument,
        );

        // Combining x-rtdb-valid-at with x-rtdb-valid-from or x-rtdb-valid-to is refused.
        for pair in [
            vec![(crate::VALID_AT_HEADER, "100"), (crate::VALID_FROM_HEADER, "50")],
            vec![(crate::VALID_AT_HEADER, "100"), (crate::VALID_TO_HEADER, "150")],
            vec![
                (crate::VALID_AT_HEADER, "100"),
                (crate::VALID_FROM_HEADER, "50"),
                (crate::VALID_TO_HEADER, "150"),
            ],
        ] {
            let mut conflict = tonic::metadata::MetadataMap::new();
            for (k, v) in pair {
                conflict.insert(k, v.parse().unwrap());
            }
            assert_eq!(
                FlightReadHints::from_metadata(&conflict).unwrap_err().code(),
                tonic::Code::InvalidArgument,
            );
        }

        // Duplicate x-rtdb-valid-from / x-rtdb-valid-to headers are refused.
        let mut dup_from = tonic::metadata::MetadataMap::new();
        dup_from.insert(crate::VALID_FROM_HEADER, "10".parse().unwrap());
        dup_from.append(crate::VALID_FROM_HEADER, "20".parse().unwrap());
        assert_eq!(
            FlightReadHints::from_metadata(&dup_from).unwrap_err().code(),
            tonic::Code::InvalidArgument,
        );
    }

    #[test]
    fn ticket_encode_rejects_conflicting_valid_time_or_uncommitted_read_filter() {
        let memory = MemoryBudget::new(1 << 20);
        let ring = SessionStateKeyring::new(SessionStateKey::new(1, [0x44; 32]));
        let signer = principal_binding("s1", CallerOwner::Anonymous, [0x11; 32], &ring);
        let cut = LogCut::new([0x0c; 16], 10);
        let slice = PartitionSlice::disjoint_slices(2, [0xdd; 32]).unwrap()[0];

        let mut conflict = QueryRun {
            database: "analytics".into(),
            sql: "SELECT * FROM events".into(),
            search_path: vec!["public".into()],
            basis: TicketBasis {
                current_time: Instant::new(10, 0).unwrap(),
                timezone: "UTC".into(),
                snapshot_time: None,
                valid_at: Some(Timestamp(100)),
                valid_range: Some(Interval::from_micros(50, 150).unwrap()),
                cut: Cut::Exact(cut),
                partition: Some(slice),
                read_filter: None,
                reader_scope_digest: Some([0x55; 32]),
            },
            params: None,
            columns: [0xcc; 32],
        };
        assert_eq!(
            Ticket::PartitionRun(conflict.clone()).encode(&signer, &memory).unwrap_err().code(),
            tonic::Code::InvalidArgument,
        );

        // Carrying read_filter without committing reader_scope_digest is refused.
        conflict.basis.valid_at = None;
        conflict.basis.read_filter = Some(BTreeSet::from([b"tenant:a".to_vec()]));
        conflict.basis.reader_scope_digest = None;
        assert_eq!(
            Ticket::PartitionRun(conflict).encode(&signer, &memory).unwrap_err().code(),
            tonic::Code::InvalidArgument,
        );
    }
}

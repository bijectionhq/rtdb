use rtdb_grpc::status;
use std::{collections::BTreeMap, sync::Arc};

use rtdb_columnar::{ArrowCell, ColumnReader};
use rtdb_budget::memory::MemoryBudget;
use rtdb_storage_encoding::coord::Cut as Basis;
use {rtdb_value::{error::{Anomaly, WriteEnd}, timestamp::Timestamp}, rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value}};
use rtdb_tx_contract::{valid_time::{ValidTime, ValidTimeBound}, transaction_api::{NativeOutcome, NativeReceipt, request::{Anchor, Branch,
    Cell, CountRange, Declaration, GroupedCount, Guard, HistoryAccess, ClientWrite, Row, RowWrite, Version, When, Window}}};
use rtdb_domain::claim::evidence::Claim;
use rtdb_schema_vocab::index_declaration::KindId;
use rtdb_session::txn::ClientKey;
use tonic::Status;

use rtdb_storage_encoding::reach::limit_of;
use rtdb_wire::told::field::{present, Refused};
use rtdb_adapter_api::v1::{self as proto, tables::mutation::Op as WireOp};

use crate::native_fields::{self, CountForm, CountGuardForm, WindowForm, WriteForm};

#[path = "transact_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transact_step;
use transact_step::{self as step, Bound, IndexPlan, Instant, Literal, RowTime, Said, Side};

pub type IndexSpecValidator<'a> = &'a dyn Fn(
    &KindId,
    &TableRef,
    &str,
    &[String],
    &[String],
    &BTreeMap<String, Value>,
) -> rtdb_value::error::Result<Vec<u8>>;

pub fn request(
    request: rtdb_adapter_api::v1::TransactRequest,
    memory: &Arc<MemoryBudget>,
    validate_spec: IndexSpecValidator<'_>,
) -> Result<ClientWrite, Status> {
    if request.program() != Some(rtdb_adapter_api::v1::TransactionProgram::Statement) {
        return Err(status::incorrect("Expected a statement transaction"));
    }
    let actual_conditions = request.held_conditions();
    let WriteForm { retry_key, mut require, window: WindowForm { not_before, before }, requires, guards, then, otherwise, anchor, conditions } =
        native_fields::write(request);
    rtdb_storage_encoding::needed::agrees("conditions", conditions, actual_conditions).map_err(lost)?;
    let key = decode_retry_key(retry_key.as_ref())?.native_ledger_key();
    require.sort_unstable();
    require.dedup();
    Ok(ClientWrite {
        key,
        require,
        window: Window {
            not_before: limit_of("window.not_before", not_before).map_err(lost)?.map(Timestamp),
            before: limit_of("window.before", before).map_err(lost)?.map(Timestamp),
        },
        requires: requires
            .into_iter()
            .map(|guard| decode_guard(guard, memory))
            .collect::<Result<_, _>>()?,
        guards: guards
            .into_iter()
            .map(|guard| decode_guard(guard, memory))
            .collect::<Result<_, _>>()?,
        then: decode_branch(then, memory, validate_spec)?,
        otherwise: decode_branch(otherwise, memory, validate_spec)?,
        // An absent anchor keeps the receipt at Home (SHARD-v1 §11 F8).
        anchor: anchor.map(|anchor| decode_anchor(anchor, memory)).transpose()?,
    })
}

/// The anchor a `TxStatus` names (SHARD-v1 §7), decoded as a `Transact`'s is: `None` reads the receipt at `Home`.
pub fn status_anchor(request: &mut rtdb_adapter_api::v1::TxStatusRequest, memory: &Arc<MemoryBudget>) -> Result<Option<Anchor>, Status> {
    request.anchor.take().map(|anchor| decode_anchor(anchor, memory)).transpose()
}

fn decode_anchor(anchor: proto::Anchor, memory: &Arc<MemoryBudget>) -> Result<Anchor, Status> {
    let locality = anchor.locality.ok_or_else(|| status::incorrect("An anchor needs a locality value"))?;
    Ok(Anchor { group: anchor.group, locality: entity(Some(locality), memory)? })
}

fn decode_guard(guard: rtdb_adapter_api::v1::tables::Guard, memory: &Arc<MemoryBudget>) -> Result<Guard, Status> {
    use rtdb_adapter_api::v1::tables::guard::Guard as WireGuard;
    Ok(
        match guard
            .guard
            .ok_or_else(|| status::incorrect("Missing guard"))?
        {
            WireGuard::Claim(claim) => Guard::Unchanged(Claim::from_bytes(claim.value)),
            WireGuard::Unchanged(_) | WireGuard::Absent(_) | WireGuard::Witnessed(_) | WireGuard::Query(_) =>
                return Err(status::incorrect("Unexpected predicate in statement transaction")),
            WireGuard::Version(version) => Guard::Version {
                table: table(&version.table)?,
                id: entity(version.id, memory)?,
                valid_at: said_time("guard.version.valid_at", version.valid_at)?,
                expect: version_expected(version.expect)?,
            },
            WireGuard::CountAtMost(count) => count_guard(native_fields::count_guard(count), memory)?,
        },
    )
}

fn count_guard(form: CountGuardForm, memory: &Arc<MemoryBudget>) -> Result<Guard, Status> {
    let CountGuardForm { table: name, range, when } = form;
    Ok(Guard::CountAtMost {
        range: count_range(table(&name)?, range, memory)?,
        when: count_phase(when)?,
    })
}

fn version_expected(expect: Option<proto::version::Expect>) -> Result<Version, Status> {
    use proto::version::Expect;
    match expect.ok_or_else(|| status::incorrect("Version needs an expectation"))? {
        Expect::Absent(_) => Ok(Version::Absent),
        Expect::Present(_) => Ok(Version::Present),
        Expect::Written(cut) => basis(cut).map(Version::Written),
    }
}

fn count_phase(when: i32) -> Result<When, Status> {
    match step::phase(when, proto::When::Before as i32, proto::When::After as i32, proto::When::Unspecified as i32) {
        step::Phase::Before => Ok(When::Before),
        step::Phase::After => Ok(When::After),
        step::Phase::Missing => Err(status::incorrect("count.when is missing")),
        step::Phase::Unknown => Err(status::incorrect("Invalid count phase")),
    }
}

/// The range that a guard or a constraint counts. Each end and the time are said, or the request is refused.
fn count_range(table: TableRef, range: CountForm, memory: &Arc<MemoryBudget>) -> Result<CountRange, Status> {
    let CountForm { index, lower, upper, valid_at, n } = range;
    Ok(CountRange {
        table,
        index,
        lower: limit_of("count.lower", lower).map_err(lost)?.map(|bound| bound_bytes(bound, memory)).transpose()?,
        upper: limit_of("count.upper", upper).map_err(lost)?.map(|bound| bound_bytes(bound, memory)).transpose()?,
        valid_at: limit_of("count.valid_at", valid_at).map_err(lost)?.map(Timestamp),
        n,
    })
}

/// The valid time that a guard or a constraint looks at. `None` is the time of the transaction, which the sender says.
fn said_time(field: &'static str, valid_at: Option<proto::ValidAt>) -> Result<Option<Timestamp>, Status> {
    Ok(limit_of(field, native_fields::valid_at(valid_at)).map_err(lost)?.map(Timestamp))
}

/// A branch's operations in the client's order, each declaration refused when the branch wrote rows of its table first
/// ([`Branch::declare`]).
fn decode_branch(ops: Vec<rtdb_adapter_api::v1::tables::Mutation>, memory: &Arc<MemoryBudget>, validate_spec: IndexSpecValidator<'_>) -> Result<Branch, Status> {
    let mut branch = Branch::default();
    for op in ops {
        decode_op(op, &mut branch, memory, validate_spec)?;
    }
    Ok(branch)
}

fn decode_op(op: rtdb_adapter_api::v1::tables::Mutation, branch: &mut Branch, memory: &Arc<MemoryBudget>, validate_spec: IndexSpecValidator<'_>) -> Result<(), Status> {
    match op.op.ok_or_else(|| status::incorrect("Missing operation"))? {
        WireOp::PutRows(put) => decode_put(put, memory).map(|row| branch.write(row)),
        WireOp::DeleteRows(delete) => decode_delete(delete, memory).map(|row| branch.write(row)),
        WireOp::EraseRows(erase) => decode_erase(erase, memory).map(|row| branch.write(row)),
        WireOp::Declare(declare) => decode_declaration(declare, branch, memory, validate_spec),
        WireOp::Define(_) | WireOp::DropTable(_) | WireOp::Put(_) | WireOp::AtomicAdd(_) | WireOp::Erase(_)
        | WireOp::Floor(_) | WireOp::Retract(_) | WireOp::RequireUnique(_) | WireOp::DeleteRow(_) | WireOp::InstantSeries(_) =>
            Err(status::incorrect("Unexpected mutation in statement transaction")),
    }
}

fn decode_put(put: proto::Put, memory: &Arc<MemoryBudget>) -> Result<RowWrite, Status> {
    Ok(RowWrite::Put {
        table: table(&put.table)?,
        rows: put.rows.into_iter().map(|row| decode_row(row, memory)).collect::<Result<_, _>>()?,
        if_absent: present("put.if_absent", put.if_absent).map_err(lost)?,
    })
}

fn decode_ids(ids: Vec<proto::Cell>, memory: &Arc<MemoryBudget>) -> Result<Vec<EntityId>, Status> {
    ids.into_iter().map(|id| entity(Some(id), memory)).collect()
}

fn decode_delete(delete: proto::Delete, memory: &Arc<MemoryBudget>) -> Result<RowWrite, Status> {
    Ok(RowWrite::Delete {
        table: table(&delete.table)?,
        ids: decode_ids(delete.ids, memory)?,
        valid: match present("delete.ends", delete.ends).map_err(lost)? {
            proto::delete::Ends::Valid(valid) => Some(interval(valid)?),
            proto::delete::Ends::FromCommit(()) => None,
        },
    })
}

fn decode_erase(erase: proto::Erase, memory: &Arc<MemoryBudget>) -> Result<RowWrite, Status> {
    Ok(RowWrite::Erase { table: table(&erase.table)?, ids: decode_ids(erase.ids, memory)? })
}

fn decode_declaration(
    declare: proto::Declare, branch: &mut Branch, memory: &Arc<MemoryBudget>, validate_spec: IndexSpecValidator<'_>,
) -> Result<(), Status> {
    let table = table(&declare.table)?;
    let change = declaration(&table, declare.change, memory, validate_spec)?;
    branch.declare(table, change).map_err(rtdb_wire::grpc::anomaly)
}

fn declaration(
    table: &TableRef,
    change: Option<proto::declare::Change>,
    memory: &Arc<MemoryBudget>,
    validate_spec: IndexSpecValidator<'_>,
) -> Result<Declaration, Status> {
    use native_fields::DeclarationForm;
    let change = change.ok_or_else(|| status::incorrect("Missing declaration"))?;
    let form = native_fields::declaration_form(change, proto::HistoryAccess::Current as i32, proto::HistoryAccess::Archive as i32)
        .ok_or_else(|| status::incorrect("History access requires Current or Archive"))?;
    match form {
        DeclarationForm::Schema(bytes) => schema_declaration(&bytes, memory),
        DeclarationForm::Index(index) => index_declaration(table, index, validate_spec),
        DeclarationForm::Constraint(constraint) => constraint_declaration(table, constraint, memory),
        DeclarationForm::Setting(setting) => Ok(table_setting(setting)),
    }
}

fn table_setting(setting: native_fields::TableSetting) -> Declaration {
    use native_fields::TableSetting;
    match setting {
        TableSetting::Ttl(duration) => Declaration::Ttl(duration),
        TableSetting::Action(action) => table_action(action),
        TableSetting::Visibility(column) => Declaration::Visibility { column },
        TableSetting::Current => Declaration::History(HistoryAccess::Current),
        TableSetting::Archive => Declaration::History(HistoryAccess::Archive),
    }
}

fn table_action(action: native_fields::TableAction) -> Declaration {
    use native_fields::TableAction;
    match action {
        TableAction::Drop => Declaration::Drop,
        TableAction::SingleScopePerTx => Declaration::SingleScopePerTx,
        TableAction::Erasable => Declaration::Erasable,
    }
}

fn schema_declaration(message: &[u8], memory: &Arc<MemoryBudget>) -> Result<Declaration, Status> {
    let size = step::schema_bytes(message.len())
        .ok_or_else(|| status::incorrect("Arrow schema exceeds addressable memory"))?;
    let _charge = memory.reserve(size).map_err(rtdb_wire::grpc::anomaly)?;
    let schema = rtdb_ipc::read_schema_message(message).map_err(rtdb_wire::grpc::anomaly)?;
    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            rtdb_storage_encoding::key_id::require_application_column(field.name()).map_err(rtdb_wire::grpc::anomaly)?;
            Ok((
                field.name().clone(),
                rtdb_columnar::from_field(field).map_err(rtdb_wire::grpc::anomaly)?,
            ))
        })
        .collect::<Result<rtdb_storage_encoding::ordered::StructFields<_>, Status>>()?;
    if !step::columns_match(columns.len(), schema.fields().len()) {
        return Err(status::incorrect("Duplicate column in schema"));
    }
    Ok(Declaration::Schema(columns))
}

fn index_kind(kind: proto::IndexKind) -> step::Kind {
    match kind {
        proto::IndexKind::Unspecified => step::Kind::Unspecified,
        proto::IndexKind::Ordered => step::Kind::Ordered,
        proto::IndexKind::Search => step::Kind::Search,
        proto::IndexKind::Spatial => step::Kind::Spatial,
        proto::IndexKind::Vector => step::Kind::Vector,
    }
}

fn options_given(options: Option<&proto::index::Options>) -> step::Options {
    match options {
        None => step::Options::None,
        Some(proto::index::Options::Search(_)) => step::Options::Search,
        Some(proto::index::Options::Vector(_)) => step::Options::Vector,
    }
}

fn index_declaration(table: &TableRef, index: proto::Index, validate_spec: IndexSpecValidator<'_>) -> Result<Declaration, Status> {
    let kind = proto::IndexKind::try_from(index.kind).map_err(|_| status::unsupported("declare.index.kind"))?;
    match step::index_plan(index_kind(kind), options_given(index.options.as_ref())) {
        IndexPlan::Ordered => {
            let mut columns = index.columns.into_iter();
            let column = columns.next().ok_or_else(|| status::incorrect("Ordered index needs a column"))?;
            Ok(Declaration::Index { name: index.name, column, additional_columns: columns.collect() })
        }
        IndexPlan::Side(side) => side_index(table, side, index, validate_spec),
        IndexPlan::Unsupported => Err(status::unsupported("declare.index.kind")),
        IndexPlan::Mismatched => Err(status::incorrect("Index kind and options must agree; the vector method is ivf")),
    }
}

fn side_index(
    table: &TableRef, side: Side, index: proto::Index, validate_spec: IndexSpecValidator<'_>,
) -> Result<Declaration, Status> {
    let kind = KindId::literal(match side {
        Side::Search => "search",
        Side::Spatial => "spatial",
        Side::Vector => "vector",
    });
    let options = index_options(index.options)?;
    let spec = validate_spec(&kind, table, &index.name, &index.columns, &[], &options).map_err(rtdb_wire::grpc::anomaly)?;
    Ok(Declaration::SideIndex { name: index.name, kind, columns: index.columns, partition_columns: Vec::new(), spec })
}

fn index_options(options: Option<proto::index::Options>) -> Result<BTreeMap<String, Value>, Status> {
    use proto::index::Options;
    Ok(match options {
        None => BTreeMap::new(),
        Some(Options::Search(options)) => BTreeMap::from([
            ("analyzer".into(), Value::Utf8(options.analyzer)),
            ("history".into(), Value::Bool(present("search_index_options.history", options.history).map_err(lost)?)),
        ]),
        Some(Options::Vector(options)) => BTreeMap::from([
            ("method".into(), Value::Utf8(options.method)),
            ("dimensions".into(), Value::I64(i64::from(options.dimensions))),
            ("recall".into(), Value::F64(options.recall)),
        ]),
    })
}

fn constraint_declaration(table: &TableRef, constraint: proto::Constraint, memory: &Arc<MemoryBudget>) -> Result<Declaration, Status> {
    use proto::constraint::Change;
    let change = step::constraint_change(constraint.expression.len(), constraint.change).map_err(constraint_error)?;
    let name = constraint.name;
    match change {
        Change::CountRange(count) => Ok(Declaration::Constraint {
            name, range: Some(count_range(table.clone(), native_fields::count_constraint(count), memory)?),
        }),
        Change::Drop(()) => Ok(Declaration::Constraint { name, range: None }),
        Change::GroupedCount(count) => Ok(Declaration::GroupedConstraint { name, rule: grouped_count(count)? }),
    }
}

fn constraint_error(error: step::ConstraintError) -> Status {
    match error {
        step::ConstraintError::Expression => status::unsupported("declare.constraint.expression"),
        step::ConstraintError::Missing => status::incorrect("Constraint needs a count range or an explicit drop"),
    }
}

fn grouped_count(count: proto::GroupedCountConstraint) -> Result<GroupedCount, Status> {
    Ok(GroupedCount {
        column: count.column,
        prefix_bytes: limit_of("grouped_count.width", native_fields::group_width(count.width)).map_err(lost)?,
        equals: count.equals.into_iter().collect(),
        valid_at: said_time("grouped_count.valid_at", count.valid_at)?,
        n: count.n,
    })
}

fn decode_row(row: proto::Row, memory: &Arc<MemoryBudget>) -> Result<Row, Status> {
    let mut fields = row.cells.into_iter().collect::<BTreeMap<_, _>>();
    let id = entity(fields.remove("_id"), memory)?;
    let from = fields.remove("_valid_from");
    let to = fields.remove("_valid_to");
    let valid = row_valid(from, to, memory)?;
    let cells = fields
        .into_iter()
        .map(|(name, field)| {
            // An erase by unit finds rows through the unit index, which only a typed submission writes.
            rtdb_storage_encoding::key_id::require_application_column(&name).map_err(rtdb_wire::grpc::anomaly)?;
            Ok((name, cell(field, memory)?))
        })
        .collect::<Result<_, Status>>()?;
    Ok(Row {
        id,
        valid,
        cells,
    })
}

/// The valid time that the columns `_valid_from` and `_valid_to` of a row say.
fn row_valid(from: Option<proto::Cell>, to: Option<proto::Cell>, memory: &Arc<MemoryBudget>) -> Result<Option<ValidTime>, Status> {
    match (step::row_time(from.is_some(), to.is_some()), from) {
        (RowTime::From, Some(from)) => {
            let from = put_valid_bound(from, memory)?;
            let to = to.map(|to| put_valid_bound(to, memory)).transpose()?;
            valid_interval(from, to).map(Some)
        }
        // SQL gives such a row the time of its statement, and the least instant would give it all of the past.
        (RowTime::EndAlone, _) => Err(status::incorrect("A row that names _valid_to must name _valid_from too")),
        (RowTime::Unsaid, _) | (_, None) => Ok(None),
    }
}

fn put_valid_bound(field: proto::Cell, memory: &Arc<MemoryBudget>) -> Result<Said, Status> {
    use proto::cell::Value as WireValue;
    match field {
        proto::Cell { value: Some(WireValue::TxTime(_)) } => Ok(Said::Offset(0)),
        proto::Cell { value: Some(WireValue::TxTimeOffsetMicros(offset)) } => Ok(Said::Offset(offset)),
        field => valid_bound(literal(field, memory)?).map(|at| Said::Micros(at.0)),
    }
}

fn valid_interval(from: Said, to: Option<Said>) -> Result<ValidTime, Status> {
    let (start, end) = step::interval_step(from, to, Timestamp::MIN.0, Timestamp::MAX.0);
    ValidTime::new(bound(start), bound(end)).map_err(rtdb_wire::grpc::anomaly)
}

fn bound(value: Bound) -> ValidTimeBound {
    match value {
        Bound::Instant(at) => ValidTimeBound::Instant(Timestamp(at)),
        Bound::Transaction(offset) => ValidTimeBound::TransactionMicros(offset),
    }
}

/// A bound is signed microseconds, or the microsecond that holds a zoned Arrow timestamp; a naive timestamp names no
/// instant.
fn time_literal(value: Value) -> Literal {
    match value {
        Value::I64(micros) => Literal::Micros(micros),
        Value::Timestamp { value, unit, timezone: Some(_), .. } => Literal::Zoned(unit.timestamp_micros(value).ok().map(|at| at.0)),
        _ => Literal::Other,
    }
}

fn valid_bound(value: Value) -> Result<Timestamp, Status> {
    match step::instant(time_literal(value)) {
        Instant::At(at) => Ok(Timestamp(at)),
        Instant::OutOfRange => Err(status::incorrect("The valid-time bound is out of range")),
        Instant::Unnamed => Err(status::incorrect("Valid-time bounds require signed microseconds or a zoned timestamp")),
    }
}

fn interval_start(start: proto::interval::From) -> Said {
    use proto::interval::From as Start;
    match start {
        Start::FromMicros(at) => Said::Micros(at),
        Start::FromTxOffsetMicros(offset) => Said::Offset(offset),
        Start::BeginningOfTime(()) => Said::Edge,
    }
}

fn interval_end(end: proto::interval::To) -> Said {
    use proto::interval::To as End;
    match end {
        End::ToMicros(at) => Said::Micros(at),
        End::ToTxOffsetMicros(offset) => Said::Offset(offset),
        End::EndOfTime(()) => Said::Edge,
    }
}

fn interval(valid: proto::Interval) -> Result<ValidTime, Status> {
    let from = interval_start(present("valid.from", valid.from).map_err(lost)?);
    let to = interval_end(present("valid.to", valid.to).map_err(lost)?);
    valid_interval(from, Some(to))
}

/// The refusal of a request that left out a field that it has to say.
pub(crate) fn lost(refused: Refused) -> Status {
    status::incorrect(&refused.to_string())
}

fn cell(cell: proto::Cell, memory: &Arc<MemoryBudget>) -> Result<Cell, Status> {
    use proto::cell::Value as WireValue;
    Ok(
        match cell
            .value
            .ok_or_else(|| status::incorrect("Missing cell value"))?
        {
            WireValue::TxTime(_) => Cell::TxTime,
            WireValue::TxBasis(_) => Cell::TxBasis,
            WireValue::TxTimeOffsetMicros(_) => return Err(status::incorrect("A transaction offset can only be used as a valid-time bound")),
            WireValue::ArrowIpc(bytes) => Cell::Value(read_ipc_cell(&bytes, memory, scalar_value)?),
        },
    )
}

fn read_ipc_cell<T>(
    bytes: &[u8], memory: &Arc<MemoryBudget>, read: impl FnOnce(ArrowCell<'_>) -> Result<T, Status>,
) -> Result<T, Status> {
    let stream = rtdb_ipc::OwnedStream::read(bytes, memory).map_err(rtdb_wire::grpc::anomaly)?;
    let [batch] = stream.pages() else {
        return Err(status::incorrect("A scalar cell needs one Arrow batch"));
    };
    let batch = batch.as_record_batch();
    if !step::one_cell(batch.num_rows(), batch.num_columns()) {
        return Err(status::incorrect("A scalar cell needs one Arrow row and column"));
    }
    read(ArrowCell { field: batch.schema_ref().field(0), array: batch.column(0).as_ref(), row: 0 })
}

fn scalar_value(cell: ArrowCell<'_>) -> Result<Value, Status> {
    rtdb_columnar::read_value(cell.field, cell.array, cell.row).map_err(rtdb_wire::grpc::anomaly)
}

fn literal(cell_value: proto::Cell, memory: &Arc<MemoryBudget>) -> Result<Value, Status> {
    match cell(cell_value, memory)? {
        Cell::Value(value) => Ok(value),
        Cell::TxTime | Cell::TxBasis => Err(status::incorrect("Expected a literal cell")),
    }
}

fn entity(id: Option<proto::Cell>, memory: &Arc<MemoryBudget>) -> Result<EntityId, Status> {
    let id = id.ok_or_else(|| status::incorrect("Missing entity ID"))?;
    if let Some(proto::cell::Value::ArrowIpc(bytes)) = &id.value {
        return read_ipc_cell(bytes, memory, |cell| {
            let reader = ColumnReader::new(cell.field).map_err(rtdb_wire::grpc::anomaly)?;
            if let Ok(Some(id)) = reader.read_entity_id(cell.array, cell.row) {
                return Ok(id.into_owned());
            }
            reader.read(cell.array, cell.row).map_err(rtdb_wire::grpc::anomaly)?.entity_id().map_err(rtdb_wire::grpc::anomaly)
        });
    }
    literal(id, memory)?.entity_id().map_err(rtdb_wire::grpc::anomaly)
}

fn bound_bytes(bound: proto::Cell, memory: &Arc<MemoryBudget>) -> Result<Vec<u8>, Status> {
    match literal(bound, memory)? {
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => Ok(bytes),
        Value::Utf8(value) => Ok(value.into_bytes()),
        _ => Err(status::incorrect("A count bound must be binary or text")),
    }
}

fn table(name: &str) -> Result<TableRef, Status> {
    TableRef::parse(name).map_err(rtdb_wire::grpc::anomaly)
}

fn basis(basis: rtdb_wire::v1::Basis) -> Result<Basis, Status> {
    Basis::from_bytes(&basis.value).map_err(rtdb_wire::grpc::anomaly)
}

fn failed_indices(failed: Vec<usize>) -> Result<Vec<u32>, WriteEnd> {
    failed.into_iter().map(step::wire_index).collect::<Option<_>>().ok_or_else(|| WriteEnd::behind(
        Anomaly::from_code(crate::errors::RECEIPT_FRAME, "A failed guard's index does not fit in the wire frame"),
    ))
}

/// The reply for `receipt`, carrying the write admission committed with its events exactly as the writer recorded it.
/// The reply names the key as the client sent it, since the ledger holds only its digest.
/// The receipt is decided, so an error that keeps it from the client leaves the key unsettled.
/// The write is decided, so whatever stops its receipt leaves the key open.
pub fn receipt(issued: &ClientKey, receipt: NativeReceipt) -> Result<rtdb_adapter_api::v1::Receipt, WriteEnd> {
    use rtdb_adapter_api::v1::receipt::Outcome;
    let cut = rtdb_adapter_api::typed::table_versions::cut_to_wire(rtdb_storage_encoding::coord::TimedCut {
        basis: receipt.basis, system_time: receipt.system_time,
    });
    Ok(rtdb_adapter_api::v1::Receipt {
        database_id: cut.database_id.clone(),
        key: issued.as_bytes().to_vec(),
        basis: Some(receipt.basis.into()),
        system_time_micros: receipt.system_time.0,
        outcome: Some(match receipt.outcome {
            NativeOutcome::Then => Outcome::Then(()),
            NativeOutcome::Otherwise { failed } => Outcome::Otherwise(proto::Otherwise {
                failed: failed_indices(failed)?,
            }),
            NativeOutcome::Refused(anomaly) => Outcome::Refusal(rtdb_adapter_api::v1::tables::Refusal {
                effect: rtdb_wire::error_codec::table::effect_number(anomaly.effect()),
                error: Some(rtdb_wire::grpc::detail(anomaly)),
                recorded_cut: Some(cut),
                ..Default::default()
            }),
        }),
        replayed: receipt.replayed,
        erasure: receipt.unreadable_by.map(|time| proto::Erasure { unreadable_by_micros: Some(time.0) }),
        ..Default::default()
    })
}

/// The shortest and longest canonical ledger retry identity a transaction may carry.
pub const MIN_KEY_BYTES: usize = rtdb_domain::retry_identity::MIN_BOUNDED_LEDGER_BYTES;
pub const MAX_KEY_BYTES: usize = rtdb_domain::retry_identity::MAX_LEDGER_BYTES;

/// The client's own key. Only its [`ClientKey::native_ledger_key`] goes past the call. A key without a horizon is
/// refused as in SQL, so every binding and receipt that a client's key leaves ends by itself.
pub fn decode_retry_key(wire: Option<&rtdb_adapter_api::v1::tables::RetryKey>) -> Result<ClientKey, Status> {
    use rtdb_adapter_api::v1::tables::retry_key::Kind;
    match wire.and_then(|key| key.kind.as_ref()) {
        Some(Kind::Bounded(bounded)) => ClientKey::until(Timestamp(bounded.horizon_micros), &bounded.nonce)
            .map_err(|_| status::incorrect("Bounded retry key requires a nonnegative horizon and 16 to 56 non-zero nonce bytes")),
        Some(Kind::Perpetual(_)) => Err(status::incorrect("A statement requires a bounded retry key")),
        None => Err(status::incorrect("Missing retry key")),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray};
    use rtdb_tx_contract::valid_time::{Written, written};
    use rtdb_value::time::Interval;

    use super::*;

    fn encode_retry_key(key: &ClientKey) -> rtdb_adapter_api::v1::tables::RetryKey {
        rtdb_adapter_api::v1::tables::RetryKey { kind: Some(rtdb_adapter_api::v1::tables::retry_key::Kind::Bounded(rtdb_adapter_api::v1::tables::BoundedRetryKey {
            horizon_micros: key.not_after().0, nonce: key.nonce().to_vec().into(),
        })) }
    }

    fn wire(column: ArrayRef) -> proto::Cell {
        let batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
        proto::Cell {
            value: Some(proto::cell::Value::ArrowIpc(
                rtdb_ipc::write_stream(batch.schema_ref(), &[batch.clone()], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(),
            )),
        }
    }

    fn row(bounds: impl IntoIterator<Item = (&'static str, ArrayRef)>) -> Result<Row, Status> {
        let mut cells: std::collections::HashMap<_, _> = bounds.into_iter()
            .map(|(name, column)| (name.to_owned(), wire(column))).collect();
        cells.insert("_id".into(), wire(Arc::new(Int64Array::from(vec![1]))));
        cells.insert("title".into(), wire(Arc::new(Int64Array::from(vec![7]))));
        decode_row(proto::Row { cells: cells.into_iter().collect() }, &MemoryBudget::new(1 << 20))
    }

    #[test]
    fn a_decided_receipt_that_cannot_be_encoded_leaves_its_key_unsettled() {
        use rtdb_tx_contract::transaction_api::{NativeOutcome, NativeReceipt};
        use rtdb_storage_encoding::coord::Cut;
        use rtdb_value::error::OutcomeEffect;

        let issued = ClientKey::until(Timestamp::MAX, b"order-7-nonce-16").unwrap();
        let decided = |outcome| NativeReceipt {
            key: issued.native_ledger_key(), basis: Cut::new([2; 16], 9), system_time: Timestamp(10), outcome,
            replayed: false, unreadable_by: None,
        };
        for undelivered in [
            decided(NativeOutcome::Otherwise { failed: vec![usize::MAX] }),
        ] {
            let status = rtdb_grpc::status::write_end(receipt(&issued, undelivered).unwrap_err());
            let told = rtdb_wire::grpc::decode_status_anomaly(&status).expect("a typed error");
            assert_eq!(told.effect(), OutcomeEffect::MayHaveApplied, "{}", told.code.name);
        }
    }

    #[test]
    fn entity_cells_keep_signed_ids_and_the_scalar_rejection() {
        use arrow_array::{Date32Array, Int16Array, UInt16Array};

        let memory = MemoryBudget::new(1 << 20);
        assert_eq!(entity(Some(wire(Arc::new(Int16Array::from(vec![-7])))), &memory).unwrap(),
            EntityId::Integer(-7));
        for invalid in [
            Arc::new(Date32Array::from(vec![0])) as ArrayRef,
            Arc::new(UInt16Array::from(vec![1])),
            Arc::new(Int16Array::from(vec![None])),
        ] {
            let wire = wire(invalid);
            let baseline = literal(wire.clone(), &memory).unwrap().entity_id().map_err(rtdb_wire::grpc::anomaly).unwrap_err();
            let refused = entity(Some(wire), &memory).unwrap_err();
            assert_eq!((refused.code(), refused.message(), refused.details()),
                (baseline.code(), baseline.message(), baseline.details()));
        }
    }

    /// An erase of a unit would hide such a row, and no ledger entry would name it, so a feed of its table would never tell of it.
    #[test]
    fn a_native_write_or_schema_cannot_name_the_erasure_attachment_column() {
        use arrow_schema::{DataType, Field, Schema};
        use rtdb_value::error::Kind;

        let reserved = rtdb_storage_encoding::key_id::require_application_column(rtdb_storage_encoding::key_id::UNITS).unwrap_err();
        assert_eq!(reserved.code.detail, Some(public::RESERVED_COLUMN));
        let expected = rtdb_wire::grpc::anomaly(reserved);
        let refused = row([(rtdb_storage_encoding::key_id::UNITS, Arc::new(Int64Array::from(vec![1])) as ArrayRef)]).unwrap_err();
        assert_eq!((refused.code(), refused.message(), refused.details()), (expected.code(), expected.message(), expected.details()));

        let memory = MemoryBudget::new(1 << 20);
        let declared = |name: &str| {
            let schema = Schema::new(vec![Field::new(name, DataType::Int64, true)]);
            let arrow_schema_ipc = rtdb_ipc::write_schema_message(&schema).unwrap();
            declaration(&TableRef::new("public", "docs"),
                Some(proto::declare::Change::Schema(proto::Schema { arrow_schema_ipc })), &memory, &|_, _, _, _, _, _| Ok(Vec::new())).map(drop)
        };
        assert_eq!(declared(rtdb_storage_encoding::key_id::UNITS).unwrap_err().details(), expected.details());
        declared("units").unwrap();
    }

    fn any_time() -> rtdb_adapter_api::v1::tables::HistoryWindow {
        rtdb_adapter_api::v1::tables::HistoryWindow { start: Some(rtdb_adapter_api::v1::tables::history_window::Start::FromAny(Default::default())), end: Some(rtdb_adapter_api::v1::tables::history_window::End::ToAny(Default::default())) }
    }

    #[test]
    fn a_native_keys_horizon_reaches_the_writer_with_or_without_a_time_window() {
        use rtdb_adapter_api::v1::tables::history_window::{End, Start};

        let memory = MemoryBudget::new(1 << 20);
        let no_specs: IndexSpecValidator<'_> = &|_, _, _, _, _, _| Ok(Vec::new());
        let key = ClientKey::until(Timestamp(40), &[7; 16]).unwrap();
        for (window, expected_window) in [
            (any_time(), (None, None)),
            (rtdb_adapter_api::v1::tables::HistoryWindow { start: Some(Start::NotBefore(10)), end: Some(End::Before(25)) }, (Some(Timestamp(10)), Some(Timestamp(25)))),
        ] {
            let wire = rtdb_adapter_api::v1::TransactRequest { retry_identity: Some(encode_retry_key(&key)), within: Some(window), ..Default::default() };
            let client = request(wire, &memory, no_specs).unwrap();
            assert_eq!((client.window.not_before, client.window.before), expected_window);
            assert_eq!(client.key, key.native_ledger_key());
            assert_eq!(client.key.horizon(), Some(Timestamp(40)));
        }
        for lost in [None, Some(rtdb_adapter_api::v1::tables::HistoryWindow { start: Some(Start::FromAny(Default::default())), end: None }), Some(rtdb_adapter_api::v1::tables::HistoryWindow { start: None, end: Some(End::ToAny(Default::default())) })] {
            let wire = rtdb_adapter_api::v1::TransactRequest { retry_identity: Some(encode_retry_key(&key)), within: lost, ..Default::default() };
            assert_eq!(request(wire, &memory, no_specs).err().map(|status| status.code()), Some(tonic::Code::InvalidArgument));
        }
        assert_eq!(decode_retry_key(None).unwrap_err().code(), tonic::Code::InvalidArgument);
        assert_eq!(decode_retry_key(Some(&rtdb_adapter_api::v1::tables::RetryKey { kind: None })).unwrap_err().code(), tonic::Code::InvalidArgument);
        assert_eq!(
            decode_retry_key(Some(&rtdb_adapter_api::v1::tables::RetryKey {
                kind: Some(rtdb_adapter_api::v1::tables::retry_key::Kind::Bounded(rtdb_adapter_api::v1::tables::BoundedRetryKey { horizon_micros: -1, nonce: vec![7; 16].into() })),
            })).unwrap_err().code(),
            tonic::Code::InvalidArgument,
        );
    }

    #[test]
    fn a_transact_request_round_trips_its_anchor_and_an_absent_anchor_keeps_its_bytes_and_home() {
        use prost::Message as _;

        let memory = MemoryBudget::new(1 << 20);
        let key = ClientKey::until(Timestamp(40), &[7; 16]).unwrap();
        let unanchored = rtdb_adapter_api::v1::TransactRequest { retry_identity: Some(encode_retry_key(&key)), within: Some(any_time()), ..Default::default() };
        let bytes = unanchored.encode_to_vec();
        let no_specs: IndexSpecValidator<'_> = &|_, _, _, _, _, _| Ok(Vec::new());
        let decoded = rtdb_adapter_api::v1::TransactRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded.anchor, None);
        assert_eq!(request(decoded, &memory, no_specs).unwrap().anchor, None);

        let anchored = rtdb_adapter_api::v1::TransactRequest {
            anchor: Some(proto::Anchor { group: "accounts".into(), locality: Some(wire(Arc::new(Int64Array::from(vec![42])))) }),
            ..unanchored.clone()
        };
        let decoded = rtdb_adapter_api::v1::TransactRequest::decode(anchored.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded, anchored);
        assert_eq!(request(decoded, &memory, no_specs).unwrap().anchor,
            Some(Anchor { group: "accounts".into(), locality: EntityId::Integer(42) }));

        let ungrouped = rtdb_adapter_api::v1::TransactRequest {
            anchor: Some(proto::Anchor { group: String::new(), locality: Some(wire(Arc::new(Int64Array::from(vec![5])))) }),
            ..unanchored.clone()
        };
        assert_eq!(request(ungrouped, &memory, no_specs).unwrap().anchor,
            Some(Anchor { group: String::new(), locality: EntityId::Integer(5) }));

        let missing = rtdb_adapter_api::v1::TransactRequest { anchor: Some(proto::Anchor { group: "accounts".into(), locality: None }), ..unanchored };
        assert_eq!(request(missing, &memory, no_specs).err().map(|status| status.code()), Some(tonic::Code::InvalidArgument));
    }

    #[test]
    fn a_tx_status_request_names_an_anchor_additively_and_decodes_it_as_a_transact_does() {
        use prost::Message as _;

        let memory = MemoryBudget::new(1 << 20);
        let key = ClientKey::until(Timestamp(40), &[7; 16]).unwrap();
        let unanchored = rtdb_adapter_api::v1::TxStatusRequest { retry_identity: Some(encode_retry_key(&key)), anchor: None, database: String::new() };
        let bytes = unanchored.encode_to_vec();
        let mut decoded = rtdb_adapter_api::v1::TxStatusRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(status_anchor(&mut decoded, &memory).unwrap(), None);

        let anchored = rtdb_adapter_api::v1::TxStatusRequest {
            anchor: Some(proto::Anchor { group: "accounts".into(), locality: Some(wire(Arc::new(Int64Array::from(vec![42])))) }),
            ..unanchored.clone()
        };
        let mut decoded = rtdb_adapter_api::v1::TxStatusRequest::decode(anchored.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded, anchored);
        assert_eq!(status_anchor(&mut decoded, &memory).unwrap(),
            Some(Anchor { group: "accounts".into(), locality: EntityId::Integer(42) }));
        assert_eq!(decode_retry_key(decoded.retry_identity.as_ref()).unwrap(), key);

        let mut missing = rtdb_adapter_api::v1::TxStatusRequest { anchor: Some(proto::Anchor { group: "accounts".into(), locality: None }), ..unanchored };
        assert_eq!(status_anchor(&mut missing, &memory).err().map(|status| status.code()), Some(tonic::Code::InvalidArgument));
    }

    #[test]
    fn put_rows_carry_their_explicit_valid_interval() {
        let unbounded = row([]).unwrap();
        assert_eq!(unbounded.valid, None);
        assert_eq!(unbounded.cells.len(), 1);

        let micros = row([
            ("_valid_from", Arc::new(Int64Array::from(vec![10])) as ArrayRef),
            ("_valid_to", Arc::new(Int64Array::from(vec![20]))),
        ]).unwrap();
        assert_eq!(micros.valid, Some(Interval::new(Timestamp(10), Timestamp(20)).unwrap().into()));
        assert!(!micros.cells.contains_key("_valid_from") && !micros.cells.contains_key("_valid_to"));

        let open_ended = row([("_valid_from", Arc::new(TimestampMicrosecondArray::from(vec![30]).with_timezone("UTC")) as ArrayRef)]).unwrap();
        assert_eq!(open_ended.valid, Some(Interval::new(Timestamp(30), Timestamp::MAX).unwrap().into()));

        let units = row([
            ("_valid_from", Arc::new(TimestampMillisecondArray::from(vec![2]).with_timezone("UTC")) as ArrayRef),
            ("_valid_to", Arc::new(TimestampNanosecondArray::from(vec![5_000_999]).with_timezone("+01:00"))),
        ]).unwrap();
        assert_eq!(units.valid, Some(Interval::new(Timestamp(2_000), Timestamp(5_000)).unwrap().into()));
    }

    #[test]
    fn a_put_that_names_only_the_end_of_its_valid_time_is_refused() {
        let ended = row([("_valid_to", Arc::new(Int64Array::from(vec![20])) as ArrayRef)]).unwrap_err();
        assert_eq!(ended.code(), tonic::Code::InvalidArgument);
        assert!(ended.message().contains("_valid_from"), "{}", ended.message());
        let from_the_beginning = row([
            ("_valid_from", Arc::new(Int64Array::from(vec![i64::MIN])) as ArrayRef),
            ("_valid_to", Arc::new(Int64Array::from(vec![20]))),
        ]).unwrap();
        assert_eq!(from_the_beginning.valid, Some(Interval::new(Timestamp::MIN, Timestamp(20)).unwrap().into()));
    }

    #[test]
    fn put_and_delete_decode_transaction_relative_valid_time() {
        let memory = MemoryBudget::new(1 << 20);
        let row = decode_row(proto::Row {
            cells: [
                ("_id".into(), wire(Arc::new(Int64Array::from(vec![1])))),
                ("_valid_from".into(), proto::Cell { value: Some(proto::cell::Value::TxTime(())) }),
                ("_valid_to".into(), proto::Cell { value: Some(proto::cell::Value::TxTimeOffsetMicros(60)) }),
            ].into_iter().collect(),
        }, &memory).unwrap();
        assert_eq!(written(row.valid, Timestamp(20)), Written::Over(Timestamp(20), Timestamp(80)));
        use proto::interval::{From as Start, To as End};
        let delete = interval(proto::Interval { from: Some(Start::FromTxOffsetMicros(-10)), to: Some(End::ToMicros(50)) }).unwrap();
        assert_eq!(written(Some(delete), Timestamp(20)), Written::Over(Timestamp(10), Timestamp(50)));
        assert_eq!(written(Some(delete), Timestamp::MIN), Written::OutOfRange);
        let whole = proto::Interval { from: Some(Start::BeginningOfTime(())), to: Some(End::EndOfTime(())) };
        for lost in [proto::Interval { from: None, ..whole.clone() }, proto::Interval { to: None, ..whole }] {
            assert_eq!(interval(lost).unwrap_err().code(), tonic::Code::InvalidArgument, "a lost bound is not the end of time");
        }
        let delete = |ends| decode_branch(vec![rtdb_adapter_api::v1::tables::Mutation { op: Some(rtdb_adapter_api::v1::tables::mutation::Op::DeleteRows(proto::Delete {
            table: "docs".into(), ids: Vec::new(), ends,
        })) }], &memory, &|_, _, _, _, _, _| Ok(Vec::new()));
        assert!(delete(Some(proto::delete::Ends::FromCommit(()))).is_ok());
        assert_eq!(delete(None).err().map(|refused| refused.code()), Some(tonic::Code::InvalidArgument));
    }

    #[test]
    fn an_interval_that_holds_no_microsecond_is_empty_and_not_reversed() {
        let nanos = |value: i64| Arc::new(TimestampNanosecondArray::from(vec![value]).with_timezone("UTC")) as ArrayRef;
        let within = row([("_valid_from", nanos(-900)), ("_valid_to", nanos(-100))]).unwrap();
        assert_eq!(within.valid, Some(ValidTime::Literal(Interval::new(Timestamp(-1), Timestamp(-1)).unwrap())));
        use proto::interval::{From as Start, To as End};
        let ends = interval(proto::Interval { from: Some(Start::BeginningOfTime(())), to: Some(End::EndOfTime(())) }).unwrap();
        let named = interval(proto::Interval { from: Some(Start::FromMicros(i64::MIN)), to: Some(End::ToMicros(i64::MAX)) }).unwrap();
        assert_eq!(ends, named);
        let late = interval(proto::Interval { from: Some(Start::BeginningOfTime(())), to: Some(End::ToTxOffsetMicros(i64::MAX)) }).unwrap();
        assert_eq!(written(Some(late), Timestamp(1)), Written::OutOfRange);
        let reversed = interval(proto::Interval { from: Some(Start::FromTxOffsetMicros(1)), to: Some(End::ToTxOffsetMicros(0)) }).unwrap();
        assert_eq!(written(Some(reversed), Timestamp(0)), Written::Reversed(Timestamp(1), Timestamp(0)));
        let seconds = row([("_valid_from", nanos(0)), ("_valid_to", Arc::new(TimestampSecondArray::from(vec![i64::MAX]).with_timezone("UTC")) as ArrayRef)]);
        assert_eq!(seconds.unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn put_rows_refuse_naive_or_inverted_valid_intervals() {
        let naive = row([("_valid_from", Arc::new(TimestampMicrosecondArray::from(vec![30])) as ArrayRef)]);
        assert_eq!(naive.unwrap_err().code(), tonic::Code::InvalidArgument);
        let inverted = row([
            ("_valid_from", Arc::new(Int64Array::from(vec![20])) as ArrayRef),
            ("_valid_to", Arc::new(Int64Array::from(vec![10]))),
        ]);
        assert!(inverted.is_err());
    }

    #[test]
    fn declare_history_access_decodes_current_and_archive_and_refuses_unspecified() {
        let memory = MemoryBudget::new(1 << 20);
        let table = TableRef::new("public", "events");
        let no_specs: IndexSpecValidator<'_> = &|_, _, _, _, _, _| Ok(Vec::new());
        let unknown = Some(proto::declare::Change::History(i32::MAX));
        assert!(matches!(declaration(&table, unknown, &memory, no_specs), Err(error) if error.code() == tonic::Code::InvalidArgument));
        let change = |value: proto::HistoryAccess| Some(proto::declare::Change::History(value as i32));
        assert!(matches!(
            declaration(&table, change(proto::HistoryAccess::Current), &memory, no_specs).unwrap(),
            Declaration::History(HistoryAccess::Current)
        ));
        assert!(matches!(
            declaration(&table, change(proto::HistoryAccess::Archive), &memory, no_specs).unwrap(),
            Declaration::History(HistoryAccess::Archive)
        ));
        assert_eq!(
            declaration(&table, change(proto::HistoryAccess::Unspecified), &memory, no_specs)
                .err()
                .expect("unspecified history access should fail")
                .code(),
            tonic::Code::InvalidArgument
        );
    }
}

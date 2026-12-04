use rtdb_format::PlacedAttemptScope;
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, FUNDED_RECEIPTS_TABLE, LogicalType, Result, StructFields, TableRef, Timestamp, Value};
use std::sync::Arc;

use crate::{FundedClockSlot, TxOp, source::Operation};

#[path = "hosted_control/authority_wire.rs"]
mod authority_wire;

const AUTHORITY: &str = "bj_installation";
const ADMISSION: &str = "bj_fact_root_admission";
const SEAT: &str = "funded_mutation_seat:v1";

/// One of the three bounded rows that authenticate a funded clock's terminal.
#[derive(Clone, Debug)]
pub struct FundedControl {
    table: &'static str,
    scope: PlacedAttemptScope,
    id: EntityId,
    expected: Option<Timestamp>,
    document: StructFields<Value>,
}

impl FundedControl {
    pub fn new(
        table: &str, scope: PlacedAttemptScope, expected: Option<Timestamp>,
        document: StructFields<Value>, check: bool,
    ) -> Result<Self> {
        let Some(Value::Utf8(id)) = document.get("_id") else { return Err(invalid()); };
        let table = match (table, id.as_str(), check, expected) {
            (AUTHORITY, "authority", true, Some(at)) if at.0 > 0 && document.len() == 3
                && matches!(document.get("database_id"), Some(Value::Binary(id)) if id.len() == 16 && id.as_slice() != [0; 16])
                && matches!(document.get("writer"), Some(Value::Binary(writer)) if writer.len() == 16) => AUTHORITY,
            (ADMISSION, SEAT, true, Some(at)) if at.0 > 0 && document.len() == 1 => ADMISSION,
            (FUNDED_RECEIPTS_TABLE, id, false, None) if !id.is_empty() && id.len() <= 256
                && id.is_ascii() && !id.bytes().any(|byte| byte.is_ascii_control())
                && matches!(document.get("fingerprint"), Some(Value::Binary(bytes)) if bytes.len() == 32)
                && matches!(document.get("funded_clock"), Some(Value::Binary(bytes)) if bytes.len() == 40)
                && document.len() <= 128 && document.keys().all(|name| name == "_id" || !name.starts_with('_')) => FUNDED_RECEIPTS_TABLE,
            _ => return Err(invalid()),
        };
        let control = Self { table, scope, id: EntityId::String(id.clone()), expected, document };
        if control.retained_bytes()? > 1024 * 1024 { return Err(invalid()); }
        Ok(control)
    }

    pub fn table(&self) -> TableRef { TableRef::new("public", self.table) }
    pub fn id(&self) -> &EntityId { &self.id }
    pub fn expected(&self) -> Option<Timestamp> { self.expected }
    pub fn is_check(&self) -> bool { self.table != FUNDED_RECEIPTS_TABLE }
    pub fn replacement(&self) -> Option<&StructFields<Value>> { (!self.is_check()).then_some(&self.document) }
    pub(crate) fn document(&self) -> &StructFields<Value> { &self.document }

    pub fn retained_bytes(&self) -> Result<usize> {
        Value::document_retained_bytes(&self.document)?
            .checked_add(self.id.as_value().retained_bytes()?)
            .and_then(|bytes| bytes.checked_add(512 + self.table.len()))
            .ok_or_else(invalid)
    }

    pub(crate) fn source_header(&self) -> StructFields<Value> {
        StructFields::from([
            ("relation".into(), Value::Utf8(self.table.into())),
            ("scope".into(), Value::Binary(self.scope.encode().to_vec())),
            ("expected".into(), self.expected.map_or(Value::Null, |time| Value::I64(time.0))),
        ])
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FundedSeat {
    until: u64,
    offer: [u8; 32],
}

fn invalid() -> Anomaly {
    Anomaly::incorrect("rtdb.clock/funded-control", "Invalid funded receipt or clock check")
}

fn booking_missing() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/funded-booking",
        "The ordered mutation seat differs from the original funded booking")
}

pub(crate) async fn check(
    context: &Arc<rtdb_query::QueryContext>, predecessor: &rtdb_index::Snapshot,
    operations: &[Operation], scope: Option<PlacedAttemptScope>, slot: Option<FundedClockSlot>,
) -> Result<()> {
    let mut controls = operations.iter().filter_map(|operation| match operation {
        Operation::Public(TxOp::FundedControl(control)) => Some(control),
        _ => None,
    });
    let Some(slot) = slot else {
        return if controls.next().is_none() { Ok(()) } else { Err(booking_missing()) };
    };
    let scope = scope.ok_or_else(booking_missing)?;
    let (mut authority, mut seat, mut terminal) = (None, None, None);
    for control in controls {
        context.check_cancelled()?;
        let row = match control.table {
            AUTHORITY => &mut authority,
            ADMISSION => &mut seat,
            _ => &mut terminal,
        };
        if control.scope != scope || row.replace(control).is_some() || !predecessor.contains_table(&control.table()) {
            return Err(booking_missing());
        }
    }
    let (Some(authority), Some(seat), Some(terminal)) = (authority, seat, terminal) else {
        return Err(booking_missing());
    };
    let authority_row = rtdb_query::read_funded_control_point(Arc::clone(context), authority.table(), authority.id(), true).await?;
    let (row, revision) = authority_row.ok_or_else(booking_missing)?;
    let field = |name| {
        let (index, field) = row.batch().schema_ref().column_with_name(name).ok_or_else(booking_missing)?;
        rtdb_columnar::read_value(field, row.batch().column(index).as_ref(), 0)
    };
    let (Value::Utf8(kind), Value::Binary(database), Value::Utf8(writer)) =
        (field("kind")?, field("database_id")?, field("writer")?)
    else { return Err(booking_missing()); };
    let Some(Value::Binary(expected_database)) = authority.document.get("database_id") else { return Err(booking_missing()); };
    let Some(Value::Binary(expected_writer)) = authority.document.get("writer") else { return Err(booking_missing()); };
    if !authority_wire::revision_matches(authority.expected.map(|at| at.0), revision.0)
        || !authority_wire::identity_matches(
            expected_database.as_slice().try_into().map_err(|_| booking_missing())?,
            expected_writer.as_slice().try_into().map_err(|_| booking_missing())?,
            &kind, &database, writer.as_bytes(),
        )
    {
        return Err(booking_missing());
    }

    let seat_row = rtdb_query::read_funded_control_point(Arc::clone(context), seat.table(), seat.id(), true).await?;
    let (row, revision) = seat_row.ok_or_else(booking_missing)?;
    if seat.expected != Some(revision) { return Err(booking_missing()); }
    let row = row.batch();
    let (column, field) = row.schema_ref().column_with_name("admission").ok_or_else(booking_missing)?;
    let Value::Binary(body) = rtdb_columnar::read_value(field, row.column(column).as_ref(), 0)? else { return Err(booking_missing()); };
    let original: FundedSeat = serde_json::from_slice(&body).map_err(|_| booking_missing())?;
    let end = i64::try_from(original.until).map_err(|_| booking_missing())?;
    let Some(Value::Binary(evidence)) = terminal.document.get("funded_clock") else { return Err(booking_missing()); };
    let (reading, booking) = evidence.split_first_chunk::<8>().ok_or_else(booking_missing)?;
    if end % 1_000 != 0 || booking == [0; 32] || !crate::system_time::original_funded_seat(
        slot.reading.0, i64::from_be_bytes(*reading), end / 1_000, true, booking == original.offer,
    ) {
        return Err(booking_missing());
    }

    let table = terminal.table();
    let existing = predecessor.column_types_for(&table, terminal.document.keys().cloned());
    if terminal.document.iter().any(|(name, value)| {
        matches!(value, Value::Undefined) || existing.get(name).is_none_or(|kind| matches!(kind, LogicalType::Nothing | LogicalType::Null)
            || kind.join(&value.logical_type()) != *kind)
    }) || rtdb_query::read_funded_control_point(Arc::clone(context), table, terminal.id(), false).await?.is_some() {
        return Err(booking_missing());
    }
    Ok(())
}

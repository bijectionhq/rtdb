use std::sync::Arc;

use rtdb_format::PlacedAttemptScope;
use rtdb_format::decision_clock::FundedClockSlot;
use rtdb_format::funded_control::{ADMISSION, AUTHORITY};
use rtdb_tx::{TxOp, source::Operation};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, logical::LogicalType, value::Value};

#[path = "hosted_control/authority_wire.rs"]
mod authority_wire;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FundedSeat {
    until: u64,
    offer: [u8; 32],
}

fn booking_missing() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/funded-booking",
        "The ordered mutation seat differs from the original funded booking")
}

pub(crate) async fn check(
    context: &Arc<rtdb_query::QueryContext>, predecessor: &rtdb_fold_persisted::snapshot::Snapshot,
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
        let row = match control.relation() {
            AUTHORITY => &mut authority,
            ADMISSION => &mut seat,
            _ => &mut terminal,
        };
        if control.scope() != scope || row.replace(control).is_some() || !predecessor.contains_table(&control.table()) {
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
    let Some(Value::Binary(expected_database)) = authority.document().get("database_id") else { return Err(booking_missing()); };
    let Some(Value::Binary(expected_writer)) = authority.document().get("writer") else { return Err(booking_missing()); };
    if !authority_wire::revision_matches(authority.expected().map(|at| at.0), revision.0)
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
    if seat.expected() != Some(revision) { return Err(booking_missing()); }
    let row = row.batch();
    let (column, field) = row.schema_ref().column_with_name("admission").ok_or_else(booking_missing)?;
    let Value::Binary(body) = rtdb_columnar::read_value(field, row.column(column).as_ref(), 0)? else { return Err(booking_missing()); };
    let original: FundedSeat = serde_json::from_slice(&body).map_err(|_| booking_missing())?;
    let end = i64::try_from(original.until).map_err(|_| booking_missing())?;
    let Some(Value::Binary(evidence)) = terminal.document().get("funded_clock") else { return Err(booking_missing()); };
    let (reading, booking) = evidence.split_first_chunk::<8>().ok_or_else(booking_missing)?;
    if end % 1_000 != 0 || booking == [0; 32] || !rtdb_tx::system_time::original_funded_seat(
        slot.reading.0, i64::from_be_bytes(*reading), end / 1_000, true, booking == original.offer,
    ) {
        return Err(booking_missing());
    }

    let table = terminal.table();
    let existing = predecessor.column_types_for(&table, terminal.document().keys().cloned());
    if terminal.document().iter().any(|(name, value)| {
        matches!(value, Value::Undefined) || existing.get(name).is_none_or(|kind| matches!(kind, LogicalType::Nothing | LogicalType::Null)
            || kind.join(&value.logical_type()) != *kind)
    }) || rtdb_query::read_funded_control_point(Arc::clone(context), table, terminal.id(), false).await?.is_some() {
        return Err(booking_missing());
    }
    Ok(())
}

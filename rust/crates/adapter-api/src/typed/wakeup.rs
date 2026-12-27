//! Durable wakeups (R63) over ordinary `rtdb.data.v1` rows and row deadlines.

#[path = "wakeup_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wakeup_step;
use wakeup_step as step;

use std::collections::BTreeSet;

use bytes::Bytes;
use rtdb_typed::{wakeup::{self, WakeupAddress}, model::Row};
use rtdb_wire::status::Status;

use super::{guard_to_wire, invalid, proto, rows, table_to_wire};

fn missing(reason: step::Missing) -> Status {
    invalid(match reason {
        step::Missing::Enrollment => "a wakeup requires valid erasure units and due time",
        step::Missing::Address => "a fired wakeup requires a row address",
        step::Missing::WakeKey => "a fired wakeup requires the key of a wake row",
        step::Missing::ObservedWake => "a wakeup completion requires its observed wake row",
    })
}

/// A guarded submit arm and its Arrow rows. Append all three mutations in order.
pub struct Enrollment {
    pub guard: proto::Guard,
    pub rows: proto::TableRows,
    pub mutations: [proto::Mutation; 3],
}

pub fn enroll(address: &WakeupAddress, payload: Vec<u8>, units: BTreeSet<Vec<u8>>, at_micros: i64) -> Result<Enrollment, Status> {
    use proto::mutation::Op;

    let enrollment = step::enrollment(address.enrollment(payload, units, at_micros)).map_err(missing)?;
    let table = Some(table_to_wire(address.table()));
    let put = |row| proto::Mutation {
        op: Some(Op::Put(proto::Put { table: table.clone(), row: step::put_row(row), terms: vec![], generation_units: vec![] })),
        bound_debits: Vec::new(),
    };
    let (row_key, purpose, due) = step::deadline(
        enrollment.deadline.address.key.bytes, enrollment.deadline.address.role, at_micros,
    );
    let deadline = proto::Mutation { op: Some(Op::RowDeadline(proto::RowDeadlineEdit {
        address: Some(proto::RowDeadlineAddress {
            table: table.clone(), row_key, purpose,
        }),
        edit: Some(proto::row_deadline_edit::Edit::SetAtMicros(due)),
    })), bound_debits: Vec::new() };
    let mutations = [put(0), put(1), deadline];
    let arrow_ipc = rows::encode(&wakeup::definition(address.table().clone()), &enrollment.rows, None)?;
    Ok(Enrollment { guard: guard_to_wire(&enrollment.guard)?, rows: proto::TableRows { table, arrow_ipc }, mutations })
}

/// Decode the address of an already admitted fired event. The event's `scope` names the database that holds it.
pub fn fired_address(event: &proto::RowDueEvent) -> Result<WakeupAddress, Status> {
    let address = step::fired(event.address.as_ref()).map_err(missing)?;
    let table = super::table(address.table.as_ref())?;
    step::wake_key(WakeupAddress::from_deadline(table, &address.row_key, &address.purpose)).map_err(missing)
}

/// Append the returned guard and both deletes to the submit that records the wakeup's durable effects in its database.
/// `wake` and `since` come from the same admitted wakeup read.
/// The deletes depend on the unit-free wake alone and name no unit: a closed payload unit would refuse the completion,
/// and the wakeup would stay armed for good.
pub fn complete(address: &WakeupAddress, wake: &Row, since: u64) -> Result<(proto::Guard, [proto::Mutation; 2]), Status> {
    let guard = address.completion_guard(wake, since);
    let guard = step::observed(guard).map_err(missing)?;
    let mutations = address.row_ids().map(|id| proto::Mutation {
        op: Some(proto::mutation::Op::DeleteRow(proto::Delete {
            row: step::delete_target(id, address.place()).map(|(id, place)| proto::RowId {
                table: Some(table_to_wire(address.table())), id: Bytes::from(id), place: Bytes::copy_from_slice(place),
            }),
            units: Vec::new(),
        })),
        bound_debits: Vec::new(),
    });
    Ok((guard_to_wire(&guard)?, mutations))
}

#[cfg(test)]
mod tests {
    use rtdb_typed::model::TableName;
    use uuid::Uuid;

    use super::*;

    #[test]
    fn a_completion_deletes_both_rows_and_names_no_unit_a_closure_could_refuse() {
        let table = TableName { schema: "app".into(), name: "wakeups".into() };
        let address = WakeupAddress::new(table, b"tenant".to_vec(), Uuid::from_u128(7)).unwrap();
        let enrollment = address.enrollment(b"work".to_vec(), BTreeSet::from([b"subject".to_vec()]), 1_000).unwrap();
        let (_, mutations) = complete(&address, &enrollment.rows[0], 3).unwrap();
        let deletes = mutations.map(|mutation| match mutation.op {
            Some(proto::mutation::Op::DeleteRow(delete)) => delete,
            op => panic!("a completion only deletes: {op:?}"),
        });
        assert_eq!(deletes.each_ref().map(|delete| delete.row.as_ref().unwrap().id.to_vec()), address.row_ids());
        assert!(deletes.iter().all(|delete| delete.units.is_empty()));
    }
}

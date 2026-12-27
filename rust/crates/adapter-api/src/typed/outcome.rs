//! The recorded outcome an [`Applied`](proto::Applied) reply states, as the decision's signed commitment binds it.

#[path = "outcome_step.rs"]
#[allow(clippy::indexing_slicing, reason = "The loop invariants bound every index.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod outcome_step;

use rtdb_history::row_deadline::Armed;
use rtdb_typed::submit::{
    AddResult, Branch, DeadlineMinimumArm, Evidence, Head, Key, RowDeadlineAddress, RowDeadlineCancelled, RowDeadlineEdited,
    erasure_bytes,
};
use rtdb_value::{coord::{DatabaseId, LogCut, LogId, Version}, id::TableRef, timestamp::Timestamp};
use rtdb_wire::status::Status;

use super::{bound_group, fences, invalid};
use crate::{data::v1 as proto, status::field_refused};

/// Reads the outcome back. A part that the evidence cannot express is refused, so nothing in the reply escapes the commitment.
pub fn applied(database: DatabaseId, wire: &proto::Applied) -> Result<Evidence, Status> {
    let cut = wire.cut.as_ref().ok_or_else(|| invalid("an applied reply names its cut"))?.told().map_err(field_refused)?;
    let add = |add: &proto::AddResult| AddResult { mutation_ordinal: add.mutation_ordinal, effective_delta: add.effective_delta };
    Ok(Evidence::Applied {
        head: Head {
            cut: LogCut { log: LogId::of(database), through: Version(cut.position) }, time: cut.time_micros.map(Timestamp),
        },
        branch: if wire.took_alternative { Branch::Alternative } else { Branch::Primary },
        batch_digest: fixed(&wire.batch_digest)?,
        adds: wire.adds.iter().map(add).collect(),
        condition_adds: wire.condition_adds.iter().map(add).collect(),
        row_deadlines: wire.row_deadlines.iter().map(edited).collect::<Result<_, _>>()?,
        cancelled: wire.cancelled_deadlines.iter().map(cancelled).collect::<Result<_, _>>()?,
        erasures: wire.erasures.iter()
            .map(|id| erasure_bytes(id).ok_or_else(|| invalid("an erasure id is 16 bytes"))).collect::<Result<_, _>>()?,
        fit_denials: wire.fit_denials.iter().map(bound_group).collect::<Result<_, _>>()?,
        fences: wire.fences.iter().map(fences::state).collect::<Result<_, _>>()?,
    })
}

fn edited(wire: &proto::RowDeadlineEdited) -> Result<RowDeadlineEdited, Status> {
    use proto::row_deadline_edited::Outcome;
    Ok(RowDeadlineEdited {
        mutation_ordinal: wire.mutation_ordinal,
        address: address(wire.address.as_ref())?,
        armed: match wire.outcome.as_ref().ok_or_else(|| invalid("a deadline edit states its outcome"))? {
            Outcome::Armed(deadline) => Some(armed(deadline)?),
            Outcome::Cancelled(_) => None,
        },
        minimum_arm: wire.minimum_arm.map(minimum).transpose()?,
    })
}

fn minimum(arm: i32) -> Result<DeadlineMinimumArm, Status> {
    use proto::row_deadline_edited::MinimumArm;
    match MinimumArm::try_from(arm) {
        Ok(MinimumArm::Absolute) => Ok(DeadlineMinimumArm::Absolute),
        Ok(MinimumArm::CommitRelative) => Ok(DeadlineMinimumArm::CommitRelative),
        Ok(MinimumArm::Unspecified) | Err(_) => Err(invalid("a deadline minimum names its selected term")),
    }
}

fn cancelled(wire: &proto::RowDeadlineCancelled) -> Result<RowDeadlineCancelled, Status> {
    Ok(RowDeadlineCancelled {
        mutation_ordinal: wire.mutation_ordinal,
        address: address(wire.address.as_ref())?,
        armed: armed(wire.armed.as_ref().ok_or_else(|| invalid("a cancelled deadline states how it was armed"))?)?,
    })
}

fn address(wire: Option<&proto::RowDeadlineAddress>) -> Result<RowDeadlineAddress, Status> {
    let wire = wire.ok_or_else(|| invalid("a deadline names its row"))?;
    let table = wire.table.as_ref().ok_or_else(|| invalid("a deadline names its table"))?;
    Ok(RowDeadlineAddress {
        key: Key { table: TableRef::new(table.schema.as_str(), table.name.as_str()), bytes: wire.row_key.clone() },
        role: wire.purpose.clone(),
    })
}

fn fixed<const N: usize>(bytes: &[u8]) -> Result<[u8; N], Status> {
    bytes.try_into().map_err(|_| invalid("an applied reply has a digest or identity of the wrong width"))
}

/// The edit generation repeats the event id, so a reply in which they differ states something that was never recorded.
fn armed(wire: &proto::ArmedRowDeadline) -> Result<Armed, Status> {
    use outcome_step::EventError;
    let event_id = outcome_step::read_event(&wire.edit_generation, &wire.event_id).map_err(|error| match error {
        EventError::Generation => invalid("a deadline's edit generation is its event id"),
        EventError::Width => invalid("an applied reply has a digest or identity of the wrong width"),
        EventError::Nil => invalid("an armed deadline names its event"),
    })?;
    Ok(Armed { at_micros: wire.at_micros, event_id: uuid::Uuid::from_bytes(event_id) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repeated_event_must_be_named_and_exactly_sixteen_bytes() {
        let mut wire = proto::ArmedRowDeadline {
            event_id: bytes::Bytes::from_static(&[0; 15]),
            edit_generation: bytes::Bytes::from_static(&[1; 15]),
            at_micros: 11,
        };
        assert_eq!(armed(&wire).unwrap_err().message(), "a deadline's edit generation is its event id");
        wire.edit_generation = wire.event_id.clone();
        assert_eq!(armed(&wire).unwrap_err().message(), "an applied reply has a digest or identity of the wrong width");
        let mut id = [0u8; 16];
        id[15] = 9;
        wire.event_id = bytes::Bytes::copy_from_slice(&id);
        wire.edit_generation = wire.event_id.clone();
        assert_eq!(armed(&wire).unwrap().event_id.into_bytes(), id);
    }

    #[test]
    fn an_armed_deadline_without_an_event_is_refused() {
        let wire = |id: [u8; 16]| {
            let id = bytes::Bytes::copy_from_slice(&id);
            proto::ArmedRowDeadline { event_id: id.clone(), edit_generation: id, at_micros: 5 }
        };
        assert!(armed(&wire([1; 16])).is_ok());
        assert!(armed(&wire([0; 16])).is_err());
    }
}

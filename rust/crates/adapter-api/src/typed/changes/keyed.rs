//! Admission codecs for keyed Changes: a feed over one partition and a range of the key hashes of its rows.

use rtdb_domain::cell::KeyHashRange;
use rtdb_typed_model::changes::{KeyedSelection, LossReason, LostHistory};
use rtdb_storage_encoding::coord::Version;
use rtdb_wire::status::Status;

use super::proto;
use crate::{status::{field_refused, invalid_request_status as invalid}, told::field::present};

pub fn hash_range(wire: Option<&proto::CoordinateRange>) -> Result<KeyHashRange, Status> {
    let empty = || invalid("Keyed Changes requires a nonempty hash range");
    let range = wire.ok_or_else(empty)?;
    let start = present("keyed_rows.range.start", range.start).map_err(field_refused)?;
    KeyHashRange::new(start, range.end).ok_or_else(empty)
}

/// The keyed feed that an interest asks for.
pub fn keyed_rows(wire: &proto::interest::KeyedRows) -> Result<KeyedSelection, Status> {
    let range = hash_range(wire.range.as_ref())?;
    let table = super::super::table(wire.table.as_ref())?;
    KeyedSelection::new(table, wire.partition_key.to_vec(), range, wire.ids_only)
        .map_err(|_| invalid("Keyed Changes requires an exact partition key"))
}

pub fn lost_history(wire: &proto::LostHistory) -> Result<LostHistory, Status> {
    let through = Version(wire.through.ok_or_else(|| invalid("A loss names the last version given up"))?);
    Ok(LostHistory { through, reason: loss_reason(wire.reason)? })
}

fn loss_reason(wire: i32) -> Result<LossReason, Status> {
    let unknown = || invalid("A loss names a known reason");
    match proto::LossReason::try_from(wire).map_err(|_| unknown())? {
        proto::LossReason::BelowFloor => Ok(LossReason::BelowFloor),
        proto::LossReason::Inherited => Ok(LossReason::Inherited),
        proto::LossReason::Unsigned => Ok(LossReason::Unsigned),
        proto::LossReason::Unspecified => Err(unknown()),
    }
}

pub fn lost_history_to_wire(lost: LostHistory) -> proto::LostHistory {
    let reason = match lost.reason {
        LossReason::BelowFloor => proto::LossReason::BelowFloor,
        LossReason::Inherited => proto::LossReason::Inherited,
        LossReason::Unsigned => proto::LossReason::Unsigned,
    };
    proto::LostHistory { through: Some(lost.through.0), reason: reason.into() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use rtdb_typed_model::interest::ChangeProjection;

    #[test]
    fn keyed_changes_names_one_place_and_a_nonempty_range() {
        let target = proto::interest::KeyedRows {
            table: Some(proto::Table { schema: "app".into(), name: "jobs".into() }),
            partition_key: b"queue".to_vec().into(),
            range: Some(proto::CoordinateRange { start: Some(5), end: 100 }),
            ids_only: true,
        };
        let rows = keyed_rows(&proto::interest::KeyedRows::decode(target.encode_to_vec().as_slice()).unwrap()).unwrap();
        assert_eq!(rows.place(), b"queue");
        assert_eq!(rows.rows().projection, ChangeProjection::Ids);
        assert_eq!(Some(rows.range()), KeyHashRange::new(5, 100));
        assert!(keyed_rows(&proto::interest::KeyedRows { partition_key: Default::default(), ..target.clone() }).is_err());
        assert!(keyed_rows(&proto::interest::KeyedRows { range: None, ..target.clone() }).is_err());
        let empty = Some(proto::CoordinateRange { start: Some(5), end: 5 });
        assert!(keyed_rows(&proto::interest::KeyedRows { range: empty, ..target }).is_err());
    }
}

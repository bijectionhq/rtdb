use std::collections::BTreeMap;

use rtdb_reclaim::{Refusal, check_history_floor};
use rtdb_storage_encoding::coord::HistoryFloor;
use {rtdb_storage_encoding::id::TableRef, rtdb_value::timestamp::Timestamp};

#[derive(Debug, Eq, PartialEq)]
pub enum ReadFloorRefusal {
    Retired { floor: u64 },
    Unknown,
}

/// Admits the selected tables against the history floors at the attachment's applied head.
pub fn check_read_floor<'a>(
    floors: Option<&BTreeMap<TableRef, HistoryFloor>>,
    tables: impl IntoIterator<Item = &'a TableRef>,
    position: u64,
    system_time: Option<Timestamp>,
) -> Result<(), ReadFloorRefusal> {
    check_history_floor(floors, tables, position, system_time).map_err(|refusal| match refusal {
        Refusal::BelowFloor { floor } => ReadFloorRefusal::Retired { floor },
        Refusal::UnknownHistoryFloor => ReadFloorRefusal::Unknown,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_admission_reports_the_greatest_selected_floor() {
        let objects = TableRef::new("public", "objects");
        let facts = TableRef::new("public", "facts");
        let floors = BTreeMap::from([
            (objects.clone(), HistoryFloor { position: 15, system_time: Timestamp(45) }),
            (facts.clone(), HistoryFloor { position: 23, system_time: Timestamp(58) }),
        ]);

        assert_eq!(
            check_read_floor(Some(&floors), [&objects, &facts], 14, None),
            Err(ReadFloorRefusal::Retired { floor: 23 }),
        );
        assert_eq!(check_read_floor(None, [&objects], 23, None), Err(ReadFloorRefusal::Unknown));
        assert_eq!(check_read_floor(None, [], 23, None), Ok(()));
        assert_eq!(
            check_read_floor(Some(&floors), [&facts], 23, Some(Timestamp(57))),
            Err(ReadFloorRefusal::Retired { floor: 23 }),
        );
        assert_eq!(check_read_floor(Some(&floors), [&facts], 23, Some(Timestamp(58))), Ok(()));
        assert_eq!(check_read_floor(Some(&floors), [&objects], 23, Some(Timestamp(45))), Ok(()));
    }
}

use std::collections::BTreeMap;

use rtdb_reclaim::{Refusal, check_history_floor};
use {rtdb_value::{id::TableRef, timestamp::Timestamp}, rtdb_budget::kernel::HistoryFloor};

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
        _ => ReadFloorRefusal::Unknown,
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
    }
}

/// Holds the retention turn for an ordered Store read or watch until delivery completes.
pub struct StoreReadTurn(rtdb_writer::StoreReadTurn);

impl StoreReadTurn {
    pub(crate) fn from_writer(turn: rtdb_writer::StoreReadTurn) -> Self {
        Self(turn)
    }

    pub(crate) fn writer(&self) -> &rtdb_writer::StoreReadTurn {
        &self.0
    }

    pub fn basis(&self) -> rtdb_value::position::WireBasis {
        self.0.basis()
    }

    pub fn delivery_deadline(&self) -> Option<super::delivery::DeliveryCutoff> {
        self.0.delivery_deadline().map(super::delivery::DeliveryCutoff::from)
    }

    pub fn bound_watch_deadline(&self, deadline: tokio::time::Instant) -> Result<tokio::time::Instant, rtdb_value::error::Anomaly> {
        self.0.bound_watch_deadline(deadline)
    }

    pub fn same_writer(&self, other: &Self) -> bool {
        self.0.same_writer(&other.0)
    }
}

use std::collections::BTreeMap;

use rtdb_reclaim::{HistoryFloor, Refusal, check_history_floor};
use rtdb_types::{TableRef, Timestamp};

use crate::{
    Outcome,
    proto::{Cut, Empty, ReadRequest, refusal},
};

/// Check a read's selected tables against the complete floor map of its
/// authenticated admitted snapshot. An unavailable floor map refuses reads
/// that select tables.
pub fn admit_read_floor(
    request: &ReadRequest,
    cut: &Cut,
    floors: Option<&BTreeMap<TableRef, HistoryFloor>>,
) -> Outcome<()> {
    let tables = request
        .ranges
        .iter()
        .map(|read| {
            read.range
                .as_ref()
                .and_then(|range| range.table.as_ref())
                .map(|table| TableRef::new(&table.schema, &table.name))
                .ok_or_else(incomplete_history)
        })
        .collect::<Result<Vec<_>, _>>()?;
    check_history_floor(
        floors,
        &tables,
        cut.position,
        cut.time_micros.map(Timestamp),
    )
    .map_err(|error| match error {
        Refusal::BelowFloor { floor } => refusal::Reason::BasisRetired(refusal::BasisRetired {
            cause: refusal::RetiredCause::Floor.into(),
            floor: Some(floor),
            guard_index: None,
        }),
        _ => incomplete_history(),
    })
}

fn incomplete_history() -> refusal::Reason {
    refusal::Reason::IncompleteHistory(Empty {})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{KeyRange, ReadRange, Table};

    fn request(table: &str) -> ReadRequest {
        ReadRequest {
            ranges: vec![ReadRange {
                range: Some(KeyRange {
                    table: Some(Table {
                        schema: "public".into(),
                        name: table.into(),
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn adapter_retention_reports_the_selected_table_floor_and_time_cap() {
        let floors = BTreeMap::from([(
            TableRef::new("public", "items"),
            HistoryFloor {
                position: 9,
                system_time: Timestamp(200),
            },
        )]);
        let mut cut = Cut {
            position: 10,
            time_micros: Some(199),
            ..Default::default()
        };
        assert_eq!(
            admit_read_floor(&request("items"), &cut, Some(&floors)),
            Err(refusal::Reason::BasisRetired(refusal::BasisRetired {
                cause: refusal::RetiredCause::Floor.into(),
                floor: Some(9),
                guard_index: None,
            }))
        );
        assert!(admit_read_floor(&request("unrelated"), &cut, Some(&floors)).is_ok());
        cut.time_micros = Some(200);
        assert!(admit_read_floor(&request("items"), &cut, Some(&floors)).is_ok());
        assert_eq!(
            admit_read_floor(&request("items"), &cut, None),
            Err(incomplete_history())
        );
    }
}

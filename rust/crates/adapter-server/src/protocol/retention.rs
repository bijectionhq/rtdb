use std::collections::BTreeMap;

use rtdb_database::history::{ReadFloorRefusal, check_read_floor};
use rtdb_value::{coord::{HistoryFloor}, id::TableRef, timestamp::Timestamp};

use crate::protocol::{
    Outcome,
    proto::{Cut, Empty, ReadRequest, refusal},
};

/// Check the read cut against the complete floor map at its authenticated
/// admission head. An unavailable floor map refuses reads that select tables.
pub fn admit_read_floor(
    request: &ReadRequest,
    cut: &Cut,
    floors: Option<&BTreeMap<TableRef, HistoryFloor>>,
) -> Outcome<()> {
    let tables = request
        .queries
        .iter()
        .map(|query| {
            query.predicate
                .as_ref()
                .and_then(|predicate| predicate.table.as_ref())
                .map(|table| TableRef::new(&table.schema, &table.name))
                .ok_or_else(incomplete_history)
        })
        .collect::<Result<Vec<_>, _>>()?;
    check_read_floor(
        floors,
        &tables,
        cut.position,
        cut.time_micros.map(Timestamp),
    )
    .map_err(|error| match error {
        ReadFloorRefusal::Retired { floor } => refusal::Reason::BasisRetired(refusal::BasisRetired {
            cause: refusal::RetiredCause::Floor.into(),
            floor: Some(floor),
            guard_index: None,
        }),
        ReadFloorRefusal::Unknown => incomplete_history(),
    })
}

fn incomplete_history() -> refusal::Reason {
    refusal::Reason::IncompleteHistory(Empty {})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::proto::{Predicate, Query, Table};

    fn request(table: &str) -> ReadRequest {
        ReadRequest {
            queries: vec![Query {
                predicate: Some(Predicate {
                    table: Some(Table {
                        schema: "public".into(),
                        name: table.into(),
                    }),
                    places: vec![bytes::Bytes::from_static(b"public")],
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

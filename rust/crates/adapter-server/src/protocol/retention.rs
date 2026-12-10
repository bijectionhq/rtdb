use rtdb_adapter_api::status::invalid_request_status;
use std::collections::BTreeMap;

use rtdb_database::history::{ReadFloorRefusal, check_read_floor};
use rtdb_value::{coord::{DatabaseId, HistoryFloor, Version}, id::TableRef, timestamp::Timestamp};
use tonic::Status;

use crate::protocol::{
    Outcome,
    proto::{Cut, Empty, HoldRequest, ReadRequest, refusal},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FeedHoldRequest {
    pub database: DatabaseId,
    pub client_id: u64,
    pub after: Version,
    pub until: Timestamp,
}

impl TryFrom<HoldRequest> for FeedHoldRequest {
    type Error = Status;

    fn try_from(request: HoldRequest) -> Result<Self, Self::Error> {
        let database = DatabaseId::from_slice(&request.database_id)
            .ok_or_else(|| invalid_request_status("adapter database id must be 16 bytes"))?;
        let until = request
            .until_micros
            .ok_or_else(|| invalid_request_status("missing adapter hold expiry"))?;
        Ok(Self {
            database,
            client_id: request.hold_id,
            after: Version(request.after),
            until: Timestamp(until),
        })
    }
}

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
    fn adapter_feed_hold_requires_a_database_id_and_deadline() {
        let mut request = HoldRequest::default();
        assert_eq!(
            FeedHoldRequest::try_from(request.clone())
                .unwrap_err()
                .message(),
            "adapter database id must be 16 bytes"
        );
        request.database_id = bytes::Bytes::from_static(&[5; 16]);
        assert_eq!(
            FeedHoldRequest::try_from(request.clone())
                .unwrap_err()
                .message(),
            "missing adapter hold expiry"
        );
        request.until_micros = Some(-1);
        assert_eq!(
            FeedHoldRequest::try_from(request).unwrap().until,
            Timestamp(-1)
        );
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

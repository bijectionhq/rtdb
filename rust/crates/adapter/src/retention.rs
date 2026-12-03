use std::collections::BTreeMap;

use rtdb_reclaim::{HistoryFloor, Refusal, check_history_floor};
use rtdb_types::{
    TableRef, Timestamp,
    kernel::{Digest, Hold, HoldId, HoldTarget, Incarnation, Pos, Time},
};
use tonic::Status;

use crate::{
    Outcome,
    proto::{Cut, Empty, HoldRequest, ReadRequest, refusal},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FeedHoldRequest {
    pub incarnation: Incarnation,
    pub client_id: HoldId,
    pub after: Pos,
    pub until: Time,
}

impl TryFrom<HoldRequest> for FeedHoldRequest {
    type Error = Status;

    fn try_from(request: HoldRequest) -> Result<Self, Self::Error> {
        let incarnation = request
            .incarnation
            .as_ref()
            .try_into()
            .map_err(|_| Status::invalid_argument("adapter incarnation must be 32 bytes"))?;
        let until = request
            .until_micros
            .ok_or_else(|| Status::invalid_argument("missing adapter hold expiry"))?;
        Ok(Self {
            incarnation: Incarnation(incarnation),
            client_id: request.hold_id,
            after: Pos(request.after),
            until: Timestamp(until),
        })
    }
}

impl FeedHoldRequest {
    /// Build the hold for the admitted journal with the authenticated client and ordered ID.
    pub fn into_hold(self, admitted: Incarnation, principal: Digest, id: HoldId) -> Outcome<Hold> {
        if self.incarnation != admitted {
            return Err(refusal::Reason::IncarnationMismatch(Empty {}));
        }
        Ok(Hold {
            id,
            target: HoldTarget::FeedCursor {
                principal,
                client_id: self.client_id,
                after: self.after,
                until: self.until,
            },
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
    fn adapter_feed_hold_requires_an_incarnation_and_deadline() {
        let mut request = HoldRequest::default();
        assert_eq!(
            FeedHoldRequest::try_from(request.clone())
                .unwrap_err()
                .message(),
            "adapter incarnation must be 32 bytes"
        );
        request.incarnation = bytes::Bytes::from_static(&[5; 32]);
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
    fn adapter_feed_hold_records_the_cursor_and_retry_identity_in_the_admitted_journal() {
        let incarnation = Incarnation([5; 32]);
        let request = FeedHoldRequest {
            incarnation,
            client_id: 7,
            after: Pos(41),
            until: Timestamp(-1),
        };
        assert_eq!(
            request.into_hold(incarnation, [11; 32], 13),
            Ok(Hold {
                id: 13,
                target: HoldTarget::FeedCursor {
                    principal: [11; 32],
                    client_id: 7,
                    after: Pos(41),
                    until: Timestamp(-1),
                },
            }),
        );
        assert_eq!(
            request.into_hold(Incarnation([6; 32]), [11; 32], 13),
            Err(refusal::Reason::IncarnationMismatch(Empty {})),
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

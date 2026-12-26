//! A delivery coordinate can only accompany a positive page byte ceiling.
use rtdb_wire::admission_rule::{DeliveryLimit, LimitClass, RowDelivery, delivery_limit, exact_bytes, row_delivery};
use crate::data::v1::refusal::{LimitExceeded, LimitKind, feed_item_position::Position};

#[derive(Debug, PartialEq)]
pub enum Bound {
    Ordinary { kind: LimitKind, limit: Option<u64> },
    Delivery { item: Delivery, bytes: u64 },
}

#[derive(Debug, PartialEq)]
pub enum Delivery {
    Row { database: [u8; 16], position: u64, time_micros: i64, event_key: [u8; 32], interest: u64 },
    Cell { database: [u8; 16], head_version: u64, source_id: u64, source_sequence: u64 },
}

#[derive(Debug, PartialEq, Eq)]
pub enum Malformed {
    UnknownClass,
    NonPage,
    MissingBytes,
    MissingPosition,
    InvalidCommit,
    InvalidEvent,
    InvalidDatabase,
}

impl LimitExceeded {
    pub fn admitted_bound(&self) -> Result<Bound, Malformed> {
        let kind = LimitKind::try_from(self.kind).map_err(|_| Malformed::UnknownClass)?;
        let class = match kind {
            LimitKind::Unspecified => LimitClass::Unknown,
            LimitKind::PageBytes => LimitClass::PageBytes,
            _ => LimitClass::Other,
        };
        let (item, bytes) = match delivery_limit(class, self.feed_item.as_ref(), self.limit) {
            DeliveryLimit::UnknownClass => return Err(Malformed::UnknownClass),
            DeliveryLimit::Ordinary => return Ok(Bound::Ordinary { kind, limit: self.limit }),
            DeliveryLimit::NonPage => return Err(Malformed::NonPage),
            DeliveryLimit::MissingBytes => return Err(Malformed::MissingBytes),
            DeliveryLimit::Bytes(item, bytes) => (item, bytes),
        };
        let item = match item.position.as_ref().ok_or(Malformed::MissingPosition)? {
            Position::Row(row) => {
                let commit = row.commit.as_ref().ok_or(Malformed::InvalidCommit)?.told().map_err(|_| Malformed::InvalidCommit)?;
                let event = row.event.as_ref().map(|event| (event.event_key.as_ref(), event.interest));
                match row_delivery(commit.position, commit.time_micros, event) {
                    RowDelivery::InvalidCommit => return Err(Malformed::InvalidCommit),
                    RowDelivery::InvalidEvent => return Err(Malformed::InvalidEvent),
                    RowDelivery::Event { time_micros, key, interest } => Delivery::Row {
                        database: commit.database, position: commit.position, time_micros, event_key: key, interest,
                    },
                }
            }
            Position::Cell(cell) => Delivery::Cell {
                database: exact_bytes(&cell.database_id).ok_or(Malformed::InvalidDatabase)?,
                head_version: cell.head_version, source_id: cell.source_id, source_sequence: cell.source_sequence,
            },
        };
        Ok(Bound::Delivery { item, bytes })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::v1::refusal::{FeedItemPosition, feed_item_position::Cell};

    #[test]
    fn row_delivery_preserves_refusal_order_and_event_identity() {
        let event = Some((&[2u8; 32][..], 7));
        assert!(matches!(row_delivery(0, None, None), RowDelivery::InvalidCommit));
        assert!(matches!(row_delivery(1, None, None), RowDelivery::InvalidEvent));
        assert!(matches!(row_delivery(1, None, event), RowDelivery::InvalidCommit));
        assert!(matches!(row_delivery(1, Some(0), Some((&[2; 31], 7))), RowDelivery::InvalidEvent));
        assert!(matches!(row_delivery(1, Some(-1), event),
            RowDelivery::Event { time_micros: -1, key, interest: 7 } if key == [2; 32]));
    }

    #[test]
    fn coordinates_require_a_real_delivery_and_byte_limit() {
        let mut reply = LimitExceeded { kind: LimitKind::PageSize as i32, limit: None, feed_item: Some(FeedItemPosition::default()) };
        assert_eq!(reply.admitted_bound(), Err(Malformed::NonPage));
        reply.kind = LimitKind::PageBytes as i32;
        assert_eq!(reply.admitted_bound(), Err(Malformed::MissingBytes));
        for limit in [None, Some(0), Some(u64::MAX)] {
            let ordinary = LimitExceeded { kind: reply.kind, limit, feed_item: None };
            assert_eq!(ordinary.admitted_bound(), Ok(Bound::Ordinary { kind: LimitKind::PageBytes, limit }));
        }
        reply.limit = Some(0);
        assert_eq!(reply.admitted_bound(), Err(Malformed::MissingBytes));
        reply.limit = Some(123);
        assert_eq!(reply.admitted_bound(), Err(Malformed::MissingPosition));
        reply.feed_item = Some(FeedItemPosition { position: Some(Position::Cell(Cell {
            database_id: vec![1; 16].into(), head_version: 2, source_id: 3, source_sequence: 4,
        })) });
        assert_eq!(reply.admitted_bound(), Ok(Bound::Delivery {
            item: Delivery::Cell { database: [1; 16], head_version: 2, source_id: 3, source_sequence: 4 },
            bytes: 123,
        }));
        reply.kind = LimitKind::Unspecified as i32;
        assert_eq!(reply.admitted_bound(), Err(Malformed::UnknownClass));
        reply.feed_item = None;
        assert_eq!(reply.admitted_bound(), Err(Malformed::UnknownClass));
        reply.kind = LimitKind::PageSize as i32;
        reply.limit = Some(0);
        assert_eq!(reply.admitted_bound(), Ok(Bound::Ordinary { kind: LimitKind::PageSize, limit: Some(0) }));
        reply.kind = 99999;
        assert_eq!(reply.admitted_bound(), Err(Malformed::UnknownClass));
    }
}

//! A delivery coordinate can only accompany a positive page byte ceiling.
use rtdb_wire::admission_rule::{DeliveryLimit, LimitClass, cell_delivery, delivery_limit, row_delivery};
pub use rtdb_wire::admission_rule::{Delivery, Malformed};
use crate::v1::tables::refusal::{LimitExceeded, LimitKind, feed_item_position::Position};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq)]
pub enum Bound<K> {
    Ordinary { kind: K, limit: Option<u64> },
    Delivery { item: Delivery, bytes: u64 },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K> Bound<K> {
    /// A delivery ceiling belongs to a particular feed item and cannot bound a read page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match self {
            Bound::Ordinary { kind, limit } => out == Some((kind, limit)),
            Bound::Delivery { .. } => out is None,
        },
    ))]
    pub fn ordinary_step(self) -> Option<(K, Option<u64>)> {
        match self {
            Bound::Ordinary { kind, limit } => Some((kind, limit)),
            Bound::Delivery { .. } => None,
        }
    }
}

fn limit_class(kind: LimitKind) -> LimitClass {
    match kind {
        LimitKind::Unspecified => LimitClass::Unknown,
        LimitKind::PageBytes => LimitClass::PageBytes,
        _ => LimitClass::Other,
    }
}

impl LimitExceeded {
    pub fn admitted_bound(&self) -> Result<Bound<LimitKind>, Malformed> {
        let kind = LimitKind::try_from(self.kind).map_err(|_| Malformed::UnknownClass)?;
        let class = limit_class(kind);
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
                row_delivery(commit.database, commit.position, commit.time_micros, event)?
            }
            Position::Cell(cell) => cell_delivery(
                &cell.database_id, cell.head_version, cell.source_id, cell.source_sequence,
            )?,
        };
        Ok(Bound::Delivery { item, bytes })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v1::tables::refusal::{FeedItemPosition, feed_item_position::Cell};

    #[test]
    fn ordinary_bounds_preserve_absent_and_zero_limits_but_exclude_feed_bytes() {
        for limit in [None, Some(0), Some(u64::MAX)] {
            let bound = Bound::Ordinary { kind: LimitKind::PageBytes, limit };
            assert_eq!(bound.ordinary_step(), Some((LimitKind::PageBytes, limit)));
        }
        let item = Delivery::Cell { database: [1; 16], head_version: 3, source_id: 7, source_sequence: 9 };
        assert_eq!(Bound::<LimitKind>::Delivery { item, bytes: 42 }.ordinary_step(), None);
    }

    #[test]
    fn row_delivery_preserves_refusal_order_and_event_identity() {
        let event = Some((&[2u8; 32][..], 7));
        let database = [3; 16];
        assert_eq!(row_delivery(database, 0, None, None), Err(Malformed::InvalidCommit));
        assert_eq!(row_delivery(database, 1, None, None), Err(Malformed::InvalidEvent));
        assert_eq!(row_delivery(database, 1, None, event), Err(Malformed::InvalidCommit));
        assert_eq!(row_delivery(database, 1, Some(0), Some((&[2; 31], 7))), Err(Malformed::InvalidEvent));
        assert_eq!(row_delivery(database, 1, Some(-1), event), Ok(Delivery::Row {
            database, position: 1, time_micros: -1, event_key: [2; 32], interest: 7,
        }));
    }

    #[test]
    fn feed_coordinates_survive_protobuf_without_crossing_their_fields() {
        use crate::v1::tables::{ChangeEventPosition, Cut, refusal::feed_item_position::Row};
        use prost::Message;

        let read = |position| {
            let reply = LimitExceeded {
                kind: LimitKind::PageBytes as i32, limit: Some(31),
                feed_item: Some(FeedItemPosition { position: Some(position) }),
            };
            LimitExceeded::decode(reply.encode_to_vec().as_slice()).unwrap().admitted_bound()
        };
        let row = Row {
            commit: Some(Cut { database_id: vec![3; 16].into(), position: Some(5), time_micros: Some(-7) }),
            event: Some(ChangeEventPosition { event_key: vec![11; 32].into(), interest: 13 }),
        };
        assert_eq!(read(Position::Row(row)), Ok(Bound::Delivery {
            item: Delivery::Row { database: [3; 16], position: 5, time_micros: -7, event_key: [11; 32], interest: 13 },
            bytes: 31,
        }));
        let cell = |len| Position::Cell(Cell {
            database_id: vec![17; len].into(), head_version: 0, source_id: 23, source_sequence: u64::MAX,
        });
        assert_eq!(read(cell(16)), Ok(Bound::Delivery {
            item: Delivery::Cell { database: [17; 16], head_version: 0, source_id: 23, source_sequence: u64::MAX },
            bytes: 31,
        }));
        for len in [0, 15, 17] {
            assert_eq!(read(cell(len)), Err(Malformed::InvalidDatabase));
        }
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

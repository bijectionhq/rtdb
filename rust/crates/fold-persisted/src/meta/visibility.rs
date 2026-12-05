#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if can_read { Some(winner) } else { None },
))]
pub fn project<T>(winner: T, can_read: bool) -> Option<T> {
    if can_read {
        Some(winner)
    } else {
        None
    }
}

#[path = "visibility/winner.rs"]
mod winner;

#[cfg(not(verus_keep_ghost))]
pub use rows::*;

#[cfg(not(verus_keep_ghost))]
mod rows {
    use std::collections::BTreeSet;

    use rtdb_format::data::{StoredEvent, StoredOperation};
    use rtdb_format::protected_row::cells;
    use rtdb_value::timestamp::Timestamp;

    use super::{project, winner};
    use crate::meta::Visibility;

    /// The version of one entity visible at valid time `at` to a reader holding `labels`, from its events newest first.
    /// A delete or erase that wins masks the entity; a labelled table hides a version whose label the reader lacks.
    pub fn visible_version<'a>(
        events: &'a [StoredEvent], at: Timestamp, visibility: Option<&Visibility>, labels: &BTreeSet<Vec<u8>>,
    ) -> Option<&'a StoredEvent> {
        let candidates = events.iter().map(|event| winner::Candidate {
            generation: 0, basis_applies: true,
            lower: event.valid_time.lower().0, upper: event.valid_time.upper().0,
            image: matches!(event.operation, StoredOperation::Put(_)).then_some(event),
        });
        let winner::Winner::Visible(event) = winner::first_at(candidates, 0, at.0) else { return None; };
        let Some(visibility) = visibility else { return Some(event); };
        let can_read = cells(event).and_then(|cells| visibility.label(cells)).is_some_and(|label| labels.contains(label));
        project(event, can_read)
    }

    #[cfg(test)]
    mod tests {
        use rtdb_value::{id::Iid, time::Interval, ordered::StructFields, value::Value};

        use super::*;

        fn event(valid: (i64, i64), operation: StoredOperation) -> StoredEvent {
            StoredEvent {
                position: None, origin: None, entity_key: None, iid: Iid::default(), system_from: Timestamp(0),
                commit_position: 0, valid_time: Interval::from_micros(valid.0, valid.1).unwrap(), operation, recency: None,
            }
        }

        fn put(valid: (i64, i64), label: &[u8]) -> StoredEvent {
            event(valid, StoredOperation::Put(StructFields::from([("label".into(), Value::Binary(label.to_vec()))])))
        }

        #[test]
        fn the_newest_event_covering_the_valid_time_wins_and_a_delete_masks_older_puts() {
            let events = [event((5, 10), StoredOperation::Delete), put((0, 20), b"a")];
            let none = BTreeSet::new();
            assert!(visible_version(&events, Timestamp(7), None, &none).is_none());
            assert!(std::ptr::eq(visible_version(&events, Timestamp(12), None, &none).unwrap(), &events[1]));
            assert!(visible_version(&events, Timestamp(25), None, &none).is_none());
        }

        #[test]
        fn a_labelled_version_is_visible_only_to_a_reader_holding_its_label() {
            let events = [put((0, 20), b"a")];
            let visibility = Visibility { column: "label".into() };
            assert!(visible_version(&events, Timestamp(1), Some(&visibility), &BTreeSet::from([b"a".to_vec()])).is_some());
            assert!(visible_version(&events, Timestamp(1), Some(&visibility), &BTreeSet::from([b"b".to_vec()])).is_none());
        }
    }
}

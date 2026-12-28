use std::cmp::Ordering;

use rtdb_storage_encoding::time::row_rank::{RowRank, precedes};

use super::{Disposition, emission};
use crate::compact::horizon_step::system_cell_closed;

const FIXTURE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../verification/rtdb/RTDB/Repr/fixtures/merge-key.tsv"
));

/// The version of a fixture key and the start of its valid time, which the order of a merge does not read.
fn key<'a>(fields: &mut impl Iterator<Item = &'a str>) -> (RowRank, i64) {
    let iid = fields.next().unwrap().parse().unwrap();
    let system = fields.next().unwrap().parse().unwrap();
    let ordinal = fields.next().unwrap().parse().unwrap();
    ((iid, system, (0, ordinal), 0, 0, 0), fields.next().unwrap().parse().unwrap())
}

#[test]
fn refinement_checks_ordered_merge_keys_against_lean() {
    for (index, line) in FIXTURE.lines().enumerate() {
        let mut fields = line.split('\t');
        let (previous, previous_valid) = key(&mut fields);
        let (current, current_valid) = key(&mut fields);
        let verdict = fields.next().unwrap();
        let by_valid_time = match previous_valid.cmp(&current_valid) {
            Ordering::Less => "accept",
            Ordering::Equal => "duplicate",
            Ordering::Greater => "unsorted",
        };
        let expected = if previous == current {
            assert_eq!(verdict, by_valid_time, "fixture line {}", index + 1);
            (false, false)
        } else {
            match verdict {
                "accept" => (true, false),
                "unsorted" => (false, true),
                other => panic!("Invalid merge result {other:?}"),
            }
        };
        assert_eq!(
            (precedes(previous, current), precedes(current, previous)),
            expected,
            "fixture line {}",
            index + 1
        );
        assert_eq!(fields.next(), None);
    }
}

#[test]
fn refinement_uses_the_same_floor_endpoint_as_the_predicates() {
    assert!(!system_cell_closed(0, 10, 6, 5));
    assert!(system_cell_closed(0, 10, 5, 5));
    assert_eq!(
        emission(true, 4, Some(4), false, Some(32)),
        Disposition::MarkerBelow
    );
    assert_eq!(
        emission(true, 5, Some(4), false, Some(32)),
        Disposition::Current
    );
    assert_eq!(
        emission(false, 5, Some(4), true, Some(32)),
        Disposition::Masked
    );
    assert_eq!(
        emission(false, 5, Some(4), false, Some(32)),
        Disposition::RouteAt(32)
    );
}

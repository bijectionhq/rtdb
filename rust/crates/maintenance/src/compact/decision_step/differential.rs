use super::{Disposition, Key, KeyAdvance, advance, emission, erase_masks};
use crate::compact::horizon_step::system_cell_closed;

const FIXTURE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../verification/rtdb/RTDB/Repr/fixtures/merge-key.tsv"
));

fn key<'a>(fields: &mut impl Iterator<Item = &'a str>) -> Key {
    (
        fields.next().unwrap().parse().unwrap(),
        fields.next().unwrap().parse().unwrap(),
        fields.next().unwrap().parse().unwrap(),
        fields.next().unwrap().parse().unwrap(),
    )
}

#[test]
fn refinement_checks_ordered_merge_keys_against_lean() {
    for (index, line) in FIXTURE.lines().enumerate() {
        let mut fields = line.split('\t');
        let previous = key(&mut fields);
        let current = key(&mut fields);
        let expected = match fields.next().unwrap() {
            "accept" => KeyAdvance::Accept(current),
            "duplicate" => KeyAdvance::DuplicateKey(previous),
            "unsorted" => KeyAdvance::Unsorted(previous),
            other => panic!("Invalid merge result {other:?}"),
        };
        assert_eq!(
            advance(Some(previous), current),
            expected,
            "fixture line {}",
            index + 1
        );
        assert_eq!(fields.next(), None);
    }
}

#[test]
fn refinement_uses_the_same_ordinal_and_floor_endpoint_as_the_predicates() {
    assert!(erase_masks((32, 4), (32, 5), 7, Some(8)));
    assert!(!erase_masks((32, 5), (32, 5), 7, Some(8)));
    assert!(!erase_masks((32, 4), (32, 5), 8, Some(8)));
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

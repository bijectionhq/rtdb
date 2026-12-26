use super::*;

#[test]
fn only_a_birth_may_raise_an_inherited_stamp_at_its_own_version() {
    let mut line = ValueLine::new();
    assert!(line.enter(Version(1), 2));
    assert!(line.enter(Version(4), 7));
    assert_eq!(enters(&line, Version(4), 8), Err(Refused::Twice));
    assert_eq!(at_birth(&line, Version(5), 7), AtBirth::Joins);
    assert_eq!(at_birth(&line, Version(4), 8), AtBirth::Raises);
    line.restate_last(8);
    assert_eq!(line.at(Version(3)), Some(&2));
    assert_eq!(line.at(Version(4)), Some(&8));
    assert_eq!(at_birth(&line, Version(4), 8), AtBirth::Covered);
    assert_eq!(at_birth(&line, Version(4), 7), AtBirth::Covered);
    assert_eq!(enters(&line, Version(4), 8), Ok(false));
}

#[test]
fn observes_zero_and_retains_the_at_floor_dependency() {
    let mut history = CustodyEdepHistory::default();
    assert_eq!(history.at(Version(1)), None);
    assert!(history.join_at(Version(2), 0).unwrap());
    assert!(!history.join_at(Version(3), 0).unwrap());
    assert!(history.join_at(Version(4), 12).unwrap());
    assert!(!history.join_at(Version(5), 1).unwrap());
    assert!(history.join_at(Version(7), 15).unwrap());
    assert!(history.join_at(Version(7), 16).is_err());
    history.trim_below(Version(6));
    let bytes = history.encode().unwrap();
    assert_eq!(bytes, [0x0a, 4, 8, 4, 16, 12, 0x0a, 4, 8, 7, 16, 15]);
    let reopened = CustodyEdepHistory::try_decode(&bytes).unwrap();
    assert_eq!(reopened.at(Version(3)), None);
    assert_eq!(reopened.at(Version(6)), Some(12));
    assert_eq!(reopened.through(Version(6)).at(Version(7)), Some(12));
    assert_eq!(reopened.at(Version(7)), Some(15));
}

#[test]
fn requires_presence_and_canonical_checkpoint_increases() {
    assert_eq!(CustodyEdep(0).encode().unwrap(), [8, 0]);
    assert_eq!(CustodyEdep::try_decode(&[8, 0]).unwrap(), CustodyEdep(0));
    assert!(CustodyEdep::try_decode(&[]).is_err());
    assert!(CustodyEdepHistory::try_decode(&[]).is_err());
    assert!(CustodyEdepHistory::try_decode(&[0x0a, 2, 8, 1]).is_err());
    assert!(CustodyEdepHistory::try_decode(&[0x0a, 4, 8, 1, 16, 5, 0x0a, 4, 8, 2, 16, 5]).is_err());
    assert!(CustodyEdepHistory::try_decode(&[0x0a, 4, 8, 2, 16, 5, 0x0a, 4, 8, 1, 16, 6]).is_err());
}

#[test]
fn stamped_head_restore_beacon_carries_its_retry_binding_even_at_zero() {
    let marker = EdepHeadRestore { cut: Version(2), retry_digest: [5; 32] };
    let entry = marker.entry(0).unwrap();
    assert_eq!(EdepHeadRestore::read(&entry).unwrap(), Some((marker, 0)));
}

#[test]
fn optional_scalar_max_has_identity_and_is_associative_and_monotone() {
    for a in [None, Some(0), Some(1), Some(u64::MAX)] {
        assert_eq!(a.max(None), a);
        assert_eq!(a.max(a), a);
        for b in [None, Some(0), Some(70)] {
            assert_eq!(a.max(b), b.max(a));
            assert!(a <= a.max(b));
            for c in [None, Some(0), Some(42)] {
                assert_eq!(a.max(b).max(c), a.max(b.max(c)));
                assert!(b > c || a.max(b) <= a.max(c));
            }
        }
    }
}

#[test]
fn ordinary_split_and_merge_carry_the_selected_scalar() {
    let mut history = CustodyEdepHistory::default();
    history.join_at(Version(2), 0).unwrap();
    history.join_at(Version(4), 12).unwrap();
    history.join_at(Version(7), 15).unwrap();
    let mut receiver = CustodyEdepHistory::default();
    receiver.join_at(Version(5), history.at(Version(5)).unwrap()).unwrap();
    assert_eq!(receiver.at(Version(4)), None);
    assert_eq!(receiver.at(Version(6)), Some(12));
    receiver.join_at(Version(8), history.at(Version(7)).unwrap()).unwrap();
    assert!(!receiver.join_at(Version(8), 15).unwrap());
    assert_eq!(receiver.at(Version(8)), Some(15));
}

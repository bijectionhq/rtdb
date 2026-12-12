use rtdb_value::{
    error::{IncorrectKind, Kind},
    schema::Framed,
};

use super::*;

fn entry(prefix: &str, version: u64) -> EdepEntry {
    let bits = u32::from_str_radix(prefix, 2).unwrap() << (32 - prefix.len());
    EdepEntry {
        prefix: SurvivorPrefix::new(bits, prefix.len() as u8).unwrap(),
        version,
    }
}

fn stamp(entries: &[EdepEntry]) -> EdepCoverStamp {
    EdepCoverStamp::from_client(0, entries, None).unwrap()
}

#[test]
fn edep_cover_join_is_an_upper_bound_commutative_and_idempotent() -> Result<()> {
    let x = stamp(&[entry("000", 1)]);
    let witness = recorded_floor()?;
    let advanced = EdepCoverStamp::from_client(1, &[], Some(&witness))?;
    let y = stamp(&[
        entry("001", 2),
        entry("01", 2),
        entry("10", 2),
        entry("11", 2),
    ]);
    for left in [&x, &advanced, &y] {
        assert_eq!(&left.join(left)?, left);
        for right in [&x, &advanced, &y] {
            let joined = left.join(right)?;
            assert!(left.covered_by(&joined));
            assert!(right.covered_by(&joined));
            assert_eq!(joined, right.join(left)?);
            assert!(joined.entries().len() <= MAX_EDEP_ENTRIES);
        }
    }
    let coarsened = x.join(&y)?;
    let pruned = advanced.join(&y)?;
    assert!(x.covered_by(&advanced));
    assert_eq!(
        coarsened.entries(),
        &[
            entry("00", 2),
            entry("01", 2),
            entry("10", 2),
            entry("11", 2)
        ]
    );
    assert_eq!(pruned.entries(), y.entries());
    assert!(!coarsened.covered_by(&pruned));
    assert!(!pruned.covered_by(&coarsened));
    Ok(())
}

#[test]
fn edep_cover_join_absorbs_into_the_ancestor_and_breaks_deepest_pair_ties_by_prefix() -> Result<()>
{
    let ancestor = stamp(&[entry("01", 6)]);
    let children = stamp(&[entry("010", 4), entry("011", 7)]);
    assert_eq!(ancestor.join(&children)?.entries(), &[entry("01", 7)]);

    let left = stamp(&[entry("1", 2), entry("011", 5), entry("000", 1)]);
    let right = stamp(&[entry("010", 6), entry("001", 3)]);
    assert_eq!(
        left.join(&right)?.entries(),
        &[
            entry("00", 3),
            entry("010", 6),
            entry("011", 5),
            entry("1", 2)
        ]
    );

    assert!(SurvivorPrefix::new(1, 0).is_err());
    assert!(SurvivorPrefix::new(0, 33).is_err());
    assert!(SurvivorPrefix::new(u32::MAX, 32).is_ok());
    assert!(EdepCoverStamp::from_client(0, &[entry("1", 2); 5], None).is_err());
    Ok(())
}

#[test]
fn edep_cover_register_keeps_strict_increases_and_uses_the_witness_on_replay() -> Result<()> {
    let witness = recorded_floor()?;
    let unwitnessed = Kind::Incorrect(IncorrectKind::EdepFloorUnwitnessed);
    let required = entry("000", 1);
    assert!(
        EdepCoverStamp::from_client(1, &[required], None)
            .unwrap_err()
            .is(&unwitnessed)
    );
    assert!(
        EdepCoverStamp::from_client(2, &[required], Some(&witness))
            .unwrap_err()
            .is(&unwitnessed)
    );
    let unpruned = EdepCoverStamp::from_client(0, &[required], Some(&witness))?;
    assert_eq!(unpruned.entries(), &[required]);
    let floor = EdepCoverStamp::from_client(1, &[required], Some(&witness))?;
    assert!(floor.entries().is_empty());

    let first = Version(1);
    let second = Version(2);
    let third = Version(3);
    let fourth = Version(4);
    let surviving = stamp(&[entry("1", 9)]);
    let mut register = EdepRegister::default();
    assert!(register.is_empty());
    assert!(register.join_at(first, &EdepCoverStamp::default())?);
    assert_eq!(register.at(first), Some(&EdepCoverStamp::default()));
    assert!(register.join_at(second, &unpruned)?);
    assert!(register.join_at(third, &surviving)?);
    assert!(register.join_at(fourth, &floor)?);
    assert!(!register.join_at(fourth, &unpruned)?);
    assert!(register.join_at(fourth, &stamp(&[entry("1", 10)])).is_err());
    let held = register.at(fourth).unwrap();
    assert_eq!(held.c(), 1);
    assert_eq!(held.entries(), surviving.entries());
    assert_eq!(held.witness().unwrap().recorded(), witness.recorded());
    for (before, after) in [(first, second), (second, third), (third, fourth)] {
        assert!(
            register
                .at(before)
                .unwrap()
                .strictly_covered_by(register.at(after).unwrap())
        );
    }

    let frame = Framed::encode(&EdepCoverSection(floor.clone()))?;
    assert_eq!(frame.into_untyped().decode::<EdepCoverSection>()?.0, floor);
    let bytes = register.encode()?;
    let mut replayed = EdepRegister::try_decode(&bytes)?;
    assert_eq!(replayed.at(fourth), Some(held));
    assert!(replayed.require_through(third).is_err());
    replayed.rewind(third);
    assert_eq!(replayed.at(fourth), register.at(third));
    replayed.trim_below(second);
    assert_eq!(replayed.at(first), None);
    assert_eq!(replayed.at(second), Some(&unpruned));

    let mut tampered = proto::EdepCoverRegister::decode(bytes.as_slice()).unwrap();
    let last = tampered
        .increases
        .last_mut()
        .unwrap()
        .stamp
        .as_mut()
        .unwrap();
    last.floor.as_mut().unwrap().witness_digest[0] ^= 1;
    assert!(
        EdepRegister::try_decode(&tampered.encode_to_vec())
            .unwrap_err()
            .is(&unwitnessed)
    );
    Ok(())
}

#[test]
fn edep_cover_replay_refuses_an_unwitnessed_floor_or_a_falling_snapshot() {
    let unwitnessed = Kind::Incorrect(IncorrectKind::EdepFloorUnwitnessed);
    let wire = proto::EdepCoverStamp {
        c: 1,
        floor: None,
        entries: Vec::new(),
    };
    assert!(
        EdepCoverSection::try_decode(&wire.encode_to_vec())
            .unwrap_err()
            .is(&unwitnessed)
    );

    let falling = proto::EdepCoverRegister {
        increases: vec![
            proto::edep_cover_register::Increase {
                version: 1,
                stamp: Some(encode_stamp(&stamp(&[entry("10", 9)]))),
            },
            proto::edep_cover_register::Increase {
                version: 2,
                stamp: Some(encode_stamp(&stamp(&[entry("11", 10)]))),
            },
        ],
    };
    assert!(EdepRegister::try_decode(&falling.encode_to_vec()).is_err());
}

fn recorded_floor() -> Result<VerifiedCoverFloor> {
    VerifiedCoverFloor::replay_authenticated(RecordedCoverFloor {
        signed_floor: SIGNED_FLOOR.to_vec(),
        verifier_spki: VERIFIER_SPKI.to_vec(),
        witness_digest: WITNESS_DIGEST,
    })
}

const SIGNED_FLOOR: [u8; 176] = [
    0xd2, 0x84, 0x58, 0x21, 0xa2, 0x01, 0x27, 0x03, 0x78, 0x1b, 0x72, 0x74, 0x64, 0x62, 0x2e, 0x63,
    0x75, 0x73, 0x74, 0x6f, 0x64, 0x79, 0x2f, 0x63, 0x6f, 0x76, 0x65, 0x72, 0x2d, 0x66, 0x6c, 0x6f,
    0x6f, 0x72, 0x2f, 0x76, 0x31, 0xa0, 0x58, 0x46, 0x83, 0x01, 0x58, 0x20, 0x03, 0x03, 0x03, 0x03,
    0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03,
    0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x03, 0x58, 0x20, 0x05, 0x05,
    0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05,
    0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x05, 0x58, 0x40,
    0xbe, 0x61, 0x91, 0xa6, 0xe2, 0xe3, 0x13, 0xfb, 0x92, 0x99, 0x7a, 0x9c, 0x94, 0x92, 0xd3, 0xd7,
    0xe7, 0xb4, 0x8e, 0x6c, 0x6e, 0xe4, 0x5d, 0x77, 0x9d, 0x19, 0xaa, 0x4e, 0xa0, 0x93, 0x0f, 0xf9,
    0x16, 0xb3, 0xb6, 0x6f, 0xee, 0xd8, 0xfe, 0xa6, 0x66, 0xdf, 0x0c, 0x8a, 0x33, 0x82, 0x4e, 0xaa,
    0xec, 0x38, 0x00, 0x97, 0x99, 0x6c, 0xd6, 0x70, 0x9d, 0xe4, 0x32, 0xf0, 0x5b, 0x46, 0x78, 0x01,
];
const VERIFIER_SPKI: [u8; 44] = [
    0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00, 0xea, 0x4a, 0x6c, 0x63,
    0xe2, 0x9c, 0x52, 0x0a, 0xbe, 0xf5, 0x50, 0x7b, 0x13, 0x2e, 0xc5, 0xf9, 0x95, 0x47, 0x76, 0xae,
    0xbe, 0xbe, 0x7b, 0x92, 0x42, 0x1e, 0xea, 0x69, 0x14, 0x46, 0xd2, 0x2c,
];
const WITNESS_DIGEST: [u8; 32] = [
    0xce, 0x26, 0xdd, 0xb1, 0x5a, 0x56, 0x4f, 0xc4, 0x6a, 0xb0, 0xc5, 0x65, 0xd6, 0x81, 0xe4, 0x53,
    0x65, 0x2c, 0x7a, 0x63, 0x41, 0x72, 0xa8, 0xf3, 0xc1, 0xff, 0xe9, 0xf7, 0x39, 0xa5, 0xcb, 0x20,
];

#[test]
fn edep_cover_flushed_givers_join_at_place_and_leave_earlier_cuts_and_givers_intact() -> Result<()> {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

    let database = [1; 16];
    let at = |version| TimedCut { basis: Cut::new(database, version), system_time: Timestamp(version as i64) };
    let genesis = DbHead::genesis(database);
    let place = Version(3);
    let carried = |head: &DbHead, version, stamp: &EdepCoverStamp| {
        head.advance(at(version))?.with_edep_cover_stamp(&EdepCoverSection(stamp.clone()))
    };
    let own = stamp(&[entry("000", 1), entry("01", 2), entry("1", 2)]);
    let first = stamp(&[entry("001", 2)]);
    let second = stamp(&[entry("100", 3)]);
    let after_place = stamp(&[entry("0", 9)]);
    let giver_one = carried(&genesis, 2, &first)?;
    let giver_one = carried(&giver_one, 4, &after_place)?;
    let giver_two = carried(&genesis, 2, &second)?;
    let receiver = carried(&genesis, 1, &own)?.fold_shard_record(&ShardRecord::Place {
        places: vec![PlaceRange::of_cells(1, 2)], shard: ShardId(1), epoch: 1, seat: None,
    }, place.0)?;
    let givers = [giver_one.index().as_ref(), giver_two.index().as_ref()];
    let joined = receiver.with_flushed_edep_cover(place, givers)?;
    let expected = own.join(&first.join(&second)?)?;
    assert_eq!(joined.index().edep_cover_at(Version(2)), Some(&own));
    assert_eq!(joined.index().edep_cover_at(place), Some(&expected));
    assert!(first.covered_by(&expected) && second.covered_by(&expected));
    assert!(!after_place.covered_by(&expected));
    assert_eq!(giver_one.index().edep_cover_at(place), Some(&first));
    assert_eq!(giver_two.index().edep_cover_at(place), Some(&second));
    assert_eq!(joined.with_flushed_edep_cover(place, givers)?.index().edep_cover_at(place), Some(&expected));
    Ok(())
}

#[test]
fn edep_ordinary_merge_joins_the_final_register_and_reopens_at_the_root_frontier() -> Result<()> {
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

    let database = [1; 16];
    let write = |head: &DbHead, version, stamp: &EdepCoverStamp| {
        let at = TimedCut { basis: Cut::new(database, version), system_time: Timestamp(version as i64) };
        head.advance(at)?.with_edep_cover_stamp(&EdepCoverSection(stamp.clone()))
    };
    let genesis = DbHead::genesis(database);
    let at_root = stamp(&[entry("00", 2)]);
    let suffix = stamp(&[entry("01", 3)]);
    let own = stamp(&[entry("1", 4)]);
    let root = write(&genesis, 2, &at_root)?;
    let giver = write(&root, 4, &suffix)?;
    let receiver = write(&genesis, 5, &own)?;
    let end = giver.index().edep_cover_at(Version(4)).unwrap();
    let framed = Framed::encode(&EdepCoverSection(end.clone()))?.into_untyped();
    let adopted = Version(6);
    let merged = receiver.with_merge_edep_cover(adopted, Some(&framed))?;
    let expected = own.join(end)?;
    assert_eq!(merged.index().edep_cover_at(Version(5)), Some(&own));
    assert_eq!(merged.index().edep_cover_at(adopted), Some(&expected));
    assert!(at_root.covered_by(&expected) && suffix.covered_by(&expected));
    assert_eq!(merged.with_merge_edep_cover(adopted, Some(&framed))?.index().edep_cover_at(adopted), Some(&expected));
    let snapshots = merged.snapshots()?;
    let inventory = crate::catalog::roots::host_inventory();
    assert!(DbHead::restore_through(&snapshots, &inventory, Version(5)).is_err());
    let reopened = DbHead::restore_through(&snapshots, &inventory, adopted)?;
    assert_eq!(reopened.index().edep_cover_at(adopted), Some(&expected));
    let unstamped = genesis.with_merge_edep_cover(adopted, None)?;
    assert_eq!(unstamped.snapshots()?.encode()?, genesis.snapshots()?.encode()?);
    Ok(())
}

#[test]
fn edep_birth_cover_joins_certified_inputs_only_at_the_first_version() -> Result<()> {
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

    let database = [1; 16];
    let write = |head: &DbHead, version, stamp: &EdepCoverStamp| {
        let at = TimedCut { basis: Cut::new(database, version), system_time: Timestamp(version as i64) };
        head.advance(at)?.with_edep_cover_stamp(&EdepCoverSection(stamp.clone()))
    };
    let genesis = DbHead::genesis(database);
    let home = stamp(&[entry("000", 2)]);
    let remote = stamp(&[entry("01", 3)]);
    let undone = stamp(&[entry("0", 8)]);
    let client = stamp(&[entry("1", 5)]);
    let home_source = write(&genesis, 2, &home)?;
    let owner = write(&genesis, 3, &remote)?;
    let owner = write(&owner, 4, &undone)?;
    let inherited = genesis.with_inherited_edep_cover(Version(3), [home_source.index().as_ref(), owner.index().as_ref()])?;
    let born = inherited.with_edep_cover_at(Version(8), Some(&client))?;
    let parent_at_cut = home.join(&remote)?;
    let expected = parent_at_cut.join(&client)?;
    assert_eq!(born.index().edep_cover_at(Version(7)), Some(&parent_at_cut));
    assert_eq!(born.index().edep_cover_at(Version(8)), Some(&expected));
    assert!(!undone.covered_by(&expected));
    assert!(client.covered_by(&expected));
    Ok(())
}

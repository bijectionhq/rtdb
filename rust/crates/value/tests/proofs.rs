use {rtdb_value::position::ReplicaPosition, rtdb_value::position::SourcePosition, rtdb_value::position::StorageEpoch, rtdb_value::coord::Version};

const LAST_OFFSET: i64 = (1 << 48) - 1;
const EPOCHS: [StorageEpoch; 3] = [StorageEpoch(0), StorageEpoch(1), StorageEpoch(32767)];

#[test]
fn log_positions_pack_and_sort_by_epoch_then_offset() {
    let offsets = [0, 1, LAST_OFFSET - 1, LAST_OFFSET];
    let positions = EPOCHS
        .into_iter()
        .flat_map(|epoch| offsets.map(|offset| (epoch, offset)));
    let mut previous = None;
    for (epoch, offset) in positions {
        let source = SourcePosition::from_epoch_offset(epoch, offset).unwrap();
        let replica = ReplicaPosition::from_epoch_offset(epoch, offset).unwrap();
        assert_eq!((source.epoch(), source.offset()), (epoch, offset));
        assert_eq!((replica.epoch(), replica.offset()), (epoch, offset));
        assert_eq!(source.0, replica.0);
        assert!(previous.is_none_or(|prior| prior < source));
        previous = Some(source);
        for resume_epoch in EPOCHS {
            let expected = if resume_epoch == epoch { offset } else { -1 };
            assert_eq!(source.after_offset(resume_epoch), expected);
            assert_eq!(replica.after_offset(resume_epoch), expected);
        }
    }
}

#[test]
fn log_positions_resume_at_the_empty_prefix_for_negative_ids_and_sentinels() {
    for epoch in EPOCHS {
        for raw in [i64::MIN, -2, -1] {
            assert_eq!(SourcePosition(raw).after_offset(epoch), -1);
            assert_eq!(ReplicaPosition(raw).after_offset(epoch), -1);
        }
        assert_eq!(
            SourcePosition::from_epoch_offset(epoch, -1)
                .unwrap()
                .after_offset(epoch),
            -1
        );
        assert_eq!(
            ReplicaPosition::from_epoch_offset(epoch, -1)
                .unwrap()
                .after_offset(epoch),
            -1
        );
    }
}

#[test]
fn log_positions_reject_unrepresentable_epochs() {
    for epoch in [i32::MIN, -1, 32768, i32::MAX].map(StorageEpoch) {
        for offset in [-1, 0, LAST_OFFSET] {
            assert_eq!(
                SourcePosition::from_epoch_offset(epoch, offset)
                    .unwrap_err()
                    .code.name,
                "rtdb.budget/invalid-log-epoch"
            );
            assert_eq!(
                ReplicaPosition::from_epoch_offset(epoch, offset)
                    .unwrap_err()
                    .code.name,
                "rtdb.budget/invalid-log-epoch"
            );
        }
    }
}

#[test]
fn log_positions_convert_nonnegative_offsets_to_one_based_ordinals() {
    for offset in [0, 1, LAST_OFFSET, i64::MAX] {
        assert_eq!(
            Version::from_zero_based_offset(offset),
            Some(Version(offset as u64 + 1))
        );
    }
    for offset in [i64::MIN, -2, -1] {
        assert_eq!(Version::from_zero_based_offset(offset), None);
    }
}

#[test]
fn log_positions_reject_offsets_outside_the_empty_prefix_and_record_range() {
    for epoch in EPOCHS {
        for offset in [i64::MIN, -2, LAST_OFFSET + 1, i64::MAX] {
            assert_eq!(
                SourcePosition::from_epoch_offset(epoch, offset)
                    .unwrap_err()
                    .code.name,
                "rtdb.budget/invalid-log-offset",
            );
            assert_eq!(
                ReplicaPosition::from_epoch_offset(epoch, offset)
                    .unwrap_err()
                    .code.name,
                "rtdb.budget/invalid-log-offset",
            );
        }
    }
}

use rtdb_fold::intake::{ResumePoint, Watermarks};
use rtdb_types::{
    Anomaly, Result, SourcePosition, StorageEpoch, Timestamp,
    kernel::{Coord, Intake, Src},
};

/// Source ordering comes from the stream epoch and the offset assigned by its provider.
pub(super) fn source_intake(epoch: StorageEpoch, position: SourcePosition) -> Result<Intake> {
    let offset =
        u64::try_from(position.after_offset(epoch)).map_err(|_| invalid_source_cursor())?;
    Ok(Intake {
        src: Src::Source,
        coord: Coord {
            t: Timestamp(i64::from(epoch.0)),
            ord: offset,
        },
    })
}

pub(super) fn source_replay_after(
    watermarks: &Watermarks,
    epoch: StorageEpoch,
) -> Result<SourcePosition> {
    let at = match watermarks.resume_point(&Src::Source) {
        ResumePoint::Start => return SourcePosition::from_epoch_offset(epoch, -1),
        ResumePoint::At(at) => at,
        ResumePoint::Exhausted => return Err(invalid_source_cursor()),
    };
    let stream_epoch = i64::from(epoch.0);
    if at.t.0 < stream_epoch {
        return SourcePosition::from_epoch_offset(epoch, -1);
    }
    if at.t.0 != stream_epoch {
        return Err(invalid_source_cursor());
    }

    // The provider seeks strictly after a retained frame, including sparse byte-offset logs.
    let after = at
        .ord
        .checked_sub(1)
        .and_then(|offset| i64::try_from(offset).ok())
        .ok_or_else(invalid_source_cursor)?;
    SourcePosition::from_epoch_offset(epoch, after).map_err(|_| invalid_source_cursor())
}

fn invalid_source_cursor() -> Anomaly {
    Anomaly::fault(
        "rtdb/journal-regressed",
        "The installed source watermark is outside the configured journal",
    )
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn intake_resume_seeks_after_the_folded_source_coordinate() {
        let epoch = StorageEpoch(5);
        let source = SourcePosition::from_epoch_offset(epoch, 8192).unwrap();
        let intake = source_intake(epoch, source).unwrap();
        let watermarks = Watermarks::from_checkpoint(BTreeMap::from([(intake.src, intake.coord)]));
        assert_eq!(source_replay_after(&watermarks, epoch).unwrap(), source);
        let next_epoch = StorageEpoch(6);
        assert_eq!(
            source_replay_after(&watermarks, next_epoch).unwrap(),
            SourcePosition::from_epoch_offset(next_epoch, -1).unwrap()
        );
        assert_eq!(
            source_replay_after(&watermarks, StorageEpoch(4))
                .unwrap_err()
                .code,
            "rtdb/journal-regressed"
        );
        assert!(source_intake(next_epoch, source).is_err());
    }

    #[test]
    fn intake_resume_starts_at_the_source_floor_and_refuses_exhausted_positions() {
        let epoch = StorageEpoch(0);
        assert_eq!(
            source_replay_after(&Watermarks::default(), epoch).unwrap(),
            SourcePosition(-1)
        );
        let exhausted = Watermarks::from_checkpoint(BTreeMap::from([(
            Src::Source,
            Coord {
                t: Timestamp(0),
                ord: u64::MAX,
            },
        )]));
        assert_eq!(
            source_replay_after(&exhausted, epoch).unwrap_err().code,
            "rtdb/journal-regressed"
        );
    }
}

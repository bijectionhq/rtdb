use rtdb_types::{Anomaly, Result, kernel::Pos};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TrimPlan {
    AlreadyTrimmed,
    DeleteBefore(i64),
    RefreshLedger { broker_floor: i64 },
    ConfirmHead { observed_end: i64 },
}

/// Translates an authorized inclusive raw cut into Kafka's exclusive offset.
pub(super) fn plan(through: Pos, broker_floor: i64, broker_end: i64) -> Result<TrimPlan> {
    if broker_floor < 0 || broker_end < broker_floor {
        return Err(Anomaly::fault(
            "rtdb.kafka/invalid-watermarks",
            "Kafka returned an invalid retained interval",
        ));
    }
    let delete_before = i64::try_from(through.0).map_err(|_| {
        Anomaly::fault(
            "rtdb.kafka/invalid-trim-position",
            "The committed raw cut has no Kafka offset",
        )
    })?;
    Ok(if delete_before < broker_floor {
        TrimPlan::RefreshLedger { broker_floor }
    } else if delete_before == broker_floor {
        TrimPlan::AlreadyTrimmed
    } else if delete_before > broker_end {
        TrimPlan::ConfirmHead {
            observed_end: broker_end,
        }
    } else {
        TrimPlan::DeleteBefore(delete_before)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trim_translates_the_inclusive_raw_cut_to_an_exclusive_broker_offset() {
        assert_eq!(plan(Pos(0), 0, 3).unwrap(), TrimPlan::AlreadyTrimmed);
        assert_eq!(plan(Pos(1), 0, 3).unwrap(), TrimPlan::DeleteBefore(1));
        assert_eq!(plan(Pos(3), 0, 3).unwrap(), TrimPlan::DeleteBefore(3));
        assert_eq!(
            plan(Pos(i64::MAX as u64), 0, i64::MAX).unwrap(),
            TrimPlan::DeleteBefore(i64::MAX),
        );
        assert!(plan(Pos(u64::MAX), 0, i64::MAX).is_err());
    }

    #[test]
    fn trim_rechecks_unexplained_floors_and_lower_observed_heads() {
        assert_eq!(plan(Pos(4), 4, 9).unwrap(), TrimPlan::AlreadyTrimmed);
        assert_eq!(
            plan(Pos(4), 5, 9).unwrap(),
            TrimPlan::RefreshLedger { broker_floor: 5 },
        );
        assert_eq!(
            plan(Pos(4), 0, 3).unwrap(),
            TrimPlan::ConfirmHead { observed_end: 3 },
        );
        assert!(plan(Pos(4), -1, 3).is_err());
        assert!(plan(Pos(4), 4, 3).is_err());
    }
}

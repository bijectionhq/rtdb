use rtdb_value::calendar::CivilDate;
use rtdb_value::{error::Result, timestamp::Timestamp};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecencyPartition {
    Week,
    Month,
    Quarter,
    Year,
}

pub fn recency_partition(recency: Timestamp, partition: RecencyPartition) -> Result<CivilDate> {
    let epoch_day =
        recency.0.div_euclid(86_400_000_000) - i64::from(recency.0.rem_euclid(86_400_000_000) == 0);
    let date = CivilDate::from_epoch_day(epoch_day)?;
    match partition {
        RecencyPartition::Week => date.plus_days(i64::from(8 - date.iso_day_of_week())),
        RecencyPartition::Month => {
            CivilDate::from_ymd(date.year(), date.month(), 1)?.plus_months(1)
        }
        RecencyPartition::Quarter => {
            CivilDate::from_ymd(date.year(), (date.month() - 1) / 3 * 3 + 1, 1)?.plus_months(3)
        }
        RecencyPartition::Year => CivilDate::from_ymd(date.year() + 1, 1, 1),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A read skips a file whose date is at or before its floor, so the date must not precede the recency of any row.
    #[test]
    fn a_partition_date_is_never_before_the_recency_it_holds() {
        const DAY: i64 = 86_400_000_000;
        for day in (-800..800).chain(10_950..12_050) {
            for micros in [day * DAY, day * DAY + 1, day * DAY + DAY - 1] {
                for partition in [RecencyPartition::Week, RecencyPartition::Month, RecencyPartition::Quarter, RecencyPartition::Year] {
                    let date = recency_partition(Timestamp(micros), partition).unwrap();
                    assert!(date.epoch_day() * DAY >= micros, "{partition:?} {micros} {date:?}");
                }
            }
        }
    }
}

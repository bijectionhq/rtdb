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

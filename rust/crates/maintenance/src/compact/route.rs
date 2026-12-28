use rtdb_storage_encoding::calendar::CivilDate;
use rtdb_value::{error::Result, timestamp::Timestamp};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod route_step;
use route_step::{self as step, Span};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecencyPartition {
    Week,
    Month,
    Quarter,
    Year,
}

pub fn recency_partition(recency: Timestamp, partition: RecencyPartition) -> Result<CivilDate> {
    let date = CivilDate::from_epoch_day(step::day_before(recency.0))?;
    match partition {
        RecencyPartition::Week => date.plus_days(step::days_to_monday(date.iso_day_of_week())),
        RecencyPartition::Month => next_span(date, Span::Month),
        RecencyPartition::Quarter => next_span(date, Span::Quarter),
        RecencyPartition::Year => next_span(date, Span::Year),
    }
}

/// The first day after the period that holds `date`.
fn next_span(date: CivilDate, span: Span) -> Result<CivilDate> {
    let first = CivilDate::from_ymd(date.year(), step::first_month(span, date.month()), 1)?;
    first.plus_months(step::span_months(span))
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

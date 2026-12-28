use rtdb_storage_encoding::{temporal_text::iso_interval::{self, IsoRefusal}, value::Value};

use crate::transit::refusal::TransitRefusal;

pub(crate) fn matches_interval(text: &str) -> bool {
    let Some(text) = text.strip_prefix('-').unwrap_or(text).strip_prefix('P') else { return false; };
    let (period, time) = text.split_once('T').map_or((text, ""), |parts| parts);
    period.bytes().all(|byte| byte.is_ascii_digit() || b"-YMWD".contains(&byte))
        && time.bytes().all(|byte| byte.is_ascii_digit() || b"-HMS.".contains(&byte))
}

pub(crate) fn period_duration(period: &str, text: &str) -> Result<Value, TransitRefusal> {
    let (months, days) = iso_interval::period(period).map_err(refused)?;
    let (seconds, nanos) = iso_interval::duration(text).map_err(refused)?;
    if days == 0 && seconds == 0 && nanos == 0 {
        return Ok(Value::IntervalYearMonth(months));
    }
    if months == 0 {
        let nanoseconds = iso_interval::duration_nanos(seconds, nanos).map_err(refused)?;
        return Ok(if nanoseconds % 1_000_000 == 0 {
            Value::IntervalMonthDayMicro { months: 0, days, nanoseconds }
        } else {
            Value::IntervalMonthDayNano { months: 0, days, nanoseconds }
        });
    }
    let (days, nanoseconds) = match iso_interval::duration_nanos(seconds, nanos) {
        Ok(nanoseconds) => (days, nanoseconds),
        Err(_) => {
            let extra_days = seconds / 86_400;
            let total_days = i64::from(days)
                .checked_add(extra_days)
                .and_then(|value| i32::try_from(value).ok())
                .ok_or_else(|| malformed("Interval days overflow"))?;
            (total_days, iso_interval::duration_nanos(seconds % 86_400, nanos).map_err(refused)?)
        }
    };
    Ok(Value::IntervalMonthDayNano { months, days, nanoseconds })
}

fn refused(refusal: IsoRefusal) -> TransitRefusal {
    malformed(refusal.to_string())
}

fn malformed(message: impl Into<String>) -> TransitRefusal {
    TransitRefusal::Malformed(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_period_and_a_duration_follow_the_java_spellings() {
        assert_eq!(period_duration("+p1y2m", "PT0S").unwrap(), Value::IntervalYearMonth(14));
        assert_eq!(period_duration("P0D", "pt1,5s").unwrap(), Value::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: 1_500_000_000 });
        assert_eq!(period_duration("P0D", "P1Dt").unwrap(), period_duration("P0D", "P1D").unwrap());
        for (period, duration) in [("P", "PT0S"), ("1D", "PT0S"), ("P1D1Y", "PT0S"), ("P2147483648D", "PT0S"), ("P0D", "PT"), ("P0D", "P1DT"), ("P0D", "PT1S1M")] {
            assert!(matches!(period_duration(period, duration), Err(TransitRefusal::Malformed(_))), "{period} {duration}");
        }
    }
}

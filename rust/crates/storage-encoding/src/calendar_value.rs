use crate::calendar::{CalendarDate, physical::{self, PhysicalDate}};

use {rtdb_value::error::{Anomaly, Result}, crate::value::Value};

pub trait CalendarValue {
    fn object_value(self) -> Result<Value>;
    fn expression_value(self) -> Result<Value>;
}

impl CalendarValue for CalendarDate {
    fn object_value(self) -> Result<Value> {
        physical_value(self).ok_or_else(|| Anomaly::from_code(rtdb_value::errors::DATE_OUT_OF_RANGE, format!("Date {} is outside the range of its Arrow date type", self.date())))
    }

    fn expression_value(self) -> Result<Value> {
        physical_value(self).ok_or_else(|| Anomaly::from_code(rtdb_value::errors::OVERFLOW_ERROR, "data exception - overflow error"))
    }
}

pub(crate) fn physical_value(date: CalendarDate) -> Option<Value> {
    match physical::encode(date.date().epoch_day(), date.unit())? {
        PhysicalDate::Day(days) => Some(Value::DateDay(days)),
        PhysicalDate::Millisecond(millis) => Some(Value::DateMilli(millis)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::calendar::{CivilDate, DateUnit, MILLIS_PER_DAY};

    #[test]
    fn both_storage_units_keep_the_last_exact_day_and_refuse_the_next() {
        for (unit, first, last) in [
            (DateUnit::Day, i64::from(i32::MIN), i64::from(i32::MAX)),
            (DateUnit::Millisecond, i64::MIN / MILLIS_PER_DAY, i64::MAX / MILLIS_PER_DAY),
        ] {
            for days in [first, -1, 0, last] {
                let date = CalendarDate::new(CivilDate::from_epoch_day(days).unwrap(), unit);
                let expected = match unit {
                    DateUnit::Day => Value::DateDay(i32::try_from(days).unwrap()),
                    DateUnit::Millisecond => Value::DateMilli(days * MILLIS_PER_DAY),
                };
                assert_eq!(date.object_value().unwrap(), expected);
                assert_eq!(date.expression_value().unwrap(), expected);
                assert_eq!(expected.date_days(), Some(days));
            }
            for days in [first - 1, last + 1] {
                let civil = CivilDate::from_epoch_day(days).unwrap();
                let date = CalendarDate::new(civil, unit);
                assert_eq!(Value::calendar_date(civil, unit), Value::Date(date));
                assert_eq!(date.object_value().unwrap_err().code.name, rtdb_value::errors::DATE_OUT_OF_RANGE.name);
                assert_eq!(date.expression_value().unwrap_err().code.name, rtdb_value::errors::OVERFLOW_ERROR.name);
            }
        }
    }
}

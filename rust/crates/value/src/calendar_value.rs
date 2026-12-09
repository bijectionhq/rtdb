use crate::calendar::{CalendarDate, DateUnit};

use crate::{error::{Anomaly, Result}, value::Value};

pub trait CalendarValue {
    fn object_value(self) -> Result<Value>;
    fn expression_value(self) -> Result<Value>;
}

impl CalendarValue for CalendarDate {
    fn object_value(self) -> Result<Value> {
        physical_value(self).ok_or_else(|| Anomaly::from_code(crate::errors::DATE_OUT_OF_RANGE, format!("Date {} is outside the range of its Arrow date type", self.date())))
    }

    fn expression_value(self) -> Result<Value> {
        physical_value(self).ok_or_else(|| Anomaly::from_code(crate::errors::OVERFLOW_ERROR, "data exception - overflow error"))
    }
}

pub(crate) fn physical_value(date: CalendarDate) -> Option<Value> {
    let days = date.date().epoch_day();
    match date.unit() {
        DateUnit::Day => i32::try_from(days).ok().map(Value::DateDay),
        DateUnit::Millisecond => days.checked_mul(crate::calendar::MILLIS_PER_DAY).map(Value::DateMilli),
    }
}

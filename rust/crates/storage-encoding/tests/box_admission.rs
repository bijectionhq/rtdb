#![cfg(feature = "arrow")]

use rtdb_storage_encoding::calendar::{CivilDate, DateUnit};
use rtdb_storage_encoding::value::Value;

#[test]
fn a_date_past_its_expression_range_is_refused_also_inside_a_list() {
    let mut millis = Value::calendar_date(CivilDate::MAX, DateUnit::Millisecond);
    assert_eq!(millis.admit_expression_dates().unwrap_err().code.name, "rtdb.lang/overflow-error");
    let mut list = Value::list(vec![Value::calendar_date(CivilDate::MAX, DateUnit::Day)]);
    assert!(list.admit_expression_dates().is_err());
}

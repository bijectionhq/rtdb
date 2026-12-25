use crate::sql_step;
use rtdb_plan::{Expr, ScalarId as F};
use rtdb_value::error::{Anomaly, Result};

pub(crate) fn overlaps(periods: Vec<Expr>) -> Result<Expr> {
    if !sql_step::overlaps_arity_valid(periods.len()) { return Err(Anomaly::from_code(rtdb_lang::errors::INVALID_FUNCTION_ARITY, "OVERLAPS requires at least two periods")); }
    Expr::call(F::PeriodOverlaps, periods)
}

pub(crate) fn instant_type() -> rtdb_value::logical::LogicalType {
    rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Timestamp {
        unit: rtdb_value::logical::TimeUnit::Microsecond,
        timezone: Some("UTC".to_owned()),
    })
}

pub(crate) fn timestamp_literal(value: i64) -> Expr {
    Expr::Literal(rtdb_value::value::Value::instant(value, rtdb_value::logical::TimeUnit::Microsecond, "UTC"))
}

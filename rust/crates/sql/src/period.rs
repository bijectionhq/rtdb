use rtdb_plan::{BinaryOp as B, Expr, ScalarId as F};
use rtdb_value::error::{Anomaly, Result};

fn lower(period: &Expr) -> Result<Expr> { Expr::call(F::Lower, vec![period.clone()]) }
fn upper(period: &Expr) -> Result<Expr> {
    Ok(Expr::Coalesce(vec![Expr::call(F::Upper, vec![period.clone()])?, timestamp_literal(i64::MAX)]))
}

pub(crate) fn predicate(name: &str, left: Expr, right: Expr) -> Result<Expr> {
    if name == "contains" { return Expr::call(F::PeriodContains, vec![left, right]); }
    let (lf, lt, rf, rt) = (lower(&left)?, upper(&left)?, lower(&right)?, upper(&right)?);
    let comparison = |op, left, right| Expr::binary(op, left, right);
    let and = |left, right| Expr::binary(B::And, left, right);
    Ok(match name {
        "overlaps" => and(comparison(B::Lt, lf, rt), comparison(B::Gt, lt, rf)),
        "equals" => and(comparison(B::Eq, lf, rf), comparison(B::IsNotDistinctFrom, Expr::call(F::Upper, vec![left])?, Expr::call(F::Upper, vec![right])?)),
        "strictly_contains" => and(comparison(B::Lt, lf, rf), comparison(B::Gt, lt, rt)),
        "strictly_overlaps" => and(comparison(B::Gt, lf, rf), comparison(B::Lt, lt, rt)),
        "precedes" => comparison(B::LtEq, lt, rf),
        "strictly_precedes" => comparison(B::Lt, lt, rf),
        "immediately_precedes" => comparison(B::Eq, lt, rf),
        "succeeds" => comparison(B::GtEq, lf, rt),
        "strictly_succeeds" => comparison(B::Gt, lf, rt),
        "immediately_succeeds" => comparison(B::Eq, lf, rt),
        "lags" => and(comparison(B::GtEq, lf, rf), comparison(B::Gt, lt, rt)),
        "strictly_lags" => and(comparison(B::Gt, lf, rf), comparison(B::Gt, lt, rt)),
        "immediately_lags" => and(comparison(B::Eq, lf, rf), comparison(B::Gt, lt, rt)),
        "leads" => and(comparison(B::Lt, lf, rf), comparison(B::LtEq, lt, rt)),
        "strictly_leads" => and(comparison(B::Lt, lf, rf), comparison(B::Lt, lt, rt)),
        "immediately_leads" => and(comparison(B::Lt, lf, rf), comparison(B::Eq, lt, rt)),
        _ => return Err(Anomaly::from_code(crate::errors::PERIOD_PREDICATE, format!("Unknown period predicate: {name}"))),
    })
}

pub(crate) fn overlaps(periods: Vec<Expr>) -> Result<Expr> {
    if periods.len() < 2 { return Err(Anomaly::from_code(rtdb_lang::errors::INVALID_FUNCTION_ARITY, "OVERLAPS requires at least two periods")); }
    let lower = periods.iter().map(lower).collect::<Result<Vec<_>>>()?;
    let upper = periods.iter().map(upper).collect::<Result<Vec<_>>>()?;
    Ok(Expr::binary(B::Lt, Expr::call(F::Greatest, lower)?, Expr::call(F::Least, upper)?))
}

pub(crate) fn instant_type() -> rtdb_value::logical::LogicalType {
    rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Timestamp {
        unit: rtdb_value::logical::TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    })
}

pub(crate) fn timestamp_literal(value: i64) -> Expr {
    Expr::Literal(rtdb_value::value::Value::Timestamp { value, unit: rtdb_value::logical::TimeUnit::Microsecond, timezone: Some("UTC".into()) })
}

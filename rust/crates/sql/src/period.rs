use rtdb_plan::{BinaryOp as B, Expr, ScalarId as F, UnaryOp};
use rtdb_value::{error::{Anomaly, Result}, value::Value};

/// The start of a period, before every instant where it is open. NULL for a period that is NULL.
fn lower(period: &Expr) -> Result<Expr> { bound(period, F::Lower, i64::MIN) }

/// The end of a period, after every instant where it is open. NULL for a period that is NULL.
fn upper(period: &Expr) -> Result<Expr> { bound(period, F::Upper, i64::MAX) }

/// LOWER and UPPER are NULL for an open end as for a missing period, which a comparison must tell apart.
fn bound(period: &Expr, side: F, open: i64) -> Result<Expr> {
    let known = Expr::Coalesce(vec![Expr::call(side, vec![period.clone()])?, timestamp_literal(open)]);
    Ok(Expr::Case { branches: vec![(Expr::unary(UnaryOp::IsNotNull, period.clone()), known)], otherwise: Box::new(Expr::Literal(Value::Null)) })
}

pub(crate) fn predicate(name: &str, left: Expr, right: Expr) -> Result<Expr> {
    match name {
        "contains" => return Expr::call(F::PeriodContains, vec![left, right]),
        "equals" => return Expr::call(F::PeriodEquals, vec![left, right]),
        "overlaps" => return overlaps(vec![left, right]),
        _ => {}
    }
    let (lf, lt, rf, rt) = (lower(&left)?, upper(&left)?, lower(&right)?, upper(&right)?);
    let comparison = |op, left, right| Expr::binary(op, left, right);
    let and = |left, right| Expr::binary(B::And, left, right);
    Ok(match name {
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
    Expr::call(F::PeriodOverlaps, periods)
}

pub(crate) fn instant_type() -> rtdb_value::logical::LogicalType {
    rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Timestamp {
        unit: rtdb_value::logical::TimeUnit::Microsecond,
        timezone: Some("UTC".to_owned()),
    })
}

pub(crate) fn timestamp_literal(value: i64) -> Expr {
    Expr::Literal(rtdb_value::value::Value::Timestamp { value, unit: rtdb_value::logical::TimeUnit::Microsecond, timezone: Some("UTC".to_owned()) })
}

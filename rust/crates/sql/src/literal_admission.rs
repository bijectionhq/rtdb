use std::collections::BTreeMap;

use rtdb_sql_syntax::{Span, ast};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::value::Value};

use crate::errors::{error, grammar_rejected};
use crate::planning_diagnostic::PlanningDiagnostic;
use crate::sql_step;
use crate::syntax_walk::{SyntaxReader, read_expr, read_statement};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum TemporalLiteralKind {
    Date,
    Time,
    Timestamp,
    Interval,
}

impl TemporalLiteralKind {
    fn parse(self, input: &str) -> std::result::Result<Value, Option<String>> {
        match self {
            Self::Interval => rtdb_storage_encoding::temporal_text::parse_interval_literal(input).map_err(|error| error.message().map(str::to_owned)),
            Self::Date => rtdb_storage_encoding::sql_time::parse_sql_date_literal(input)
                .map(|date| Value::calendar_date(date, rtdb_storage_encoding::calendar::DateUnit::Day))
                .map_err(|error| error.message),
            Self::Timestamp => rtdb_storage_encoding::sql_time::parse_sql_timestamp_literal(input)
                .and_then(|(value, unit, timezone)| Value::timestamp(value, unit, timezone))
                .map_err(|error| error.message),
            Self::Time => rtdb_storage_encoding::sql_time::validate_sql_time_literal(input)
                .map(|_| Value::Utf8(input.to_owned()))
                .map_err(|error| error.message),
        }
    }

    fn names(self) -> (&'static str, &'static str) {
        match self {
            Self::Date => ("date", "d-str"),
            Self::Time => ("time", "t-str"),
            Self::Timestamp => ("timestamp", "ts-str"),
            Self::Interval => ("interval", "i-str"),
        }
    }
}

type LiteralKey = (Span, TemporalLiteralKind);

struct RejectedLiteral {
    kind: TemporalLiteralKind,
    input: String,
    cause: Option<String>,
}

#[derive(Default)]
pub(crate) struct LiteralAdmission {
    ordered: Vec<(LiteralKey, Value)>,
    out_of_order: BTreeMap<LiteralKey, Value>,
    rejected: Vec<RejectedLiteral>,
}

impl LiteralAdmission {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub fn temporal(&mut self, occurrence: Span, kind: TemporalLiteralKind, input: &str) -> Value {
        let key = (occurrence, kind);
        let mut admit = || {
            let parsed = kind.parse(input).map_err(|cause| {
                self.rejected.push(RejectedLiteral { kind, input: input.to_owned(), cause });
            });
            sql_step::admitted_value(parsed, Value::Null)
        };
        // Most syntax visits increase by source offset. Append those once, then search
        // them during binding. A different visit order must never shift the whole prefix.
        if self.ordered.last().is_none_or(|(last, _)| *last < key) {
            let value = admit();
            self.ordered.push((key, value.clone()));
            return value;
        }
        let index = self.ordered.partition_point(|(seen, _)| *seen < key);
        if let Some(((span, seen), value)) = self.ordered.get(index)
            && sql_step::same_literal(*span == occurrence, *seen == kind)
        {
            return value.clone();
        }
        self.out_of_order.entry(key).or_insert_with(admit).clone()
    }

    pub fn check(&self) -> Result<()> {
        let mut errors = self.rejected.iter().map(|entry| {
            let (kind, key) = entry.kind.names();
            let input = &entry.input;
            PlanningDiagnostic::new(format!(
                "Cannot parse {kind}: {input} - failed with message {}",
                sql_step::parse_message(entry.cause.as_deref())
            ))
            .with_detail(key, input.clone())
            .with_detail("msg", serde_json::json!(entry.cause))
        });
        match errors.next() {
            Some(first) => Err(first.into_anomaly(errors)),
            None => Ok(()),
        }
    }

    pub(crate) fn admit_expression_literals(&mut self, expr: &ast::Expr) -> Result<()> {
        read_expr(self, expr)
    }

    pub(crate) fn admit_statement_literals(&mut self, statement: &ast::Statement) -> Result<()> {
        read_statement(self, statement)
    }

    pub(crate) fn interval_literal(
        &mut self,
        value: &str,
        value_span: Span,
        negative: bool,
        leading: Option<ast::DateTimeField>,
        leading_precision: Option<u64>,
        trailing: Option<ast::DateTimeField>,
        fractional_precision: Option<u64>,
    ) -> Result<rtdb_plan::Expr> {
        use rtdb_plan::{CastTarget, Expr, IntervalField, IntervalQualifier};
        let expression = if let Some(start) = leading {
            let literal_value = Expr::Literal(Value::Utf8(value.to_owned()));
            let start = crate::types::interval_field(start)?;
            let fractional = sql_step::interval_literal_fractional(
                start == IntervalField::Second,
                trailing.is_some(),
                leading_precision,
                fractional_precision,
            )
            .ok_or_else(|| error("Unsupported interval leading precision"))?;
            let qualifier = IntervalQualifier {
                start,
                end: trailing.map(crate::types::interval_field).transpose()?,
                leading_precision: Some(2),
                fractional_precision: Some(i64::try_from(fractional).map_err(error)?),
            };
            Expr::cast(literal_value, CastTarget::Interval(qualifier))?
        } else {
            Expr::Literal(self.temporal(value_span, TemporalLiteralKind::Interval, value))
        };
        Ok(if negative {
            Expr::unary(rtdb_plan::UnaryOp::Negate, expression)
        } else {
            expression
        })
    }
}

pub(crate) fn temporal_kind(data_type: &ast::DataType) -> Option<TemporalLiteralKind> {
    use ast::DataType as D;
    match data_type {
        D::Date => Some(TemporalLiteralKind::Date),
        D::Timestamp { precision, is_timestamptz, .. } =>
            sql_step::plain_temporal(*precision, *is_timestamptz, TemporalLiteralKind::Timestamp),
        D::Time { precision, with_time_zone } =>
            sql_step::plain_temporal(*precision, *with_time_zone, TemporalLiteralKind::Time),
        _ => None,
    }
}

fn typed_string_kind(data_type: &ast::DataType) -> Result<Option<TemporalLiteralKind>> {
    use ast::DataType as D;
    match data_type {
        D::Uuid | D::Uri | D::Keyword | D::Duration(None) => Ok(None),
        other => temporal_kind(other).map(Some)
            .ok_or_else(|| grammar_rejected(format!("Typed string literal {other:?}"))),
    }
}

impl SyntaxReader for LiteralAdmission {
    type Stop = Anomaly;

    fn literal(&mut self, literal: &ast::Literal) -> Result<()> {
        match literal {
            ast::Literal::TypedString { data_type, value, value_span } => {
                if let Some(kind) = typed_string_kind(data_type)? {
                    self.temporal(*value_span, kind, value);
                }
            }
            ast::Literal::Interval { value, value_span, leading: None, .. } => {
                self.temporal(*value_span, TemporalLiteralKind::Interval, value);
            }
            ast::Literal::Interval { leading: Some(_), .. }
            | ast::Literal::Null | ast::Literal::Bool(_) | ast::Literal::Number(_) | ast::Literal::String(_) => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{LiteralAdmission, Span, TemporalLiteralKind as Kind, Value};

    #[test]
    fn temporal_admission_reuses_each_span_and_kind_and_keeps_first_error_order() {
        let mut literals = LiteralAdmission::new();
        let same = Span::new(25, 35);
        let first = literals.temporal(same, Kind::Date, "1970-01-02");
        assert_eq!(first, Value::DateDay(1));
        assert_eq!(literals.temporal(same, Kind::Date, "ignored"), first);
        assert_eq!(literals.temporal(same, Kind::Time, "invalid-time"), Value::Null);
        assert_eq!(literals.temporal(Span::new(1, 11), Kind::Date, "invalid-date"), Value::Null);
        assert_eq!(literals.temporal(same, Kind::Time, "12:00:00"), Value::Null);
        assert_eq!(literals.temporal(Span::new(1, 11), Kind::Date, "1970-01-03"), Value::Null);
        assert_eq!(literals.temporal(Span::new(40, 50), Kind::Date, "invalid-date"), Value::Null);
        assert_eq!(literals.temporal(same, Kind::Date, "ignored"), first);
        let error = literals.check().unwrap_err();
        let errors = error.context["errors"].as_array().unwrap();
        assert_eq!(errors.len(), 3);
        assert_eq!(errors[0]["t-str"], "invalid-time");
        assert_eq!(errors[1]["d-str"], "invalid-date");
        assert_eq!(errors[2]["d-str"], "invalid-date");
    }
}

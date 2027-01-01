use rtdb_sql_syntax::{Span, ast};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::value::Value};

use crate::errors::{error, grammar_rejected};
use crate::planning_diagnostic::PlanningDiagnostic;
use crate::sql_step;
use crate::syntax_walk::{SyntaxReader, read_expr, read_statement};

#[derive(Clone, Copy, PartialEq, Eq)]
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

struct AdmittedLiteral {
    occurrence: Span,
    kind: TemporalLiteralKind,
    input: String,
    parsed: std::result::Result<Value, Option<String>>,
}

#[derive(Default)]
pub(crate) struct LiteralAdmission {
    temporal: Vec<AdmittedLiteral>,
}

impl LiteralAdmission {
    pub(crate) fn new() -> Self {
        Self { temporal: Vec::new() }
    }

    pub fn temporal(&mut self, occurrence: Span, kind: TemporalLiteralKind, input: &str) -> Value {
        if let Some(admitted) = self
            .temporal
            .iter()
            .find(|entry| sql_step::same_literal(entry.occurrence == occurrence, entry.kind == kind))
        {
            return sql_step::admitted_value(admitted.parsed.clone(), Value::Null);
        }
        let parsed = kind.parse(input);
        let value = sql_step::admitted_value(parsed.clone(), Value::Null);
        self.temporal.push(AdmittedLiteral {
            occurrence,
            kind,
            input: input.to_owned(),
            parsed,
        });
        value
    }

    pub fn check(&self) -> Result<()> {
        let mut errors = self.temporal.iter().filter_map(|entry| {
            let cause = entry.parsed.as_ref().err()?;
            let (kind, key) = entry.kind.names();
            let input = &entry.input;
            Some(
                PlanningDiagnostic::new(format!(
                    "Cannot parse {kind}: {input} - failed with message {}",
                    sql_step::parse_message(cause.as_deref())
                ))
                .with_detail(key, input.clone())
                .with_detail("msg", serde_json::json!(cause)),
            )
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

use rtdb_sql_syntax::{Span, ast};
use rtdb_value::{error::Result, logical::TimeUnit, value::Value};

use crate::bind::{error, grammar_rejected};
use crate::planning_diagnostic::PlanningDiagnostic;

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
            Self::Interval => rtdb_value::temporal_text::parse_interval_literal(input).map_err(|error| error.message().map(str::to_owned)),
            Self::Date => rtdb_value::sql_time::parse_sql_date_literal(input)
                .map(|date| Value::calendar_date(date, rtdb_value::calendar::DateUnit::Day))
                .map_err(|error| error.message),
            Self::Timestamp => rtdb_value::sql_time::parse_sql_timestamp_micros(input)
                .map(|(value, timezone)| Value::Timestamp { value, unit: TimeUnit::Microsecond, timezone })
                .map_err(|error| error.message),
            Self::Time => rtdb_value::sql_time::validate_sql_time_literal(input)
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
            .find(|entry| entry.occurrence == occurrence && entry.kind == kind)
        {
            return admitted.parsed.clone().unwrap_or(Value::Null);
        }
        let parsed = kind.parse(input);
        let value = parsed.clone().unwrap_or(Value::Null);
        self.temporal.push(AdmittedLiteral {
            occurrence,
            kind,
            input: input.to_owned(),
            parsed,
        });
        value
    }

    pub fn has_errors(&self) -> bool {
        self.temporal.iter().any(|entry| entry.parsed.is_err())
    }

    pub fn check(&self) -> Result<()> {
        let mut errors = self.temporal.iter().filter_map(|entry| {
            let cause = entry.parsed.as_ref().err()?;
            let (kind, key) = entry.kind.names();
            let input = &entry.input;
            Some(
                PlanningDiagnostic::new(format!(
                    "Cannot parse {kind}: {input} - failed with message {}",
                    cause.as_deref().unwrap_or("null")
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
        admit_expr(self, expr)
    }

    pub(crate) fn admit_statement_literals(&mut self, statement: &ast::Statement) -> Result<()> {
        admit_statement(self, statement)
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
            let fractional = match (start, trailing, leading_precision, fractional_precision) {
                (IntervalField::Second, None, Some(precision), None) => precision,
                (_, _, None, precision) => precision.unwrap_or(6),
                _ => return Err(error("Unsupported interval leading precision")),
            };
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

fn admit_statement(admission: &mut LiteralAdmission, statement: &ast::Statement) -> Result<()> {
    match statement {
        ast::Statement::Query(query) => admit_query(admission, query),
        ast::Statement::Insert(insert) => {
            match & insert.source {
                ast::InsertSource::Query(query) => admit_query(admission, query)?,
                ast::InsertSource::Records(records) => {
                    for expr in records {
                        admit_expr(admission, expr)?;
                    }
                }
            }
            admit_select_items(admission, &insert.returning)
        }
        ast::Statement::Update(update) => {
            for clause in &update.temporal {
                admit_temporal(admission, &clause.spec)?;
            }
            for assignment in &update.assignments {
                admit_expr(admission, &assignment.value)?;
            }
            for table in &update.from {
                admit_table_with_joins(admission, table)?;
            }
            if let Some(sel) = &update.selection {
                admit_expr(admission, sel)?;
            }
            admit_select_items(admission, &update.returning)
        }
        ast::Statement::Delete(delete) => {
            for clause in &delete.temporal {
                admit_temporal(admission, &clause.spec)?;
            }
            if let Some(sel) = &delete.selection {
                admit_expr(admission, sel)?;
            }
            admit_select_items(admission, &delete.returning)
        }
        ast::Statement::Erase(erase) => {
            for clause in &erase.temporal {
                admit_temporal(admission, &clause.spec)?;
            }
            if let Some(sel) = &erase.selection {
                admit_expr(admission, sel)?;
            }
            Ok(())
        }
        ast::Statement::Patch(patch) => {
            for clause in &patch.temporal {
                admit_temporal(admission, &clause.spec)?;
            }
            match &patch.source {
                ast::InsertSource::Query(query) => admit_query(admission, query),
                ast::InsertSource::Records(records) => {
                    for expr in records {
                        admit_expr(admission, expr)?;
                    }
                    Ok(())
                }
            }
        }
        ast::Statement::Assert(assert) => admit_expr(admission, &assert.expr),
        ast::Statement::Explain(explain) => admit_statement(admission, &explain.statement),
        _ => Ok(()),
    }
}

fn admit_query(admission: &mut LiteralAdmission, query: &ast::Query) -> Result<()> {
    for setting in &query.settings {
        match setting {
            ast::Setting::KeyValue { value, .. } => admit_expr(admission, value)?,
            ast::Setting::DefaultTemporal { spec, .. } => admit_temporal(admission, spec)?,
        }
    }
    if let Some(with) = &query.with {
        for cte in &with.ctes {
            admit_query(admission, &cte.query)?;
        }
    }
    admit_query_body(admission, &query.body)?;
    for order in &query.order_by {
        admit_expr(admission, &order.expr)?;
    }
    if let Some(limit) = &query.limit {
        admit_expr(admission, limit)?;
    }
    if let Some(offset) = &query.offset {
        admit_expr(admission, offset)?;
    }
    if let Some(fetch) = &query.fetch
        && let Some(count) = &fetch.count
    {
        admit_expr(admission, count)?;
    }
    Ok(())
}

fn admit_query_body(admission: &mut LiteralAdmission, body: &ast::QueryBody) -> Result<()> {
    match body {
        ast::QueryBody::Select(select) => admit_select(admission, select),
        ast::QueryBody::FromPipeline(pipeline) => {
            for table in &pipeline.from {
                admit_table_with_joins(admission, table)?;
            }
            for tail in &pipeline.tails {
                match tail {
                    ast::FromPipelineTail::Where(expr) => admit_expr(admission, expr)?,
                    ast::FromPipelineTail::Select(select) => admit_select(admission, select)?,
                }
            }
            Ok(())
        }
        ast::QueryBody::Values(values) => {
            for row in &values.rows {
                for expr in row.exprs() {
                    admit_expr(admission, expr)?;
                }
            }
            Ok(())
        }
        ast::QueryBody::Records(records) => {
            for expr in records {
                admit_expr(admission, expr)?;
            }
            Ok(())
        }
        ast::QueryBody::SetOperation { left, right, .. } => {
            admit_query_body(admission, left)?;
            admit_query_body(admission, right)
        }
        ast::QueryBody::Parenthesized(query) => admit_query(admission, query),
        ast::QueryBody::Xtql(_) => Ok(()),
    }
}

fn admit_select_items(admission: &mut LiteralAdmission, items: &[ast::SelectItem]) -> Result<()> {
    for item in items {
        if let ast::SelectItem::Expr { expr, .. } = item {
            admit_expr(admission, expr)?;
        }
    }
    Ok(())
}

fn admit_select(admission: &mut LiteralAdmission, select: &ast::Select) -> Result<()> {
    for table in &select.from {
        admit_table_with_joins(admission, table)?;
    }
    if let Some(sel) = &select.selection {
        admit_expr(admission, sel)?;
    }
    if let Some(having) = &select.having {
        admit_expr(admission, having)?;
    }
    admit_select_items(admission, &select.projection)?;
    for group in &select.group_by {
        admit_expr(admission, group)?;
    }
    for window in &select.named_windows {
        for expr in &window.spec.partition_by {
            admit_expr(admission, expr)?;
        }
        for order in &window.spec.order_by {
            admit_expr(admission, &order.expr)?;
        }
    }
    Ok(())
}

fn admit_table_with_joins(admission: &mut LiteralAdmission, table: &ast::TableWithJoins) -> Result<()> {
    admit_table_factor(admission, &table.relation)?;
    for join in &table.joins {
        admit_table_factor(admission, &join.relation)?;
        if let ast::JoinConstraint::On(expr) = &join.constraint {
            admit_expr(admission, expr)?;
        }
    }
    Ok(())
}

fn admit_table_factor(admission: &mut LiteralAdmission, factor: &ast::TableFactor) -> Result<()> {
    match factor {
        ast::TableFactor::Table { temporal, .. } => {
            for axis in [ast::TemporalAxis::ValidTime, ast::TemporalAxis::SystemTime] {
                if let Some(clause) = temporal.iter().find(|clause| clause.axis == axis) {
                    admit_temporal(admission, &clause.spec)?;
                }
            }
            Ok(())
        }
        ast::TableFactor::Derived { subquery, .. } => admit_query(admission, subquery),
        ast::TableFactor::Unnest { expr, .. } | ast::TableFactor::ExpressionDerived { expr, .. } => {
            admit_expr(admission, expr)
        }
        ast::TableFactor::TableFunction { args, .. } => {
            for arg in args {
                admit_expr(admission, arg)?;
            }
            Ok(())
        }
        ast::TableFactor::NestedJoin { inner, .. } => admit_table_with_joins(admission, inner),
        ast::TableFactor::Xtql { .. } => Ok(()),
    }
}

fn admit_temporal(admission: &mut LiteralAdmission, spec: &ast::TemporalSpec) -> Result<()> {
    match spec {
        ast::TemporalSpec::All => Ok(()),
        ast::TemporalSpec::AsOf(expr) => admit_expr(admission, expr),
        ast::TemporalSpec::FromTo { from, to } => {
            admit_expr(admission, from)?;
            if let Some(to) = to {
                admit_expr(admission, to)?;
            }
            Ok(())
        }
        ast::TemporalSpec::Between { start, end } => {
            admit_expr(admission, start)?;
            admit_expr(admission, end)
        }
    }
}

fn admit_expr(admission: &mut LiteralAdmission, expr: &ast::Expr) -> Result<()> {
    match &expr.kind {
        ast::ExprKind::Literal(ast::Literal::TypedString { data_type, value, value_span }) => {
            match data_type {
                ast::DataType::Date => {
                    admission.temporal(*value_span, TemporalLiteralKind::Date, value);
                }
                ast::DataType::Timestamp { precision: None, is_timestamptz: false, .. } => {
                    admission.temporal(*value_span, TemporalLiteralKind::Timestamp, value);
                }
                ast::DataType::Time { precision: None, with_time_zone: false } => {
                    admission.temporal(*value_span, TemporalLiteralKind::Time, value);
                }
                ast::DataType::Uuid | ast::DataType::Uri | ast::DataType::Keyword | ast::DataType::Duration(None) => {}
                other => return Err(grammar_rejected(format!("Typed string literal {other:?}"))),
            }
            Ok(())
        }
        ast::ExprKind::Literal(ast::Literal::Interval { value, value_span, leading: None, .. }) => {
            admission.temporal(*value_span, TemporalLiteralKind::Interval, value);
            Ok(())
        }
        ast::ExprKind::Subquery(q)
        | ast::ExprKind::Exists { subquery: q, .. }
        | ast::ExprKind::NestOne(q)
        | ast::ExprKind::NestMany(q)
        | ast::ExprKind::ArraySubquery(q) => admit_query(admission, q),
        ast::ExprKind::InSubquery { expr, subquery, .. } => {
            admit_expr(admission, expr)?;
            admit_query(admission, subquery)
        }
        ast::ExprKind::Call { args, filter, order_by, within_group, over, .. } => {
            for arg in args {
                if let ast::CallArg::Expr(arg) = arg {
                    admit_expr(admission, arg)?;
                }
            }
            if let Some(filter) = filter {
                admit_expr(admission, filter)?;
            }
            for sort in order_by.iter().chain(within_group) {
                admit_expr(admission, &sort.expr)?;
            }
            if let Some(ast::WindowRef::Inline(window)) = over {
                for expr in &window.partition_by {
                    admit_expr(admission, expr)?;
                }
                for sort in &window.order_by {
                    admit_expr(admission, &sort.expr)?;
                }
            }
            Ok(())
        }
        ast::ExprKind::Trim { chars, expr, .. } => {
            if let Some(chars) = chars {
                admit_expr(admission, chars)?;
            }
            admit_expr(admission, expr)
        }
        _ => {
            for child in crate::expression::children(expr) {
                admit_expr(admission, child)?;
            }
            Ok(())
        }
    }
}

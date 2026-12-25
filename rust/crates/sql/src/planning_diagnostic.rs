
use crate::sql_step;
use rtdb_plan::{Expr, Identifier, SqlNotice, Unresolved};
use rtdb_sql_syntax::ast;
use rtdb_value::{
    error::{Anomaly, BusyKind, ConflictKind, FaultKind, IncorrectKind, Kind, NotFoundKind, Result, RouteRefusal},
    value::Value as SqlValue,
};
use serde_json::{Map, Value};

pub(crate) struct PlanningDiagnostic {
    message: String,
    details: Map<String, Value>,
}

impl PlanningDiagnostic {
    pub fn new(message: impl Into<String>) -> Self {
        Self { message: message.into(), details: Map::new() }
    }

    pub fn column_count(expected: usize, given: usize) -> Self {
        Self::new(format!("Column count mismatch: expected {expected}, given {given}"))
            .with_detail("expected", serde_json::json!(expected))
            .with_detail("given", serde_json::json!(given))
    }

    pub fn table_projection(alias: String, projections: Vec<String>) -> Self {
        Self::new(format!("Table projection mismatch for {alias} ({})", projections.join(",")))
            .with_detail("table-alias", alias)
            .with_detail("projections", serde_json::json!(projections))
    }

    pub fn with_detail(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.details.insert(key.into(), value.into());
        self
    }

    pub fn into_anomaly(self, other: impl IntoIterator<Item = Self>) -> Anomaly {
        let mut message = String::from("Errors planning SQL statement:");
        let mut errors = Vec::new();
        for error in std::iter::once(self).chain(other) {
            message.push_str("\n  - ");
            message.push_str(&error.message);
            errors.push(Value::Object(error.details));
        }
        Anomaly::from_code(rtdb_plan::errors::SQL_ERROR, message).with_context("errors", errors.into())
    }
}

#[derive(Default)]
pub(crate) struct PlanningReport {
    errors: Vec<PlanningDiagnostic>,
    notices: Vec<SqlNotice>,
}

impl PlanningReport {
    pub(crate) fn push(&mut self, diagnostic: PlanningDiagnostic) {
        self.errors.push(diagnostic);
    }

    pub(crate) fn extend(&mut self, diagnostics: impl IntoIterator<Item = PlanningDiagnostic>) {
        self.errors.extend(diagnostics);
    }

    pub(crate) fn aggregate_notices(&mut self, expr: &ast::Expr) {
        crate::expression::aggregate_notices(expr, &mut self.notices);
    }

    pub(crate) fn take_notices(&mut self) -> Vec<SqlNotice> {
        std::mem::take(&mut self.notices)
    }

    pub(crate) fn check(&mut self, terminal: Option<&Anomaly>) -> Result<()> {
        let bypass = sql_step::report_bypassed(
            terminal.is_some(),
            terminal.is_some_and(Anomaly::is_caller_error),
            terminal.is_some_and(stands_alone),
        );
        if bypass {
            return Ok(());
        }
        let mut errors = std::mem::take(&mut self.errors).into_iter();
        if let Some(first) = errors.next() {
            return Err(first.into_anomaly(errors.chain(terminal.map(terminal_diagnostic))));
        }
        Ok(())
    }

    pub(crate) fn failure(&mut self, cause: PlanningDiagnostic) -> Anomaly {
        let mut prior = std::mem::take(&mut self.errors).into_iter();
        match prior.next() {
            Some(first) => first.into_anomaly(prior.chain([cause])),
            None => cause.into_anomaly([]),
        }
    }

    /// A name no scope has fails the statement, unless earlier diagnostics already doom it; then it joins them and binds as NULL.
    pub(crate) fn missing_column(&mut self, names: &[Identifier]) -> Result<Expr> {
        let missing = Unresolved::Missing.into_anomaly(names);
        if self.errors.is_empty() {
            return Err(missing);
        }
        let chain = names.iter().rev().map(Identifier::normalized).collect::<Vec<_>>();
        self.errors.push(
            PlanningDiagnostic::new(missing.message.unwrap_or_else(|| missing.code.name.to_owned()))
                .with_detail("chain", serde_json::json!(chain)),
        );
        Ok(Expr::Literal(SqlValue::Null))
    }
}

fn terminal_diagnostic(error: &Anomaly) -> PlanningDiagnostic {
    let mut diagnostic = PlanningDiagnostic::new(error.message.as_deref().unwrap_or(error.code.name));
    for (key, value) in &error.context {
        diagnostic = diagnostic.with_detail(key.clone(), value.clone());
    }
    diagnostic
}

/// Whether a terminal error is reported on its own rather than after the planning errors gathered before it:
/// a limit, exhaustion or out-of-range value is not a planning error, whereas a missing table joins the report.
pub(crate) fn stands_alone(error: &Anomaly) -> bool {
    matches!(
        error.kind,
        Kind::Busy(BusyKind::ResourceExhausted | BusyKind::BasisAhead)
            | Kind::Incorrect(
                IncorrectKind::LimitExceeded(_)
                    | IncorrectKind::NumericValueOutOfRange
                    | IncorrectKind::InputOutOfOrder
                    | IncorrectKind::UnknownBasis
                    | IncorrectKind::InvalidEntityId
            )
            | Kind::NotFound(NotFoundKind::MissingObject)
            | Kind::Fault(FaultKind::CorruptObject)
            | Kind::Conflict(
                ConflictKind::OptimisticConflict
                    | ConflictKind::SerializationFailure
                    | ConflictKind::AssertFailed
                    | ConflictKind::ReadExpired
            )
            | Kind::Route(RouteRefusal::NoWriter)
    )
}

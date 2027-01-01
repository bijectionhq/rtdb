
use rtdb_value::error::public;
use crate::sql_step;
use rtdb_plan::{Expr, Identifier, SqlNotice, Unresolved};
use rtdb_sql_syntax::ast;
use {rtdb_value::error::{Anomaly, BusyKind, ConflictKind, IncorrectKind, Kind, Result, RouteRefusal}, rtdb_storage_encoding::value::Value as SqlValue};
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

    pub(crate) fn notices_mut(&mut self) -> &mut Vec<SqlNotice> {
        &mut self.notices
    }

    pub(crate) fn take_notices(&mut self) -> Vec<SqlNotice> {
        std::mem::take(&mut self.notices)
    }

    pub(crate) fn check(&mut self, terminal: Option<&Anomaly>) -> Result<()> {
        let flags = terminal.map(|cause| (cause.is_caller_error(), stands_alone(cause)));
        let bypass = match flags {
            Some((caller, alone)) => sql_step::report_bypassed(true, caller, alone),
            None => false,
        };
        if !sql_step::emit_diagnostics(bypass, self.errors.len()) {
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
    matches!(error.code.detail, Some(public::BASIS_AHEAD | public::INPUT_OUT_OF_ORDER | public::UNKNOWN_BASIS
        | public::INVALID_ENTITY_ID | public::MISSING_OBJECT | public::CORRUPT_OBJECT | public::ASSERT_FAILED))
        || matches!(error.kind,
            Kind::Busy(BusyKind::ResourceExhausted)
            | Kind::Incorrect(IncorrectKind::LimitExceeded(_) | IncorrectKind::NumericValueOutOfRange)
            | Kind::Conflict(ConflictKind::OptimisticConflict | ConflictKind::SerializationFailure | ConflictKind::ReadExpired)
            | Kind::Route(RouteRefusal::NoWriter)
    )
}

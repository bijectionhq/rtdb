use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::ControlStatement;
use rtdb_sql::{self as sql, ExecutableSyntax};
use rtdb_value::error::{Anomaly, Result};

use crate::{PreparedSql, connection::SessionControl, SharedPlans, StatementOptions, StatementRead};

/// A grammar-checked batch whose individual statements bind when reached.
pub struct StatementBatch<'sql>(sql::StatementBatch<'sql>);

impl<'sql> StatementBatch<'sql> {
    pub fn parse(
        source: &'sql str, memory: &'sql Arc<MemoryBudget>, frontend_response: impl Fn(&str) -> bool,
    ) -> Result<Self> {
        sql::parse_statement_batch_with_frontend_response(source, memory, frontend_response).map(Self)
    }

    pub fn is_single(&self) -> bool {
        self.0.len() == 1
    }

    pub fn next_for_execution(&mut self) -> Option<BatchExecution<'_, 'sql>> {
        Some(match self.0.next_for_execution()? {
            sql::BatchExecution::Command { syntax, allocation } => BatchExecution::Command(BatchCommand { syntax, _allocation: allocation }),
            sql::BatchExecution::Prepare(prepare) => BatchExecution::Prepare(BatchPrepare(prepare)),
        })
    }
}

pub enum BatchExecution<'batch, 'sql> {
    Command(BatchCommand<'sql>),
    Prepare(BatchPrepare<'batch, 'sql>),
}

pub struct BatchPrepare<'batch, 'sql>(sql::BatchPrepare<'batch, 'sql>);

impl<'sql> BatchPrepare<'_, 'sql> {
    pub fn source(&self) -> &'sql str {
        self.0.source()
    }

    pub fn into_child(self) -> Result<(String, PrepareChild<'sql>)> {
        let (name, child) = self.0.into_child()?;
        Ok((name, PrepareChild::from_sql(child)))
    }
}

pub struct BatchCommand<'sql> {
    syntax: ExecutableSyntax<'sql>,
    _allocation: Arc<MemoryReservation>,
}

impl<'sql> BatchCommand<'sql> {
    pub fn source(&self) -> &'sql str {
        self.syntax.source()
    }

    pub fn is_query(&self) -> bool {
        matches!(&self.syntax, ExecutableSyntax::Sql(syntax) if syntax.kind() == sql::StatementKind::Query)
    }

    pub fn starts_implicit_transaction(&self) -> bool {
        match &self.syntax {
            ExecutableSyntax::Control(syntax) => syntax.starts_implicit_transaction(),
            _ => true,
        }
    }

    pub fn bind(self, options: &StatementOptions) -> Result<(BatchStatement<'sql>, Arc<MemoryReservation>)> {
        let Self { syntax, _allocation } = self;
        let statement = match syntax {
            ExecutableSyntax::FrontendResponse(_) => BatchStatement::FrontendResponse,
            ExecutableSyntax::Control(syntax) => BatchStatement::Control(BatchControl(syntax.bind(&options.0)?)),
            ExecutableSyntax::Sql(syntax) => BatchStatement::Sql(StatementSyntax(syntax)),
        };
        Ok((statement, _allocation))
    }
}

pub enum BatchStatement<'sql> {
    FrontendResponse,
    Control(BatchControl),
    Sql(StatementSyntax<'sql>),
}

pub struct BatchControl(ControlStatement);

impl BatchControl {
    pub fn statement(&self) -> SessionControl<'_> {
        SessionControl(&self.0)
    }
}

pub struct StatementSyntax<'sql>(sql::DeferredStatementSyntax<'sql>);

impl StatementSyntax<'_> {
    pub fn prepare(
        self, read: &StatementRead, options: StatementOptions, plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        read.prepare_postgres_statement(self.0, options.into_search_path(), plans)
    }
}

pub struct ExtendedParse<'sql>(sql::ExtendedParse<'sql>);

pub enum ExtendedStatement<'sql> {
    Empty,
    Multiple,
    Ordinary(&'sql str),
    Prepare(StatementToPrepare),
}

impl<'sql> ExtendedParse<'sql> {
    pub fn parse(source: &'sql str, memory: &Arc<MemoryBudget>) -> Result<Self> {
        sql::parse_extended_statement(source, memory).map(Self)
    }

    pub fn take_statement(&mut self) -> ExtendedStatement<'sql> {
        match std::mem::replace(&mut self.0.statement, sql::ExtendedStatement::Empty) {
            sql::ExtendedStatement::Empty => ExtendedStatement::Empty,
            sql::ExtendedStatement::Multiple => ExtendedStatement::Multiple,
            sql::ExtendedStatement::Ordinary(source) => ExtendedStatement::Ordinary(source),
            sql::ExtendedStatement::Prepare(prepare) => ExtendedStatement::Prepare(StatementToPrepare(prepare)),
        }
    }
}

pub struct StatementToPrepare(sql::SqlPrepareSyntax);

impl StatementToPrepare {
    pub fn name(&self) -> &str { self.0.name() }
    pub fn source(&self) -> &str { self.0.source() }

    pub fn child<'sql>(&'sql self, memory: &'sql Arc<MemoryBudget>) -> Result<PrepareChild<'sql>> {
        self.0.child(memory).map(PrepareChild::from_sql)
    }
}

pub enum PrepareChild<'sql> {
    Prepare(StatementToPrepare),
    Command(BatchCommand<'sql>),
}

impl<'sql> PrepareChild<'sql> {
    fn from_sql(child: sql::SqlPrepareChild<'sql>) -> Self {
        match child {
            sql::SqlPrepareChild::Prepare(prepare) => Self::Prepare(StatementToPrepare(prepare)),
            sql::SqlPrepareChild::Command { syntax, allocation } => Self::Command(BatchCommand { syntax, _allocation: allocation }),
        }
    }
}

pub struct StatementDiagnostic(sql::ContextualStatementDiagnostic);

impl StatementDiagnostic {
    pub fn from_batch(
        source: &str, original: &str, error: &Anomaly, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        sql::batch_syntax_diagnostic(source, error, memory)?
            .map(|report| report.with_sql_context(original).map(Self))
            .transpose()
    }

    pub fn anomaly(&self) -> &Anomaly {
        self.0.anomaly()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_prepares_one_wrapper_at_a_time() {
        let memory = MemoryBudget::new(1 << 20);
        let mut batch = StatementBatch::parse(
            "PREPARE outer_query AS PREPARE inner_query AS SELECT 1; SELECT 2", &memory, |_| false,
        ).unwrap();
        let Some(BatchExecution::Prepare(outer)) = batch.next_for_execution() else { panic!("outer PREPARE") };
        let (name, child) = outer.into_child().unwrap();
        assert_eq!(name, "outer_query");
        let PrepareChild::Prepare(inner) = child else { panic!("inner PREPARE") };
        assert_eq!(inner.name(), "inner_query");
        let PrepareChild::Command(query) = inner.child(&memory).unwrap() else { panic!("query") };
        assert!(query.is_query());
        assert_eq!(query.source(), "SELECT 1");
        let Some(BatchExecution::Command(next)) = batch.next_for_execution() else { panic!("next query") };
        assert_eq!(next.source(), "SELECT 2");
    }
}

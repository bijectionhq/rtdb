#[path = "statement_batch_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod statement_batch_step;

use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::ControlStatement;
use rtdb_sql::{self as sql, ExecutableSyntax};
use rtdb_value::error::Result;

use crate::{PreparedSql, connection::SessionControl, SharedPlans, StatementBinding, StatementOptions};

/// A grammar-checked batch whose individual statements bind when reached.
pub struct StatementBatch<'sql>(sql::StatementBatch<'sql>);

impl<'sql> StatementBatch<'sql> {
    pub fn parse(source: &'sql str, memory: &'sql Arc<MemoryBudget>) -> Result<Self> {
        sql::parse_statement_batch(source, memory).map(Self)
    }

    pub fn is_single(&self) -> bool {
        statement_batch_step::single(self.0.len())
    }

    pub fn next_for_execution(&mut self) -> Option<BatchExecution<'_, 'sql>> {
        statement_batch_step::next_execution(self.0.next_for_execution(), |execution| match execution {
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

    fn kind(&self) -> statement_batch_step::Command {
        match &self.syntax {
            ExecutableSyntax::Sql(syntax) => statement_batch_step::sql_kind(syntax.kind() == sql::StatementKind::Query),
            ExecutableSyntax::Control(syntax) => statement_batch_step::control_kind(syntax.starts_implicit_transaction()),
        }
    }

    pub fn is_query(&self) -> bool {
        statement_batch_step::is_query(self.kind())
    }

    pub fn starts_implicit_transaction(&self) -> bool {
        statement_batch_step::implicit_transaction(self.kind())
    }

    pub fn bind(self, options: &StatementOptions) -> Result<(BatchStatement<'sql>, Arc<MemoryReservation>)> {
        let Self { syntax, _allocation } = self;
        let statement = match syntax {
            ExecutableSyntax::Control(syntax) => BatchStatement::Control(BatchControl {
                statement: syntax.bind(&options.for_control())?,
                _allocation: Arc::clone(&_allocation),
            }),
            ExecutableSyntax::Sql(syntax) => BatchStatement::Sql(StatementSyntax(syntax)),
        };
        Ok((statement, _allocation))
    }
}

pub enum BatchStatement<'sql> {
    Control(BatchControl),
    Sql(StatementSyntax<'sql>),
}

pub struct BatchControl {
    statement: ControlStatement,
    _allocation: Arc<MemoryReservation>,
}

impl BatchControl {
    pub fn statement(&self) -> SessionControl<'_> {
        SessionControl(&self.statement)
    }
}

pub struct StatementSyntax<'sql>(sql::DeferredStatementSyntax<'sql>);

impl StatementSyntax<'_> {
    pub fn prepare(
        self, binding: StatementBinding<'_>, options: StatementOptions, plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        binding.prepare_statement(self.0, options.into_search_path(), plans)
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
        match statement_batch_step::take_extended(&mut self.0.statement, sql::ExtendedStatement::Empty) {
            shape @ (sql::ExtendedStatement::Empty | sql::ExtendedStatement::Multiple) => {
                statement_batch_step::non_statement(
                    matches!(shape, sql::ExtendedStatement::Multiple), ExtendedStatement::Empty, ExtendedStatement::Multiple,
                )
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_prepares_one_wrapper_at_a_time() {
        let memory = MemoryBudget::new(1 << 20);
        let mut batch = StatementBatch::parse(
            "PREPARE outer_query AS PREPARE inner_query AS SELECT 1; SELECT 2", &memory,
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

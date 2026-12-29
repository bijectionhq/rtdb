#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod attachment;
mod bind;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bind_step;
mod column_bindings;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scoping;
mod plan_ids;
mod period;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod expression;
mod window;
mod subquery;
mod parse;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parse_step;
mod types;
mod control;
mod literal_admission;
mod role_membership;
mod syntax_walk;
mod planning_diagnostic;
mod json_access;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod infix_step;
mod batch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod query_bind_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sql_step;
// The proof of `sql_step` mounts it alone, so it writes the bound out. It is the bound of `rtdb-lang`.
const _: () = assert!(sql_step::MAX_SQL_DECIMAL_PRECISION == rtdb_lang::MAX_SQL_DECIMAL_PRECISION as u64);
pub mod errors;

pub use parse::{
    CachedReadSyntax, DeferredStatementSyntax, ParsedStatement, RowUse, StatementKind, StatementSyntax, StatementSyntaxBatch,
    parse_in, parse_syntax_in,
};
pub use bind::{parse_admitted_control_in, parse_control_in};
pub use control::{AdmittedControl, ParsedControl, parse_control_syntax_in};
pub use role_membership::{RoleChange, RoleEdit, RoleScriptRefusal, parse_role_script};
pub use batch::{
    BatchExecution, BatchPrepare, BatchStatement, ExecutableSyntax, ExtendedParse, ExtendedStatement, PrepareSyntax,
    SqlPrepareChild, SqlPrepareSyntax, StatementBatch, parse_extended_statement, parse_statement_batch,
};

use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{Catalog, EmbeddedLanguage, PreparedStatement};
use {rtdb_value::error::Result, rtdb_storage_encoding::logical::LogicalType};

#[derive(Clone, Debug, PartialEq)]
pub struct PrepareOptions {
    /// The schemas in which a name without one is looked up. An `INSERT` writes to the first.
    pub search_path: Vec<String>,
    pub parameter_types: BTreeMap<usize, LogicalType>,
    /// Execution-zone metadata for SQL casts and inline XTQL.
    pub default_timezone: String,
    /// Makes GENERATE_SERIES exclude its endpoint; RANGE always excludes it.
    pub generate_series_end_exclusive: bool,
}

/// For tests alone. Shipped code names every field, so that no option of the caller is lost to a value from here.
#[cfg(any(test, feature = "test-support"))]
impl Default for PrepareOptions {
    fn default() -> Self {
        Self {
            search_path: vec!["public".into()],
            parameter_types: BTreeMap::new(),
            default_timezone: "UTC".into(),
            generate_series_end_exclusive: false,
        }
    }
}

/// The schema that a write makes its table in where it names none.
pub fn written_schema(search_path: &[String]) -> &str { search_path.first().map_or("public", String::as_str) }

/// Prepares source under the caller's memory budget. A query of another language in it is read as `embedded`.
pub fn prepare_in(
    sql: &str,
    embedded: &dyn EmbeddedLanguage,
    catalog: &dyn Catalog,
    options: &PrepareOptions,
    memory: &Arc<MemoryBudget>,
) -> Result<PreparedStatement> {
    let mut statements = parse::parse_in(sql, embedded, memory)?;
    if !sql_step::single_prepared_statement_ok(statements.len()) {
        return Err(rtdb_value::error::Anomaly::from_code(rtdb_plan::errors::SQL_ERROR, "A prepared statement must contain exactly one SQL statement"));
    }
    statements.remove(0).bind(catalog, options)
}

#[cfg(test)]
mod owner_tests {
    use super::*;
    use std::collections::BTreeSet;

    struct ScalarCatalog;
    impl Catalog for ScalarCatalog {
        fn default_database(&self) -> &str {
            "xtdb"
        }
        fn databases(&self) -> BTreeSet<String> {
            BTreeSet::new()
        }
        fn table(&self, _: &rtdb_plan::QualifiedTable) -> Result<Option<rtdb_plan::TableBinding>> {
            Ok(None)
        }
        fn tables(&self, _: &str) -> Result<Vec<rtdb_plan::TableBinding>> {
            Ok(Vec::new())
        }
    }

    #[test]
    fn regexp_replace_binds_as_an_ordinary_call() {
        let sql = "SELECT regexp_replace('abc', 'a', 'x')";
        let memory = MemoryBudget::new(1 << 20);
        let prepared = prepare_in(sql, &rtdb_xtql::Xtql, &ScalarCatalog, &PrepareOptions::default(), &memory).unwrap();
        let rtdb_plan::Statement::Query(relation) = prepared.statement else {
            panic!("expected query")
        };
        let rtdb_plan::RelationNode::Project { expressions, .. } = relation.node() else {
            panic!("expected project")
        };
        assert!(matches!(
            &expressions[0].expr,
            rtdb_plan::Expr::Call { dispatch, args, .. } if dispatch.scalar_id() == rtdb_plan::ScalarId::RegexpReplace && args.len() == 3
        ));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn control_syntax_binds_regexp_replace_and_rejects_trailing() {
        let source = "SET TIME ZONE REGEXP_REPLACE('UTC', 'U', 'U')";
        let budget = MemoryBudget::new(1 << 20);
        let parsed = parse_control_syntax_in(source, &budget).unwrap().unwrap();
        let control = parsed.bind(&PrepareOptions::default()).unwrap();
        assert!(matches!(control, rtdb_plan::ControlStatement::SetTimeZone(_)));
        assert_eq!(budget.used_bytes(), 0);

        let trailing = format!("{source} TRAILING");
        let error = parse_control_in(&trailing, &PrepareOptions::default(), &budget).unwrap_err();
        assert_eq!(error.code.name, "rtdb.sql/sql-error");
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn control_syntax_checks_literal_positions_and_leaves_clock_values_to_binding() {
        let budget = MemoryBudget::new(1 << 20);
        for source in [
            "BEGIN READ WRITE, ASYNC ?, ASYNC TRUE",
            "BEGIN READ WRITE, ASYNC BOOL 'true', ASYNC TRUE",
            "SET application_name = ?",
            "SET application_name = CAST('x' AS VARCHAR)",
            "SET application_name = VARCHAR 'x'",
            "SET application_name = TIMESTAMP(3) '2020-01-01'",
            "SET application_name = TIME WITH TIME ZONE '00:00:00Z'",
        ] {
            let Err(error) = parse_control_syntax_in(source, &budget) else {
                panic!("accepted {source}");
            };
            assert_eq!(error.code.name, "rtdb.sql/sql-error", "{source}");
        }
        let source = "BEGIN READ ONLY WITH (CLOCK_TIME TIMESTAMP 'bad')";
        let parsed = parse_control_syntax_in(source, &budget).unwrap().unwrap();
        let error = parsed.bind(&PrepareOptions::default()).unwrap_err();
        assert_eq!(error.code.name, "rtdb.sql/sql-error");
        assert!(error.message.unwrap().starts_with("Cannot parse timestamp: bad"));
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn control_literal_syntax_accepts_xtdb_typed_strings() {
        let budget = MemoryBudget::new(1 << 20);
        for literal in [
            "DATE '2020-01-01'",
            "TIME '00:00:00'",
            "TIMESTAMP '2020-01-01T00:00:00'",
            "TIMESTAMP WITH TIME ZONE '2020-01-01T00:00:00Z'",
            "TIMESTAMP WITHOUT TIME ZONE '2020-01-01T00:00:00'",
            "DURATION 'PT1S'",
            "UUID '01234567-89ab-cdef-0123-456789abcdef'",
            "URI 'https://example.com'",
            "KEYWORD 'example'",
        ] {
            let source = format!("SET application_name = {literal}");
            assert!(
                parse_control_syntax_in(&source, &budget)
                    .unwrap_or_else(|error| panic!("{source}: {error:?}"))
                    .is_some()
            );
        }
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn transaction_options_bind_final_occurrences_in_option_order() {
        let budget = MemoryBudget::new(1 << 20);
        let source = "BEGIN READ ONLY WITH (CLOCK_TIME TIMESTAMP 'bad', CLOCK_TIME TIMESTAMP '2020-01-01T00:00:00Z')";
        let parsed = parse_control_syntax_in(source, &budget).unwrap().unwrap();
        let command = parsed.bind(&PrepareOptions::default()).unwrap();
        let rtdb_plan::ControlStatement::Begin(options) = command else {
            panic!("begin command");
        };
        let Some(rtdb_plan::ControlAccessOptions::ReadOnly(options)) = options.access else {
            panic!("read-only options");
        };
        assert_eq!(options.clock_time, Some(rtdb_plan::ControlValue::TimestampLiteral("2020-01-01T00:00:00Z".into())));
        assert_eq!(budget.used_bytes(), 0);
    }
}

//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind, UnsupportedKind, LimitKind};

pub const BATCH_SIZE: Code = Code::new(
    "rtdb.sql/batch-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const CONTROL_SIZE: Code = Code::new(
    "rtdb.sql/control-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const ILLEGAL_ARG: Code = Code::new(
    "rtdb.sql/illegal-arg",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_QUERY_PLAN: Code = Code::new(
    "rtdb.sql/invalid-query-plan",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const LEAD_LAG_DEFAULT_EXPR: Code = Code::new(
    "rtdb.sql/lead-lag-default-expr",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const LEAD_LAG_EXPR: Code = Code::new(
    "rtdb.sql/lead-lag-expr",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const LEAD_LAG_IGNORE_NULLS: Code = Code::new(
    "rtdb.sql/lead-lag-ignore-nulls",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const NO_COLUMN_REFS_ALLOWED: Code = Code::new(
    "rtdb.sql/no-column-refs-allowed",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NON_LITERAL_FIELD_ACCESS: Code = Code::new(
    "rtdb.sql/non-literal-field-access",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const NON_LITERAL_JSON_PATH: Code = Code::new(
    "rtdb.sql/non-literal-json-path",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const RECORDS_PARAM_OUTSIDE_DML: Code = Code::new(
    "rtdb.sql/records-param-outside-DML",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RECURSIVE_CTES: Code = Code::new(
    "rtdb.sql/recursive-ctes",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const SQL_UNSUPPORTED: Code = Code::new(
    "rtdb.sql/sql-unsupported",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const SYNTAX_BUDGET: Code = Code::new(
    "rtdb.sql/syntax-budget",
    Kind::Fault(FaultKind::Internal),
);
pub const FN_ARITY_ERROR: Code = Code::new(
    "xtql/fn-arity-error",
    Kind::Incorrect(IncorrectKind::Invalid),
);

pub(crate) fn identifier(ident: &rtdb_sql_syntax::ast::Ident) -> rtdb_plan::Identifier {
    rtdb_plan::Identifier { text: ident.value.clone(), quoted: ident.quoted }
}

pub(crate) fn identifiers(name: &rtdb_sql_syntax::ast::ObjectName) -> Vec<rtdb_plan::Identifier> {
    name.parts.iter().map(identifier).collect()
}

pub(crate) fn error(message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(rtdb_plan::errors::SQL_ERROR, message.to_string())
}

pub(crate) fn unsupported(message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(SQL_UNSUPPORTED, message.to_string())
}

// Established diagnostic text for clients matching the reference grammar rejection.
const GRAMMAR_REJECTION: &str = "Errors parsing SQL statement:\n  - ";

pub(crate) fn grammar_rejected(construct: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(
        rtdb_plan::errors::SQL_ERROR,
        format!("{GRAMMAR_REJECTION}{construct} is not part of the XTDB SQL grammar"),
    )
}

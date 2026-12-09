//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind};

pub const INVALID_OPT_KEYS: Code = Code::new(
    "invalid-opt-keys",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NO_AVAILABLE_CLAUSES: Code = Code::new(
    "no-available-clauses",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RTDB_LANG_ARITY_ERROR: Code = Code::new(
    "rtdb.lang/arity-error",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RTDB_LANG_UNKNOWN_SYMBOL: Code = Code::new(
    "rtdb.lang/unknown-symbol",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RTDB_VALUE_INVALID_TYPE: Code = Code::new(
    "rtdb.value/invalid-type",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const EDN_READER: Code = Code::new(
    "xtql/edn-reader",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FN_ARITY_ERROR: Code = Code::new(
    "xtql/fn-arity-error",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_EXPRESSION: Code = Code::new(
    "xtql/invalid-expression",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_FROM: Code = Code::new(
    "xtql/invalid-from",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_LIMIT: Code = Code::new(
    "xtql/invalid-limit",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_LITERAL: Code = Code::new(
    "xtql/invalid-literal",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_OFFSET: Code = Code::new(
    "xtql/invalid-offset",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_SCALAR_SUBQUERY: Code = Code::new(
    "xtql/invalid-scalar-subquery",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const LIMIT: Code = Code::new(
    "xtql/limit",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_BIND: Code = Code::new(
    "xtql/malformed-bind",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_BIND_SPEC: Code = Code::new(
    "xtql/malformed-bind-spec",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_CALL: Code = Code::new(
    "xtql/malformed-call",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_CAST: Code = Code::new(
    "xtql/malformed-cast",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_COL_SPEC: Code = Code::new(
    "xtql/malformed-col-spec",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_FN_PARAMS: Code = Code::new(
    "xtql/malformed-fn-params",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_FROM: Code = Code::new(
    "xtql/malformed-from",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_GET: Code = Code::new(
    "xtql/malformed-get",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_ORDER_BY_DIRECTION: Code = Code::new(
    "xtql/malformed-order-by-direction",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_ORDER_BY_NULLS: Code = Code::new(
    "xtql/malformed-order-by-nulls",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_PIPELINE: Code = Code::new(
    "xtql/malformed-pipeline",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_QUERY: Code = Code::new(
    "xtql/malformed-query",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_QUERY_TAIL: Code = Code::new(
    "xtql/malformed-query-tail",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_SUBQUERY: Code = Code::new(
    "xtql/malformed-subquery",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_TABLE_OPTS: Code = Code::new(
    "xtql/malformed-table-opts",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_TEMPORAL_FILTER: Code = Code::new(
    "xtql/malformed-temporal-filter",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_UNIFY: Code = Code::new(
    "xtql/malformed-unify",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_UNIFY_CLAUSE: Code = Code::new(
    "xtql/malformed-unify-clause",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_UNION: Code = Code::new(
    "xtql/malformed-union",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_VAR_SPEC: Code = Code::new(
    "xtql/malformed-var-spec",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_WHERE: Code = Code::new(
    "xtql/malformed-where",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MALFORMED_WITHOUT: Code = Code::new(
    "xtql/malformed-without",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_BIND: Code = Code::new(
    "xtql/missing-bind",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OFFSET: Code = Code::new(
    "xtql/offset",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ORDER_BY_VAL_MISSING: Code = Code::new(
    "xtql/order-by-val-missing",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const REL: Code = Code::new(
    "xtql/rel",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SUBQUERY_ARITY_ERROR: Code = Code::new(
    "xtql/subquery-arity-error",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_QUERY_OP: Code = Code::new(
    "xtql/unknown-query-op",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_QUERY_TAIL: Code = Code::new(
    "xtql/unknown-query-tail",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_TAG: Code = Code::new(
    "xtql/unknown-tag",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_UNIFY_CLAUSE: Code = Code::new(
    "xtql/unknown-unify-clause",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNNEST: Code = Code::new(
    "xtql/unnest",
    Kind::Incorrect(IncorrectKind::Invalid),
);

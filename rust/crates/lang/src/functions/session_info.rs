//! Session, version, and PostgreSQL-catalog inspection scalar callables (Pass I §3.2, M18, M19).
//!
//! All session-dependent functions are `Volatility::Stable` and read directly from `EvalContext`.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod session_info_step;

#[cfg(feature = "eval")]
mod execution;
#[cfg(feature = "eval")]
use execution::{
    eval_current_user, eval_current_database, eval_current_schema, eval_current_schemas, eval_current_setting,
    eval_version, eval_xt_version, eval_snapshot_token, eval_format_type, eval_null_stub,
    eval_has_table_privilege, eval_has_any_column_privilege, eval_has_schema_privilege,
    eval_pg_table_is_visible, eval_pg_get_userbyid,
};
use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::kernel::Kernel;
use crate::volatility::Volatility;

fn utf8() -> ResultRule {
    ResultRule::Fixed(LogicalType::Scalar(ScalarType::Utf8))
}

fn utf8_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Utf8))
}

fn bool_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool))
}

pub fn defs() -> Vec<FunctionDef> {
    [name_defs(), server_defs(), catalog_defs(), right_defs()].into_iter().flatten().collect()
}

/// The functions that say what a session is and where it looks.
fn name_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::CurrentUser,
            names: Nameable::with_aliases("current_user", &["user", "session_user"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: utf8(),
                kernel: Kernel::Elementwise(callback!(eval_current_user)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CurrentDatabase,
            names: Nameable::with_aliases("current_database", &["current_catalog"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: utf8(),
                kernel: Kernel::Elementwise(callback!(eval_current_database)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CurrentSchema,
            names: Nameable::named("current_schema"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: utf8(),
                kernel: Kernel::Elementwise(callback!(eval_current_schema)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CurrentSchemas,
            names: Nameable::named("current_schemas"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Bool]),
                result: ResultRule::FixedNullable(LogicalType::list(LogicalType::Scalar(ScalarType::Utf8))),
                kernel: Kernel::Elementwise(callback!(eval_current_schemas)),
                volatility: Volatility::Stable,
            }]),
        },
    ]
}

/// The functions that say settings and versions.
fn server_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::CurrentSetting,
            names: Nameable::named("current_setting"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(callback!(eval_current_setting)),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Bool]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(callback!(eval_current_setting)),
                    volatility: Volatility::Stable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Version,
            names: Nameable::named("version"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: utf8(),
                kernel: Kernel::Elementwise(callback!(eval_version)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::XtVersion,
            names: Nameable::named("xt_version"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: utf8(),
                kernel: Kernel::Elementwise(callback!(eval_xt_version)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SnapshotToken,
            names: Nameable::named("snapshot_token"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_snapshot_token)),
                volatility: Volatility::Stable,
            }]),
        },
    ]
}

/// The functions that say what the catalogs keep.
fn catalog_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::FormatType,
            names: Nameable::named("format_type"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Derived(|args| utf8_nullable().derive(std::slice::from_ref(super::operand(args, 0)?))),
                kernel: Kernel::Elementwise(callback!(eval_format_type)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::ColDescription,
            names: Nameable::named("col_description"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Fixed(LogicalType::Null),
                kernel: Kernel::Elementwise(callback!(eval_null_stub)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PgIndexamHasProperty,
            names: Nameable::named("pg_indexam_has_property"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Fixed(LogicalType::Null),
                kernel: Kernel::Elementwise(callback!(eval_null_stub)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PgGetExpr,
            names: Nameable::named("pg_get_expr"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_null_stub)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PgGetIndexdef,
            names: Nameable::named("pg_get_indexdef"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 1, max: 3, pattern: TypePattern::Any },
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_null_stub)),
                volatility: Volatility::Stable,
            }]),
        },
    ]
}

/// The functions that say whose an object is and who may use it.
fn right_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::PgGetUserbyid,
            names: Nameable::named("pg_get_userbyid"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_pg_get_userbyid)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PgTableIsVisible,
            names: Nameable::named("pg_table_is_visible"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any]),
                result: ResultRule::Derived(|_| Ok(LogicalType::Scalar(ScalarType::Bool).maybe())),
                kernel: Kernel::Elementwise(callback!(eval_pg_table_is_visible)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::HasTablePrivilege,
            names: Nameable::named("has_table_privilege"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: bool_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_has_table_privilege)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::HasSchemaPrivilege,
            names: Nameable::named("has_schema_privilege"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: bool_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_has_schema_privilege)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::HasAnyColumnPrivilege,
            names: Nameable::named("has_any_column_privilege"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: bool_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_has_any_column_privilege)),
                volatility: Volatility::Stable,
            }]),
        },
    ]
}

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
        super::compute(ScalarId::CurrentSetting, Nameable::named("current_setting"), vec![
            super::overload(
                Params::fixed([TypePattern::Text]), utf8_nullable(),
                Kernel::Elementwise(callback!(eval_current_setting)), Volatility::Stable,
            ),
            super::overload(
                Params::fixed([TypePattern::Text, TypePattern::Bool]), utf8_nullable(),
                Kernel::Elementwise(callback!(eval_current_setting)), Volatility::Stable,
            ),
        ]),
        super::single(
            ScalarId::Version, Nameable::named("version"),
            Params::fixed([]), utf8(),
            Kernel::Elementwise(callback!(eval_version)), Volatility::Stable,
        ),
        super::single(
            ScalarId::XtVersion, Nameable::named("xt_version"),
            Params::fixed([]), utf8(),
            Kernel::Elementwise(callback!(eval_xt_version)), Volatility::Stable,
        ),
        super::single(
            ScalarId::SnapshotToken, Nameable::named("snapshot_token"),
            Params::fixed([]), utf8_nullable(),
            Kernel::Elementwise(callback!(eval_snapshot_token)), Volatility::Stable,
        ),
    ]
}

/// The functions that say what the catalogs keep.
fn catalog_defs() -> Vec<FunctionDef> {
    vec![
        super::single(
            ScalarId::FormatType, Nameable::named("format_type"),
            Params::fixed([TypePattern::Any, TypePattern::Any]), ResultRule::Derived(|args| utf8_nullable().derive(std::slice::from_ref(super::operand(args, 0)?))),
            Kernel::Elementwise(callback!(eval_format_type)), Volatility::Stable,
        ),
        super::single(
            ScalarId::ColDescription, Nameable::named("col_description"),
            Params::fixed([TypePattern::Any, TypePattern::Any]), ResultRule::Fixed(LogicalType::Null),
            Kernel::Elementwise(callback!(eval_null_stub)), Volatility::Stable,
        ),
        super::single(
            ScalarId::PgIndexamHasProperty, Nameable::named("pg_indexam_has_property"),
            Params::fixed([TypePattern::Any, TypePattern::Any]), ResultRule::Fixed(LogicalType::Null),
            Kernel::Elementwise(callback!(eval_null_stub)), Volatility::Stable,
        ),
        super::single(
            ScalarId::PgGetExpr, Nameable::named("pg_get_expr"),
            Params::Optional { min: 2, max: 3, pattern: TypePattern::Any }, utf8_nullable(),
            Kernel::Elementwise(callback!(eval_null_stub)), Volatility::Stable,
        ),
        super::single(
            ScalarId::PgGetIndexdef, Nameable::named("pg_get_indexdef"),
            Params::Optional { min: 1, max: 3, pattern: TypePattern::Any }, utf8_nullable(),
            Kernel::Elementwise(callback!(eval_null_stub)), Volatility::Stable,
        ),
    ]
}

/// The functions that say whose an object is and who may use it.
fn right_defs() -> Vec<FunctionDef> {
    vec![
        super::single(
            ScalarId::PgGetUserbyid, Nameable::named("pg_get_userbyid"),
            Params::fixed([TypePattern::Any]), utf8_nullable(),
            Kernel::Elementwise(callback!(eval_pg_get_userbyid)), Volatility::Stable,
        ),
        super::single(
            ScalarId::PgTableIsVisible, Nameable::named("pg_table_is_visible"),
            Params::fixed([TypePattern::Any]), ResultRule::Derived(|_| Ok(LogicalType::Scalar(ScalarType::Bool).maybe())),
            Kernel::Elementwise(callback!(eval_pg_table_is_visible)), Volatility::Stable,
        ),
        super::single(
            ScalarId::HasTablePrivilege, Nameable::named("has_table_privilege"),
            Params::Optional { min: 2, max: 3, pattern: TypePattern::Any }, bool_nullable(),
            Kernel::Elementwise(callback!(eval_has_table_privilege)), Volatility::Stable,
        ),
        super::single(
            ScalarId::HasSchemaPrivilege, Nameable::named("has_schema_privilege"),
            Params::Optional { min: 2, max: 3, pattern: TypePattern::Any }, bool_nullable(),
            Kernel::Elementwise(callback!(eval_has_schema_privilege)), Volatility::Stable,
        ),
        super::single(
            ScalarId::HasAnyColumnPrivilege, Nameable::named("has_any_column_privilege"),
            Params::Optional { min: 2, max: 3, pattern: TypePattern::Any }, bool_nullable(),
            Kernel::Elementwise(callback!(eval_has_any_column_privilege)), Volatility::Stable,
        ),
    ]
}

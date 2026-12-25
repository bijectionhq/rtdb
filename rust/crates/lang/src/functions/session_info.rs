//! Session, version, and PostgreSQL-catalog inspection scalar callables (Pass I §3.2, M18, M19).
//!
//! All session-dependent functions are `Volatility::Stable` and read directly from `EvalContext`.

use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    numeric::integer,
    value::Value,
};

use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::Kernel;
use crate::volatility::Volatility;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn eval_current_user(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Utf8(ctx.principal.to_owned()))
}

fn eval_current_database(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Utf8(ctx.database.to_owned()))
}

fn eval_current_schema(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Utf8(ctx.current_schema().to_owned()))
}

fn eval_current_schemas(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.first().is_none_or(is_null) {
        return Ok(Value::Null);
    }
    let include_implicit = matches!(args.first(), Some(Value::Bool(true)));
    let mut schemas = Vec::new();
    if include_implicit {
        schemas.push(Value::Utf8("pg_catalog".into()));
    }
    for s in ctx.search_path {
        schemas.push(Value::Utf8(s.clone()));
    }
    Ok(Value::list(schemas))
}

fn eval_current_setting(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let Some(first) = args.first() else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "current_setting expects 1 or 2 arguments"));
    };
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let Value::Utf8(name) = first else {
        return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "current_setting name must be text"));
    };
    let missing_ok = matches!(args.get(1), Some(Value::Bool(true)));
    let found = match name.as_str() {
        "server_version_num" => Some(crate::ServerIdentity::current().version_num),
        crate::env::version::XTDB_VERSION_SETTING => Some(crate::env::version::runtime_version().to_owned()),
        "timezone" | "time zone" => Some(ctx.timezone.to_string()),
        "search_path" => Some(ctx.search_path.join(", ")),
        "server_version" => Some(ctx.server_version.to_owned()),
        "server_encoding" | "client_encoding" => Some("UTF8".to_owned()),
        "standard_conforming_strings" => Some("on".to_owned()),
        _ => None,
    };
    match found {
        Some(val) => Ok(Value::Utf8(val)),
        None if missing_ok => Ok(Value::Null),
        None => Err(Anomaly::from_code(crate::errors::UNSUPPORTED_SETTING, format!("Unsupported setting: {name}"))
            .with_context("setting-name", name.as_str().into())),
    }
}

fn eval_version(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Utf8(ctx.server_version.to_owned()))
}

fn eval_xt_version(_args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Utf8(crate::ServerIdentity::current().engine_version))
}

fn eval_snapshot_token(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    match ctx.snapshot_token {
        Some(token) => {
            ctx.reserve(token.len())?;
            Ok(Value::Utf8(token.to_owned()))
        }
        None => Ok(Value::Null),
    }
}

fn eval_format_type(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let Some(first) = args.first() else { return Ok(Value::Null); };
    if is_null(first) { return Ok(Value::Null); }
    let oid = integer(first).and_then(|oid| i32::try_from(oid).ok());
    let modifier = args.get(1).and_then(integer).and_then(|modifier| i32::try_from(modifier).ok()).unwrap_or(-1);
    let pg_type = oid.and_then(rtdb_pg_codec::PgType::from_oid).filter(|ty| *ty != rtdb_pg_codec::PgType::Default);
    Ok(Value::Utf8(pg_type.map_or_else(|| "unknown".to_owned(), |ty| ty.format_type(modifier))))
}

fn eval_null_stub(_args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Null)
}

fn eval_true_stub(_args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(true))
}

fn eval_pg_get_userbyid(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.first().is_none_or(is_null) {
        return Ok(Value::Null);
    }
    Ok(Value::Utf8(ctx.principal.to_owned()))
}

fn utf8() -> ResultRule {
    ResultRule::Fixed(LogicalType::Scalar(ScalarType::Utf8))
}

fn utf8_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Utf8))
}

fn bool_nonnull() -> ResultRule {
    ResultRule::Fixed(LogicalType::Scalar(ScalarType::Bool))
}

pub fn defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::CurrentUser,
            names: Nameable::with_aliases("current_user", &["user", "session_user"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: utf8(),
                kernel: Kernel::Elementwise(eval_current_user),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CurrentDatabase,
            names: Nameable::with_aliases("current_database", &["current_catalog"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: utf8(),
                kernel: Kernel::Elementwise(eval_current_database),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CurrentSchema,
            names: Nameable::named("current_schema"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: utf8(),
                kernel: Kernel::Elementwise(eval_current_schema),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CurrentSchemas,
            names: Nameable::named("current_schemas"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Bool]),
                result: ResultRule::FixedNullable(LogicalType::list(LogicalType::Scalar(ScalarType::Utf8))),
                kernel: Kernel::Elementwise(eval_current_schemas),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CurrentSetting,
            names: Nameable::named("current_setting"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(eval_current_setting),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Bool]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(eval_current_setting),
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
                kernel: Kernel::Elementwise(eval_version),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::XtVersion,
            names: Nameable::named("xt_version"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: utf8(),
                kernel: Kernel::Elementwise(eval_xt_version),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SnapshotToken,
            names: Nameable::named("snapshot_token"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(eval_snapshot_token),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::FormatType,
            names: Nameable::named("format_type"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Derived(|args| utf8_nullable().derive(std::slice::from_ref(super::operand(args, 0)?))),
                kernel: Kernel::Elementwise(eval_format_type),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::ColDescription,
            names: Nameable::named("col_description"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Fixed(LogicalType::Null),
                kernel: Kernel::Elementwise(eval_null_stub),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PgIndexamHasProperty,
            names: Nameable::named("pg_indexam_has_property"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Fixed(LogicalType::Null),
                kernel: Kernel::Elementwise(eval_null_stub),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PgGetExpr,
            names: Nameable::named("pg_get_expr"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(eval_null_stub),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PgGetIndexdef,
            names: Nameable::named("pg_get_indexdef"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 1, max: 3, pattern: TypePattern::Any },
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(eval_null_stub),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PgGetUserbyid,
            names: Nameable::named("pg_get_userbyid"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(eval_pg_get_userbyid),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PgTableIsVisible,
            names: Nameable::named("pg_table_is_visible"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any]),
                result: bool_nonnull(),
                kernel: Kernel::Elementwise(eval_true_stub),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::HasTablePrivilege,
            names: Nameable::named("has_table_privilege"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: bool_nonnull(),
                kernel: Kernel::Elementwise(eval_true_stub),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::HasSchemaPrivilege,
            names: Nameable::named("has_schema_privilege"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: bool_nonnull(),
                kernel: Kernel::Elementwise(eval_true_stub),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::HasAnyColumnPrivilege,
            names: Nameable::named("has_any_column_privilege"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: bool_nonnull(),
                kernel: Kernel::Elementwise(eval_true_stub),
                volatility: Volatility::Stable,
            }]),
        },
    ]
}

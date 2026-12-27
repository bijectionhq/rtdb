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
use crate::privilege_words::{Asked, Object, Privilege, any_held};
use crate::told::told;
use crate::volatility::Volatility;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod session_info_step;
use session_info_step::{Inquiry, Named, Setting};

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

/// The flag that an argument holds, if it holds one.
fn flag(argument: Option<&Value>) -> Option<bool> {
    if let Some(Value::Bool(set)) = argument { Some(*set) } else { None }
}

/// The number that `value` holds, where it fits an id or a modifier.
fn small_integer(value: &Value) -> Option<i32> {
    integer(value).and_then(session_info_step::narrowed)
}

fn eval_current_user(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let user = told(ctx.principal).map_err(|_| Anomaly::from_code(crate::errors::NO_SESSION_VALUE,
        "This connection has proved a key and no account, so it has no current user"))?;
    Ok(Value::Utf8(user.to_owned()))
}

/// The search path of the statement's session.
fn session_path<'a>(ctx: &EvalContext<'a>) -> Result<&'a [String]> {
    told(session_info_step::has_path(ctx.search_path.len()).then_some(ctx.search_path)).map_err(|_| Anomaly::from_code(crate::errors::NO_SESSION_VALUE,
        "This statement runs for no session, so it has no search path"))
}

fn eval_current_database(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Utf8(ctx.database.to_owned()))
}

fn eval_current_schema(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(session_path(ctx)?.first().map_or(Value::Null, |schema| Value::Utf8(schema.clone())))
}

fn eval_current_schemas(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if session_info_step::answers_null(args.first().map(is_null)) {
        return Ok(Value::Null);
    }
    let mut schemas = Vec::new();
    if session_info_step::asks(flag(args.first())) {
        schemas.push(Value::Utf8("pg_catalog".into()));
    }
    for s in session_path(ctx)? {
        schemas.push(Value::Utf8(s.clone()));
    }
    Ok(Value::list(schemas))
}

/// The value of the setting `name`, or `None` for one that nothing knows.
fn setting_value(name: &str, ctx: &EvalContext<'_>) -> Result<Option<String>> {
    Ok(Some(match name {
        "server_version_num" => crate::ServerIdentity::current().version_num,
        crate::env::version::XTDB_VERSION_SETTING => crate::env::version::runtime_version().to_owned(),
        "timezone" | "time zone" => ctx.timezone.to_string(),
        "search_path" => session_path(ctx)?.join(", "),
        "server_version" => ctx.server_version.to_owned(),
        "server_encoding" | "client_encoding" => "UTF8".to_owned(),
        "standard_conforming_strings" => "on".to_owned(),
        _ => return Ok(None),
    }))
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
    let found = setting_value(name, ctx)?;
    match session_info_step::setting(found.is_some(), session_info_step::asks(flag(args.get(1)))) {
        Setting::Value => Ok(found.map_or(Value::Null, Value::Utf8)),
        Setting::Null => Ok(Value::Null),
        Setting::Unsupported => Err(Anomaly::from_code(crate::errors::UNSUPPORTED_SETTING, format!("Unsupported setting: {name}"))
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
    if session_info_step::answers_null(args.first().map(is_null)) { return Ok(Value::Null); }
    let oid = args.first().and_then(small_integer);
    let modifier = session_info_step::modifier(args.get(1).and_then(small_integer));
    let pg_type = oid.and_then(rtdb_value::pg_type::PgType::from_oid).filter(|ty| *ty != rtdb_value::pg_type::PgType::Default);
    Ok(Value::Utf8(pg_type.map_or_else(|| "unknown".to_owned(), |ty| ty.format_type(modifier))))
}

fn eval_null_stub(_args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Null)
}

/// The privilege that `word` names in any case, and whether it asks for the right to grant it.
fn asked(word: &str) -> Asked {
    let word = word.trim().to_ascii_uppercase();
    match word.strip_suffix("WITH GRANT OPTION") {
        Some(word) if word.ends_with(char::is_whitespace) => Asked { privilege: privilege(word.trim_end()), grants: true },
        _ => Asked { privilege: privilege(&word), grants: false },
    }
}

const PRIVILEGES: [(&str, Privilege); 10] = [
    ("SELECT", Privilege::Select),
    ("INSERT", Privilege::Insert),
    ("UPDATE", Privilege::Update),
    ("DELETE", Privilege::Delete),
    ("TRUNCATE", Privilege::Truncate),
    ("REFERENCES", Privilege::References),
    ("TRIGGER", Privilege::Trigger),
    ("MAINTAIN", Privilege::Maintain),
    ("USAGE", Privilege::Usage),
    ("CREATE", Privilege::Create),
];

/// The privilege of an uppercase word.
fn privilege(word: &str) -> Option<Privilege> {
    PRIVILEGES.iter().find(|(name, _)| *name == word).map(|(_, privilege)| *privilege)
}

/// The id that `value` holds, or `None` where it is no number that an id can be.
fn object_id(value: &Value) -> Option<i32> {
    match value {
        Value::Oid(oid) | Value::RegClass(oid) => Some(*oid),
        _ => small_integer(value),
    }
}

/// Refuses a user that is not the one of the connection, whose privileges alone are known.
fn require_own_user(user: &Value, ctx: &EvalContext<'_>) -> Result<()> {
    let known = ctx.principal.is_some_and(|own| {
        let name = if let Value::Utf8(name) = user { Some(name == own) } else { None };
        session_info_step::is_own_user(name, object_id(user), crate::pg_catalog::name_oid(own))
    });
    if known { return Ok(()); }
    Err(Anomaly::from_code(crate::errors::INVALID_ARGUMENT, "Privileges are known for the user of this connection alone"))
}

/// The user, the object and the privileges that an inquiry names.
fn inquiry(args: &[Value]) -> Option<(Option<&Value>, &Value, &Value)> {
    match session_info_step::inquiry(args.len()) {
        Inquiry::Own => Some((None, args.first()?, args.get(1)?)),
        Inquiry::Of => Some((args.first(), args.get(1)?, args.get(2)?)),
        Inquiry::Misshapen => None,
    }
}

/// The answer on the privileges that `privileges` lists.
fn held_privileges(privileges: &str, kind: Object, writes: bool) -> Result<Value> {
    let words = privileges.split(',').map(asked).collect::<Vec<_>>();
    any_held(kind, &words, writes).map(Value::Bool).map_err(|place| {
        let word = privileges.split(',').nth(place).unwrap_or_default().trim();
        Anomaly::from_code(crate::errors::INVALID_ARGUMENT, format!("unrecognized privilege type: \"{word}\""))
    })
}

/// Whether the connection has one of the privileges that the last argument lists, on the object before it. `writes` finds the
/// object and says whether the connection may write it. An object, a user or a privilege that nothing knows is refused.
fn has_privilege(
    args: &[Value], ctx: &EvalContext<'_>, kind: Object, writes: impl FnOnce(&Value) -> Result<bool>,
) -> Result<Value> {
    if args.iter().any(is_null) { return Ok(Value::Null); }
    let (user, object, privileges) = inquiry(args)
        .ok_or_else(|| Anomaly::from_code(crate::errors::ARITY, "A privilege is asked of an object, with or without a user"))?;
    if let Some(user) = user { require_own_user(user, ctx)?; }
    let writes = writes(object)?;
    let Value::Utf8(privileges) = privileges else {
        return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "A privilege must be text"));
    };
    held_privileges(privileges, kind, writes)
}

fn writes_relation(relation: &Value, ctx: &EvalContext<'_>) -> Result<bool> {
    let unknown = |relation: &dyn std::fmt::Display| Anomaly::from_code(crate::errors::UNKNOWN_RELATION, format!("relation \"{relation}\" does not exist"));
    let oid = match relation {
        Value::Utf8(name) => ctx.names.resolve_regclass(name, ctx.search_path)?.ok_or_else(|| unknown(name))?,
        _ => object_id(relation).ok_or_else(|| Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "A relation is named by text or by its id"))?,
    };
    ctx.names.writes_relation(oid)?.ok_or_else(|| unknown(&oid))
}

fn eval_has_table_privilege(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    has_privilege(args, ctx, Object::Table, |relation| writes_relation(relation, ctx))
}

fn eval_has_any_column_privilege(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    has_privilege(args, ctx, Object::AnyColumn, |relation| writes_relation(relation, ctx))
}

fn eval_has_schema_privilege(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    has_privilege(args, ctx, Object::Schema, |schema| {
        let name = match schema {
            Value::Utf8(name) => crate::SchemaName::Name(name),
            _ => crate::SchemaName::Oid(object_id(schema)
                .ok_or_else(|| Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "A schema is named by text or by its id"))?),
        };
        ctx.names.writes_schema(name)?.ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_ARGUMENT, "The schema does not exist"))
    })
}

/// True for the id of a relation that the catalog shows, and null for any other.
fn eval_pg_table_is_visible(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [relation] = args else { return Err(Anomaly::from_code(crate::errors::ARITY, "pg_table_is_visible expects 1 argument")); };
    let oid = match session_info_step::relation(object_id(relation), is_null(relation)) {
        Named::Id(oid) => oid,
        Named::Null => return Ok(Value::Null),
        Named::Mistyped =>
            return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "pg_table_is_visible expects the id of a relation")),
    };
    Ok(session_info_step::visible(ctx.names.writes_relation(oid)?).map_or(Value::Null, Value::Bool))
}

/// The owner of every object that the catalogs list.
fn eval_pg_get_userbyid(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if session_info_step::answers_null(args.first().map(is_null)) {
        return Ok(Value::Null);
    }
    Ok(Value::Utf8("rtdb".to_owned()))
}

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
                kernel: Kernel::Elementwise(eval_pg_get_userbyid),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PgTableIsVisible,
            names: Nameable::named("pg_table_is_visible"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any]),
                result: ResultRule::Derived(|_| Ok(LogicalType::Scalar(ScalarType::Bool).maybe())),
                kernel: Kernel::Elementwise(eval_pg_table_is_visible),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::HasTablePrivilege,
            names: Nameable::named("has_table_privilege"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: bool_nullable(),
                kernel: Kernel::Elementwise(eval_has_table_privilege),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::HasSchemaPrivilege,
            names: Nameable::named("has_schema_privilege"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: bool_nullable(),
                kernel: Kernel::Elementwise(eval_has_schema_privilege),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::HasAnyColumnPrivilege,
            names: Nameable::named("has_any_column_privilege"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: bool_nullable(),
                kernel: Kernel::Elementwise(eval_has_any_column_privilege),
                volatility: Volatility::Stable,
            }]),
        },
    ]
}

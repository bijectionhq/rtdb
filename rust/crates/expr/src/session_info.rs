use rtdb_plan::BuiltinFunction;
use crate::EvalContext;
use {rtdb_value::{error::{Anomaly, Result}, value::Value}, rtdb_budget::version::{runtime_revision, runtime_version}};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SessionInfoFunction {
    CurrentUser,
    CurrentDatabase,
    CurrentSchema,
    CurrentSchemas,
    CurrentSetting,
    Version,
    XtVersion,
}

impl SessionInfoFunction {

    pub(crate) fn builtin(self) -> BuiltinFunction {
        match self {
            Self::CurrentUser => BuiltinFunction::CurrentUser,
            Self::CurrentDatabase => BuiltinFunction::CurrentDatabase,
            Self::CurrentSchema => BuiltinFunction::CurrentSchema,
            Self::CurrentSchemas => BuiltinFunction::CurrentSchemas,
            Self::CurrentSetting => BuiltinFunction::CurrentSetting,
            Self::Version => BuiltinFunction::Version,
            Self::XtVersion => BuiltinFunction::XtVersion,
        }
    }

    pub(crate) fn eval(self, arguments: &[Value], context: &EvalContext<'_>) -> Result<Value> {
        match self {
            Self::CurrentUser | Self::CurrentDatabase => text("xtdb", context),
            Self::CurrentSchema => text("public", context),
            Self::CurrentSchemas => match &arguments[0] {
                Value::Null | Value::Undefined => Ok(Value::Null),
                Value::Bool(implicit) => {
                    let names: &[&str] = if *implicit { &["pg_catalog", "public"] } else { &["public"] };
                    context.reserve(names.len() * std::mem::size_of::<Value>() + names.iter().map(|name| name.len()).sum::<usize>()).map(|()|
                        Value::list(names.iter().map(|name| Value::Utf8((*name).into())).collect()))
                }
                _ => Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", "current_schemas requires a boolean")),
            },
            Self::CurrentSetting => match &arguments[0] {
                Value::Null | Value::Undefined => Ok(Value::Null),
                Value::Utf8(setting) => match setting.as_str() {
                    "server_version_num" => text("160000", context),
                    "search_path" => text("public", context),
                    "xtdb.version" => text(runtime_version(), context),
                    _ => Err(Anomaly::unsupported("xtdb.expression/unsupported-setting", format!("Setting not supported: {setting}"))
                        .with_context("setting-name", serde_json::Value::String(setting.clone()))),
                },
                _ => Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", "current_setting requires a string")),
            },
            Self::Version => context.reserve(runtime_version().len().saturating_add(32).saturating_mul(2)).map(|()| Value::Utf8(format!("PostgreSQL 16 (XTDB {})", runtime_version()))),
            Self::XtVersion => context.reserve(runtime_version().len().saturating_add(32).saturating_mul(2)).map(|()| Value::Utf8(match runtime_revision() {
                Some(revision) => format!("XTDB @ {} [{revision}]", runtime_version()),
                None => format!("XTDB @ {}", runtime_version()),
            })),
        }
    }
}

fn text(value: &str, context: &EvalContext<'_>) -> Result<Value> {
    context.reserve(value.len())?;
    Ok(Value::Utf8(value.into()))
}

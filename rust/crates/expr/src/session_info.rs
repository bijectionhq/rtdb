use rtdb_plan::BuiltinFunction;
use crate::EvalContext;
use rtdb_value::{error::{Anomaly, Result}, value::Value};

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
        let session = context.session()?;
        match self {
            Self::CurrentUser => text(session.principal(), context),
            Self::CurrentDatabase => text(session.database(), context),
            Self::CurrentSchema => text(session.current_schema(), context),
            Self::CurrentSchemas => match &arguments[0] {
                Value::Null | Value::Undefined => Ok(Value::Null),
                Value::Bool(implicit) => {
                    let mut names: Vec<&str> = Vec::with_capacity(session.search_path().len() + usize::from(*implicit));
                    if *implicit {
                        names.push("pg_catalog");
                    }
                    names.extend(session.search_path().iter().map(String::as_str));
                    context.reserve(names.len() * std::mem::size_of::<Value>() + names.iter().map(|name| name.len()).sum::<usize>())?;
                    Ok(Value::list(names.into_iter().map(|name| Value::Utf8(name.into())).collect()))
                }
                _ => Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", "current_schemas requires a boolean")),
            },
            Self::CurrentSetting => match &arguments[0] {
                Value::Null | Value::Undefined => Ok(Value::Null),
                Value::Utf8(setting) => match setting.as_str() {
                    "server_version_num" => text(&session.server_identity().version_num, context),
                    "search_path" => text(&session.search_path().join(", "), context),
                    "xtdb.version" => text(&session.server_identity().raw_version, context),
                    _ => Err(Anomaly::unsupported("xtdb.expression/unsupported-setting", format!("Setting not supported: {setting}"))
                        .with_context("setting-name", serde_json::Value::String(setting.clone()))),
                },
                _ => Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", "current_setting requires a string")),
            },
            Self::Version => {
                let version = &session.server_identity().version;
                context.reserve(version.len().saturating_add(32).saturating_mul(2))?;
                Ok(Value::Utf8(version.clone()))
            }
            Self::XtVersion => {
                let version = &session.server_identity().engine_version;
                context.reserve(version.len().saturating_add(32).saturating_mul(2))?;
                Ok(Value::Utf8(version.clone()))
            }
        }
    }
}

fn text(value: &str, context: &EvalContext<'_>) -> Result<Value> {
    context.reserve(value.len())?;
    Ok(Value::Utf8(value.into()))
}

use rtdb_value::{error::Result, value::Value};
use crate::EvalContext;

pub(crate) fn get(value: &Value,name: Option<&str>,context: &EvalContext<'_>) -> Result<Value> {
    match value {
        Value::Struct(fields) => fields.get(name.unwrap_or("")).map(|value| {
            context.reserve(value.retained_bytes()?)?;
            Ok(value.clone())
        }).unwrap_or(Ok(Value::Null)),
        _ => Ok(Value::Null),
    }
}

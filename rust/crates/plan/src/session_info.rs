use crate::BuiltinFunction as B;
use rtdb_value::{error::{Anomaly, Result}, logical::{LogicalType as L, ScalarType as S}};

pub(crate) fn setting_type(function: B, arguments: &[L], expected: S, output: L) -> Result<L> {
    let mut result = L::Nothing;
    for leg in arguments[0].legs() {
        let value = match leg {
            L::Null | L::Nothing => L::Null,
            L::Scalar(actual) if actual == expected => output.clone(),
            _ => return Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", format!("{function} not applicable to argument type"))),
        };
        result = result.join(&value);
    }
    Ok(result)
}

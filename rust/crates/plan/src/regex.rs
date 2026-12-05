use crate::BuiltinFunction as B;
use rtdb_value::{error::{Anomaly, Result}, logical::{LogicalType as L, ScalarType as S}};

pub(crate) fn like_regex_type(_: B, arguments: &[L]) -> Result<L> {
    if arguments.iter().any(|ty| ty.legs().iter().any(|leg| !matches!(leg,L::Null | L::Scalar(S::Utf8)))) {
        return Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch","like_regex requires three UTF8 arguments"));
    }
    let result = L::Scalar(S::Bool);
    Ok(if arguments.iter().any(L::nullable) { result.maybe() } else { result })
}

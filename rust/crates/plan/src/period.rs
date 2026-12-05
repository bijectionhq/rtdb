use crate::BuiltinFunction as B;
use rtdb_value::{error::{Anomaly, Result}, logical::{ListKind, LogicalType as T, ScalarType as S}};

pub(crate) fn is_range(ty: &T) -> bool { matches!(ty, T::List { kind: ListKind::TimestampTzRange, .. }) }

pub(crate) fn bound_infinite_type(function: B, arguments: &[T]) -> Result<T> {
    let mut result = T::Nothing;
    for bound in arguments[0].legs() {
        let ty = match bound {
            T::Null => T::Null,
            T::Nothing => continue,
            _ if is_range(&bound) => T::Scalar(S::Bool),
            _ => return Err(inapplicable(function, &bound, &T::Scalar(S::Bool))),
        };
        result = result.join(&ty);
    }
    Ok(result)
}

pub(crate) fn binary_predicate_type(function: B, arguments: &[T]) -> Result<T> {
    let mut result = T::Nothing;
    for left in arguments[0].legs() {
        for right in arguments[1].legs() {
            if left == T::Null || right == T::Null {
                result = result.join(&T::Null);
                continue;
            }
            if left == T::Nothing || right == T::Nothing { continue; }
            let point = function == B::ContainsQuestion && matches!(right, T::Scalar(S::Timestamp { .. } | S::DateDay | S::DateMilli));
            if !is_range(&left) || (!is_range(&right) && !point) {
                return Err(inapplicable(function, &left, &right));
            }
            result = result.join(&T::Scalar(S::Bool));
        }
    }
    Ok(result)
}

fn inapplicable(function: B, left: &T, right: &T) -> Anomaly {
    Anomaly::incorrect("xtdb.expression/function-type-mismatch", format!("{function} not applicable to {left:?} and {right:?}"))
}

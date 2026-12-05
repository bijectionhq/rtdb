use crate::BuiltinFunction as B;
use rtdb_value::{error::{Anomaly, Result}, logical::{ListKind, LogicalType as L, ScalarType as S}};

pub(crate) fn id_eq_any_type(_: B, arguments: &[L]) -> Result<L> {
    let (id, array) = (&arguments[0], &arguments[1]);
    for leg in array.legs() {
        match leg {
            L::List { kind: ListKind::List | ListKind::FixedSizeList(_), element } =>
                crate::validate_equality_types(id, &element)?,
            L::Null | L::Nothing => (),
            _ => return Err(Anomaly::incorrect("xtdb/sql-error", "Quantified comparison requires an array or subquery")),
        }
    }
    Ok(L::Scalar(S::Bool).maybe())
}

pub(crate) fn array_type(function: B, arguments: &[L]) -> Result<L> {
    let mut output = L::Nothing;
    for list in arguments[0].legs() {
        for count in arguments[1].legs() {
            let ty = if list == L::Null || count == L::Null { L::Null }
                else if function == B::Nth && matches!(count, L::Scalar(S::I8 | S::I16 | S::I32 | S::I64)) {
                    match &list {
                        L::List { kind: ListKind::List, element } => (**element).clone().maybe(),
                        L::List { kind: ListKind::FixedSizeList(_), .. } | L::Scalar(S::F16) => return Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", "nth not applicable to argument types")),
                        _ => L::Null,
                    }
                }
                else if matches!(&list, L::List { kind: ListKind::List, .. })
                    && (count == L::Scalar(S::I64) || function == B::TrimArray && matches!(&count, L::Scalar(S::I8 | S::I16 | S::I32))) {
                    if function == B::TrimArray { list.clone() } else { L::Scalar(S::I32) }
                } else {
                    return Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", format!("{function} not applicable to argument types")));
                };
            output = output.join(&ty);
        }
    }
    Ok(output)
}

use crate::BuiltinFunction as B;
use rtdb_value::{error::{Anomaly, Result}, logical::{ListKind, LogicalType as L, ScalarType as S}};

pub(crate) fn format_type(_: B, arguments: &[L]) -> Result<L> {
    if arguments[0] != L::Null && !arguments[0].legs().contains(&L::Scalar(S::Utf8)) {
        return Err(Anomaly::incorrect("xtdb.expression/type-error", "First argument to `format` must be a string"));
    }
    Ok(L::Scalar(S::Utf8))
}

pub(crate) fn concat_type(function: B, arguments: &[L]) -> Result<L> {
    let ty = L::join_all(arguments);
    let legs = ty.legs();
    let values = legs.iter().filter(|leg| !matches!(leg, L::Null | L::Nothing)).collect::<Vec<_>>();
    if values.len() > 1 { return Err(Anomaly::incorrect("xtdb.expression/type-error", "All arguments to `concat` must be of the same type.")); }
    if values.iter().any(|leg| !matches!(leg, L::Scalar(S::Utf8 | S::Binary))) { return Err(mismatch(function)); }
    Ok(ty)
}

pub(crate) fn string_type(function: B, arguments: &[L]) -> Result<L> {
    use B::*;
    let mut outputs = Vec::new();
    combinations(arguments, 0, &mut Vec::new(), &mut |types| {
        if function == StringToArray {
            if !types.iter().all(|ty| matches!(ty, L::Null | L::Nothing | L::Scalar(S::Utf8))) { return Err(mismatch(function)); }
            outputs.push(if null(&types[0]) { L::Null } else { list() });
            return Ok(());
        }
        if types.iter().any(null) { outputs.push(L::Null); return Ok(()); }
        let bytes = matches!(types[0], L::Scalar(S::Utf8 | S::Binary));
        let utf8 = types[0] == L::Scalar(S::Utf8);
        let valid = match function {
            Like => types.iter().all(|ty| *ty == L::Scalar(S::Utf8)) || types.iter().all(|ty| matches!(ty,L::Scalar(S::Binary | S::FixedSizeBinary(_)))),
            Ilike => types.iter().all(|ty| *ty == L::Scalar(S::Utf8)),
            Trim | TrimLeading | TrimTrailing => bytes && (types.len() == 1 || if utf8 { types[1] == L::Scalar(S::Utf8) } else { types[1] == L::Scalar(S::Binary) || numeric(&types[1]) }),
            Substring => bytes && types[1..].iter().all(integer),
            Overlay => bytes && types[0] == types[1] && types[2..].iter().all(integer),
            OctetPosition => bytes && types[0] == types[1],
            Position | Replace | RegexpReplace => types.iter().all(|ty| *ty == L::Scalar(S::Utf8)),
            OctetLength | DefaultOverlayLength => bytes,
            _ => utf8,
        };
        if !valid { return Err(mismatch(function)); }
        outputs.push(match function {
            Like | Ilike => L::Scalar(S::Bool),
            CharacterLength | OctetLength | Position | OctetPosition | DefaultOverlayLength => L::Scalar(S::I32),
            ParseIdent => list(),
            _ => types[0].clone(),
        });
        Ok(())
    })?;
    Ok(L::join_all(&outputs))
}

fn combinations(arguments: &[L], index: usize, chosen: &mut Vec<L>, visit: &mut impl FnMut(&[L]) -> Result<()>) -> Result<()> {
    let Some(argument) = arguments.get(index) else { return visit(chosen); };
    for leg in argument.legs() {
        chosen.push(leg);
        combinations(arguments, index + 1, chosen, visit)?;
        chosen.pop();
    }
    Ok(())
}
fn null(ty: &L) -> bool { matches!(ty, L::Null | L::Nothing) }
fn integer(ty: &L) -> bool { matches!(ty, L::Scalar(S::I8 | S::I16 | S::I32 | S::I64)) }
fn numeric(ty: &L) -> bool { integer(ty) || matches!(ty, L::Scalar(S::F16 | S::F32 | S::F64 | S::Decimal { .. })) }
fn list() -> L { L::List { kind: ListKind::List, element: Box::new(L::Scalar(S::Utf8)) } }
fn mismatch(function: B) -> Anomaly { Anomaly::incorrect("xtdb.expression/function-type-mismatch", format!("{function} not applicable to argument types")) }

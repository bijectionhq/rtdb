//! Collection, struct, keyword, URI, and patch scalar callables (Pass I §3.2).

use rtdb_value::{
    error::{Anomaly, Result},
    id::Keyword,
    logical::{LogicalType, ScalarType},
    numeric::integer,
    order::OrderKey,
    uri::UriParts,
    value::Value,
};

use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::collection_step;
use crate::context::EvalContext;
use crate::kernel::{Kernel, RowFn};
use crate::places::{self, Untrimmed};
use crate::volatility::Volatility;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn col_err(msg: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

fn unwrap_maybe(ty: &LogicalType) -> &LogicalType {
    match ty {
        LogicalType::Maybe(inner) => inner.as_ref(),
        other => other,
    }
}

fn classify_nth_source(ty: &LogicalType) -> collection_step::NthSourceTag<&LogicalType> {
    match ty {
        LogicalType::Null => collection_step::NthSourceTag::Null,
        LogicalType::Nothing => collection_step::NthSourceTag::Nothing,
        other => match unwrap_maybe(other) {
            LogicalType::List { kind: rtdb_value::logical::ListKind::FixedSizeList(_), element } => {
                collection_step::NthSourceTag::FixedSizeList(element.as_ref())
            }
            LogicalType::List { kind: rtdb_value::logical::ListKind::List, element } => {
                collection_step::NthSourceTag::List(element.as_ref())
            }
            _ => collection_step::NthSourceTag::Other,
        },
    }
}

fn classify_nth_index(ty: &LogicalType) -> collection_step::NthIndexTag {
    match ty {
        LogicalType::Null => collection_step::NthIndexTag::Null,
        LogicalType::Nothing => collection_step::NthIndexTag::Nothing,
        other => match unwrap_maybe(other) {
            LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64) => {
                collection_step::NthIndexTag::SignedInt
            }
            _ => collection_step::NthIndexTag::Other,
        },
    }
}

fn nth_type(args: &[LogicalType]) -> Result<LogicalType> {
    let (source, index) = (super::operand(args, 0)?, super::operand(args, 1)?);
    let src_tag = classify_nth_source(source);
    let idx_tag = classify_nth_index(index);
    match collection_step::nth_type_decision(src_tag, idx_tag) {
        collection_step::NthTypeDecision::ReturnNull => Ok(LogicalType::Null),
        collection_step::NthTypeDecision::ReturnNothing => Ok(LogicalType::Nothing),
        collection_step::NthTypeDecision::RejectNonIntIndex => {
            Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "NTH index must be a signed integer"))
        }
        collection_step::NthTypeDecision::RejectFixedSizeList => {
            Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "NTH does not accept fixed-size lists"))
        }
        collection_step::NthTypeDecision::ReturnElementMaybe(element) => Ok(element.clone().maybe()),
    }
}

#[cfg(test)]
#[test]
fn nth_preserves_nested_elements_and_checks_null_before_invalid_operands() {
    use rtdb_value::logical::ListKind;
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let nested = LogicalType::List { kind: ListKind::List, element: Box::new(text.clone()) };
    let list = LogicalType::List { kind: ListKind::List, element: Box::new(nested.clone()) };
    let fixed = LogicalType::List { kind: ListKind::FixedSizeList(3), element: Box::new(text.clone()) };
    let index = LogicalType::Scalar(ScalarType::I16);
    assert_eq!(nth_type(&[list.clone().maybe(), index.clone().maybe()]), Ok(nested.maybe()));
    assert_eq!(nth_type(&[list, text.clone()]).unwrap_err().code, crate::errors::FUNCTION_TYPE_MISMATCH);
    assert_eq!(nth_type(&[fixed.clone(), index]).unwrap_err().code, crate::errors::FUNCTION_TYPE_MISMATCH);
    assert_eq!(nth_type(&[fixed, LogicalType::Null]), Ok(LogicalType::Null));
    assert_eq!(nth_type(&[LogicalType::Nothing, LogicalType::Null]), Ok(LogicalType::Null));
    assert_eq!(nth_type(&[LogicalType::Nothing, text]), Ok(LogicalType::Nothing));
}

fn eval_nth(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [list, index] = args else { return Err(col_err("NTH expects 2 arguments")); };
    if is_null(list) || is_null(index) { return Ok(Value::Null); }
    let Some(view) = list.list_view() else { return Ok(Value::Null); };
    let Some(idx) = integer(index) else { return Err(col_err("NTH index must be integer")); };
    Ok(places::element_index(idx, 0, view.len()).and_then(|index| view.get(index)).map_or(Value::Null, |v| v.into_owned()))
}

fn lookup_map_field(entries: &[(Value, Value)], name: &str) -> Value {
    for (k, v) in entries {
        if matches!(k, Value::Utf8(s) if s == name) {
            return v.clone();
        }
    }
    Value::Null
}

fn eval_get_field(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [record, field] = args else { return Err(col_err("GET_FIELD expects 2 arguments")); };
    if is_null(record) || is_null(field) { return Ok(Value::Null); }
    let Value::Utf8(name) = field else { return Err(col_err("GET_FIELD field name must be text")); };
    match record {
        Value::Struct(fields) => Ok(fields.get(name).cloned().unwrap_or(Value::Null)),
        Value::Map { entries, .. } => Ok(lookup_map_field(entries, name)),
        _ => Ok(Value::Null),
    }
}

/// A set of `args` in the declared integer types, so that two members which the answer cannot tell apart are counted once.
fn eval_set(args: &[Value], declared: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
    match collection_step::eval_set_strategy(crate::has_short_integer(declared)) {
        collection_step::EvalSetStrategy::DirectSet => Ok(Value::set(args.to_vec())),
        collection_step::EvalSetStrategy::WithDeclaredIntegers => {
            crate::with_declared_integers(Value::Set(args.to_vec()), declared, &mut |bytes| ctx.reserve(bytes))
        }
    }
}

fn eval_cardinality(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(col_err("CARDINALITY expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    if let Some(view) = a.list_view() {
        return super::count(view.len()).map(Value::I32);
    }
    match a {
        Value::Set(items) => super::count(items.len()).map(Value::I32),
        Value::Map { entries, .. } => super::count(entries.len()).map(Value::I32),
        _ => Err(col_err("CARDINALITY requires collection operand")),
    }
}

/// Returns an array bound using only the ordinary array's logical length.
pub fn array_bound_value(length: Option<usize>, dimension: &Value, lower: bool) -> Result<Value> {
    let dim_present = !is_null(dimension);
    let dim_value = if dim_present && length.is_some() {
        let Value::I64(d) = dimension else {
            return Err(col_err("An array bound requires a signed 64-bit dimension"));
        };
        *d
    } else {
        0
    };
    match collection_step::array_bound_action(length, dim_present, dim_value, lower) {
        collection_step::ArrayBoundAction::Null => Ok(Value::Null),
        collection_step::ArrayBoundAction::InvalidDimension => {
            Err(Anomaly::from_code(crate::errors::ARRAY_DIMENSION_ERROR, "The array dimension must be 1"))
        }
        collection_step::ArrayBoundAction::LowerOne => Ok(Value::I32(1)),
        collection_step::ArrayBoundAction::UpperLength(n) => Ok(Value::I32(n)),
        collection_step::ArrayBoundAction::Overflow => Err(crate::errors::overflow()),
    }
}

/// A bound of an array in SQL. An empty array has none, so its bounds and its length are null.
pub fn sql_array_bound_value(length: Option<usize>, dimension: &Value, lower: bool) -> Result<Value> {
    let bound = array_bound_value(length, dimension, lower)?;
    Ok(if collection_step::sql_array_bound_is_empty(length) { Value::Null } else { bound })
}

fn array_bound(args: &[Value], lower: bool, bound: fn(Option<usize>, &Value, bool) -> Result<Value>) -> Result<Value> {
    let [array, dimension] = args else { return Err(col_err("An array bound expects a list and a dimension")); };
    if is_null(array) || is_null(dimension) { return Ok(Value::Null); }
    let Value::List(array) = array else { return Err(col_err("An array bound requires an ordinary list")); };
    bound(Some(array.len()), dimension, lower)
}

fn eval_array_length(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    array_bound(args, false, array_bound_value)
}

fn eval_array_lower(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    array_bound(args, true, array_bound_value)
}

fn eval_sql_array_upper(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    array_bound(args, false, sql_array_bound_value)
}

fn eval_sql_array_lower(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    array_bound(args, true, sql_array_bound_value)
}

/// Returns the kept prefix's logical length without allocating element storage.
pub fn trim_array_length(length: usize, count: &Value) -> Result<usize> {
    let Some(count) = integer(count) else { return Err(col_err("TRIM_ARRAY count must be integer")); };
    places::trimmed_length(length, count).map_err(|why| match why {
        Untrimmed::PastTheStart => Anomaly::from_code(crate::errors::ARRAY_ELEMENT_ERROR, "TRIM_ARRAY count out of range"),
        Untrimmed::TooLong => crate::errors::overflow(),
    })
}

/// The length that SQL keeps. A negative count would make the array longer, so it is refused as a count past the end is.
pub fn sql_trim_array_length(length: usize, count: &Value) -> Result<usize> {
    if integer(count).is_some_and(|count| !collection_step::sql_trim_count_valid(count)) {
        return Err(Anomaly::from_code(crate::errors::ARRAY_ELEMENT_ERROR, "TRIM_ARRAY count must not be negative"));
    }
    trim_array_length(length, count)
}

fn eval_trim_array(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    trimmed_array(args, ctx, trim_array_length)
}

fn eval_sql_trim_array(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    trimmed_array(args, ctx, sql_trim_array_length)
}

fn trimmed_array(args: &[Value], ctx: &EvalContext<'_>, kept: fn(usize, &Value) -> Result<usize>) -> Result<Value> {
    let [arr, count] = args else { return Err(col_err("TRIM_ARRAY expects 2 arguments")); };
    if is_null(arr) || is_null(count) { return Ok(Value::Null); }
    let Some(view) = arr.list_view() else { return Err(col_err("TRIM_ARRAY requires array operand")); };
    let keep = kept(view.len(), count)?;
    if !collection_step::trim_keep_fits_i32(keep) {
        return Err(crate::errors::overflow());
    }
    let reserve = collection_step::trim_reservation_bytes(keep, std::mem::size_of::<Value>())
        .ok_or_else(crate::errors::overflow)?;
    ctx.allocation.reserve(reserve)?;
    let mut items: Vec<Value> = view.iter().take(keep).map(|v| v.into_owned()).collect();
    items.resize(keep, Value::Null);
    Ok(Value::list(items))
}

fn eval_coalesce(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    for arg in args {
        if !is_null(arg) {
            return Ok(arg.clone());
        }
    }
    Ok(Value::Null)
}

fn eval_nullif(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else { return Err(col_err("NULLIF expects 2 arguments")); };
    let (left_null, right_null) = (is_null(a), is_null(b));
    let eq_true = if !left_null && !right_null {
        OrderKey::from_value(a, ctx.timezone)?.sql_eq(&OrderKey::from_value(b, ctx.timezone)?) == Some(true)
    } else {
        false
    };
    match collection_step::nullif_action(left_null, right_null, eq_true) {
        collection_step::NullifAction::ReturnNull => Ok(Value::Null),
        collection_step::NullifAction::ReturnLeft => Ok(a.clone()),
    }
}

fn eval_keyword_unary(a: &Value) -> Result<Value> {
    if is_null(a) { return Ok(Value::Null); }
    match a {
        Value::Keyword(k) => Ok(Value::Keyword(k.clone())),
        Value::Utf8(s) => Keyword::parse(s).map(Value::Keyword),
        _ => Err(col_err("KEYWORD requires text or keyword")),
    }
}

fn eval_keyword_binary(ns: &Value, name: &Value) -> Result<Value> {
    if is_null(name) { return Ok(Value::Null); }
    let Value::Utf8(n) = name else { return Err(col_err("KEYWORD name must be text")); };
    match ns {
        Value::Null | Value::Undefined => Keyword::parse(n).map(Value::Keyword),
        Value::Utf8(s) => Keyword::parse(format!("{s}/{n}")).map(Value::Keyword),
        _ => Err(col_err("KEYWORD namespace must be text or null")),
    }
}

fn eval_keyword(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    match collection_step::keyword_arity_action(args.len()) {
        collection_step::KeywordArityAction::Unary => {
            let [a] = args else { return Err(col_err("KEYWORD expects 1 or 2 arguments")); };
            eval_keyword_unary(a)
        }
        collection_step::KeywordArityAction::Binary => {
            let [ns, name] = args else { return Err(col_err("KEYWORD expects 1 or 2 arguments")); };
            eval_keyword_binary(ns, name)
        }
        collection_step::KeywordArityAction::Invalid => Err(col_err("KEYWORD expects 1 or 2 arguments")),
    }
}

fn eval_local_name(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(col_err("LOCAL_NAME expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::Keyword(k) = a else { return Err(col_err("LOCAL_NAME requires keyword")); };
    let text = k.as_str();
    let local = text.rsplit_once('/').map_or(text, |(_, name)| name);
    Ok(Value::Utf8(local.to_owned()))
}

fn eval_namespace(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(col_err("NAMESPACE expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::Keyword(k) = a else { return Err(col_err("NAMESPACE requires keyword")); };
    match k.as_str().rsplit_once('/') {
        Some((ns, _)) => Ok(Value::Utf8(ns.to_owned())),
        None => Ok(Value::Null),
    }
}

fn uri_part(args: &[Value], extract: fn(&UriParts<'_>) -> Option<Value>) -> Result<Value> {
    let [a] = args else { return Err(col_err("URI accessor expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let text = match a {
        Value::Uri(s) | Value::Utf8(s) => s.as_str(),
        _ => return Err(col_err("URI accessor requires URI or text")),
    };
    let parts = UriParts::parse(text)?;
    Ok(extract(&parts).unwrap_or(Value::Null))
}

fn eval_uri_scheme(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.scheme().map(|s| Value::Utf8(s.to_owned())))
}
fn eval_uri_user_info(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.user_info().map(|s| Value::Utf8(s.into_owned())))
}
fn eval_uri_host(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.host().map(|s| Value::Utf8(s.to_owned())))
}
fn eval_uri_port(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.port().map(Value::I32))
}
fn eval_uri_path(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.path().map(|s| Value::Utf8(s.into_owned())))
}
fn eval_uri_query(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.query().map(|s| Value::Utf8(s.into_owned())))
}
fn eval_uri_fragment(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.fragment().map(|s| Value::Utf8(s.into_owned())))
}

fn eval_patch(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [base, patch] = args else { return Err(col_err("PATCH expects 2 arguments")); };
    match collection_step::patch_action(is_null(base), is_null(patch)) {
        collection_step::PatchAction::ReturnPatch => Ok(patch.clone()),
        collection_step::PatchAction::ReturnBase => Ok(base.clone()),
        collection_step::PatchAction::MergeStructs => {
            let (Value::Struct(mut fields), Value::Struct(updates)) = (base.clone(), patch) else {
                return Err(col_err("PATCH requires struct operands"));
            };
            for (k, v) in updates {
                fields.insert(k.clone(), v.clone());
            }
            Ok(Value::Struct(fields))
        }
    }
}

fn eval_entity_sort_key(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(col_err("entity_sort_key expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let id = a.entity_id()?;
    Ok(Value::Binary(id.handle_bytes()))
}

fn utf8_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Utf8))
}

fn i32_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I32))
}

fn uri_def(id: ScalarId, name: &'static str, base: ScalarType, func: crate::kernel::RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names: Nameable::named(name),
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Uri]),
            result: ResultRule::FixedNullable(LogicalType::Scalar(base).maybe()),
            kernel: Kernel::Elementwise(func),
            volatility: Volatility::Immutable,
        }]),
    }
}

/// Null for an empty array, so nullable whatever the arguments are.
fn sql_bound_type() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I32).maybe())
}

fn array_bound_def(id: ScalarId, names: Nameable, result: ResultRule, kernel: RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::List, TypePattern::Exact(ScalarType::I64)]),
            result,
            kernel: Kernel::Elementwise(kernel),
            volatility: Volatility::Immutable,
        }]),
    }
}

fn trim_array_def(id: ScalarId, names: Nameable, kernel: RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::List, TypePattern::Int]),
            result: ResultRule::SameAsArg(0),
            kernel: Kernel::Elementwise(kernel),
            volatility: Volatility::Immutable,
        }]),
    }
}

fn nullif_result_type(args: &[LogicalType]) -> Result<LogicalType> {
    let (left, right) = (super::operand(args, 0)?, super::operand(args, 1)?);
    crate::validate_equality_types(left, right)?;
    match collection_step::nullif_type_rule(*left == LogicalType::Null) {
        collection_step::NullifTypeRule::ReturnNull => Ok(LogicalType::Null),
        collection_step::NullifTypeRule::ReturnLeftMaybe => Ok(left.clone().maybe()),
    }
}

fn set_result_type(args: &[LogicalType]) -> Result<LogicalType> {
    let elem = match collection_step::set_element_rule(args.len()) {
        collection_step::SetElementRule::EmptyNothing => LogicalType::Nothing,
        collection_step::SetElementRule::JoinArgs => LogicalType::join_all(args),
    };
    Ok(LogicalType::List { kind: rtdb_value::logical::ListKind::Set, element: Box::new(elem) })
}

fn series_nth_result_type(args: &[LogicalType]) -> Result<LogicalType> {
    let (index, series) = args.split_last().ok_or_else(|| col_err("NTH expects 2 arguments"))?;
    nth_type(&[crate::series::result_type(series)?, index.clone()])
}

fn collection_access_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Nth,
            names: Nameable::named("nth"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Derived(nth_type),
                kernel: Kernel::Elementwise(eval_nth),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::GetField,
            names: Nameable::named("get_field"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Text]),
                result: ResultRule::Fixed(LogicalType::Null),
                kernel: Kernel::Elementwise(eval_get_field),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Cardinality,
            names: Nameable::named("cardinality"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::List]),
                result: i32_nullable(),
                kernel: Kernel::Elementwise(eval_cardinality),
                volatility: Volatility::Immutable,
            }]),
        },
        array_bound_def(ScalarId::ArrayLength, Nameable::named("array_length"), i32_nullable(), eval_array_length),
        array_bound_def(ScalarId::ArrayLower, Nameable::named("array_lower"), i32_nullable(), eval_array_lower),
        array_bound_def(ScalarId::ArrayUpper, Nameable::named("array_upper"), i32_nullable(), eval_array_length),
        array_bound_def(ScalarId::SqlArrayLength, Nameable::SyntaxOnly, sql_bound_type(), eval_sql_array_upper),
        array_bound_def(ScalarId::SqlArrayLower, Nameable::SyntaxOnly, sql_bound_type(), eval_sql_array_lower),
        array_bound_def(ScalarId::SqlArrayUpper, Nameable::SyntaxOnly, sql_bound_type(), eval_sql_array_upper),
        trim_array_def(ScalarId::TrimArray, Nameable::named("trim_array"), eval_trim_array),
        trim_array_def(ScalarId::SqlTrimArray, Nameable::SyntaxOnly, eval_sql_trim_array),
        FunctionDef {
            id: ScalarId::Coalesce,
            names: Nameable::named("coalesce"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| Ok(crate::types::coalesce_type(args.iter().cloned()))),
                kernel: Kernel::Elementwise(eval_coalesce),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Nullif,
            names: Nameable::named("nullif"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Derived(nullif_result_type),
                kernel: Kernel::Elementwise(eval_nullif),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

fn keyword_and_uri_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Keyword,
            names: Nameable::named("keyword"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Keyword)),
                    kernel: Kernel::Elementwise(eval_keyword),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Text]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Keyword)),
                    kernel: Kernel::Elementwise(eval_keyword),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::LocalName,
            names: Nameable::named("local_name"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Keyword]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(eval_local_name),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Namespace,
            names: Nameable::named("namespace"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Keyword]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(eval_namespace),
                volatility: Volatility::Immutable,
            }]),
        },
        uri_def(ScalarId::UriScheme, "uri_scheme", ScalarType::Utf8, eval_uri_scheme),
        uri_def(ScalarId::UriUserInfo, "uri_user_info", ScalarType::Utf8, eval_uri_user_info),
        uri_def(ScalarId::UriHost, "uri_host", ScalarType::Utf8, eval_uri_host),
        uri_def(ScalarId::UriPort, "uri_port", ScalarType::I32, eval_uri_port),
        uri_def(ScalarId::UriPath, "uri_path", ScalarType::Utf8, eval_uri_path),
        uri_def(ScalarId::UriQuery, "uri_query", ScalarType::Utf8, eval_uri_query),
        uri_def(ScalarId::UriFragment, "uri_fragment", ScalarType::Utf8, eval_uri_fragment),
    ]
}

fn series_and_misc_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Patch,
            names: Nameable::with_aliases("_patch", &["patch"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Derived(|args| Ok(super::operand(args, 0)?.join(super::operand(args, 1)?))),
                kernel: Kernel::Elementwise(eval_patch),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Set,
            names: Nameable::named("set"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 0, pattern: TypePattern::Any },
                result: ResultRule::Derived(set_result_type),
                kernel: Kernel::Typed(eval_set),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::GenerateSeries,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 4, pattern: TypePattern::Any },
                result: ResultRule::Derived(crate::series::result_type),
                kernel: Kernel::Elementwise(crate::series::materialize),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::IntegerSeriesCardinality,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 4, pattern: TypePattern::Any },
                result: i32_nullable(),
                kernel: Kernel::Elementwise(crate::series::cardinality),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::IntegerSeriesNth,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 3, max: 5, pattern: TypePattern::Any },
                result: ResultRule::Derived(series_nth_result_type),
                kernel: Kernel::Elementwise(crate::series::nth),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::RowNumber,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::I64)),
                kernel: Kernel::Elementwise(|_, _| Err(col_err("ROW_NUMBER runs as a window/ordinal operator"))),
                volatility: Volatility::Volatile,
            }]),
        },
        FunctionDef {
            id: ScalarId::LocalRowNumber,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::I64)),
                kernel: Kernel::Elementwise(|_, _| Err(col_err("LOCAL_ROW_NUMBER runs as a window/ordinal operator"))),
                volatility: Volatility::Volatile,
            }]),
        },
        FunctionDef {
            id: ScalarId::EntitySortKey,
            names: Nameable::named("entity_sort_key"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                kernel: Kernel::Elementwise(eval_entity_sort_key),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

pub fn defs() -> Vec<FunctionDef> {
    let mut out = collection_access_defs();
    out.extend(keyword_and_uri_defs());
    out.extend(series_and_misc_defs());
    out
}

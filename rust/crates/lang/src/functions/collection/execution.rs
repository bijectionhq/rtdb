use super::{col_err, nth_type};

use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    id::Keyword,
    logical::{LogicalType, ScalarType},
    numeric::integer,
    order::OrderKey,
    uri::UriParts,
    value::Value,
}};

use crate::collection_step;
use crate::context::EvalContext;
use crate::places::{self, Untrimmed};

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

#[cfg(test)]
#[test]
fn nth_preserves_nested_elements_and_checks_null_before_invalid_operands() {
    use rtdb_storage_encoding::logical::ListKind;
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

pub(super) fn eval_nth(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [list, index] = args else { return Err(col_err("NTH expects 2 arguments")); };
    if crate::kernel_step::strict_pair_null(is_null(list), is_null(index)) { return Ok(Value::Null); }
    let Some(view) = list.list_view() else { return Ok(Value::Null); };
    let idx = integer(index).ok_or_else(|| col_err("NTH index must be integer"))?;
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

pub(super) fn eval_get_field(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [record, field] = args else { return Err(col_err("GET_FIELD expects 2 arguments")); };
    if crate::kernel_step::strict_pair_null(is_null(record), is_null(field)) { return Ok(Value::Null); }
    let Value::Utf8(name) = field else { return Err(col_err("GET_FIELD field name must be text")); };
    field_value(record, name)
}

fn field_value(record: &Value, name: &str) -> Result<Value> {
    match record {
        Value::Struct(fields) => Ok(fields.get(name).cloned().unwrap_or(Value::Null)),
        Value::Map { entries, .. } => Ok(lookup_map_field(entries, name)),
        _ => Ok(Value::Null),
    }
}

/// A set of `args` in the declared integer types, so that two members which the answer cannot tell apart are counted once.
pub(super) fn eval_set(args: &[Value], declared: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
    match collection_step::eval_set_strategy(crate::has_short_integer(declared)) {
        collection_step::EvalSetStrategy::DirectSet => Ok(Value::set(args.to_vec())),
        collection_step::EvalSetStrategy::WithDeclaredIntegers => {
            crate::with_declared_integers(Value::Set(args.to_vec()), declared, &mut |bytes| ctx.reserve(bytes))
        }
    }
}

pub(super) fn eval_cardinality(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(col_err("CARDINALITY expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    crate::functions::count(collection_len(a)?).map(Value::I32)
}

fn collection_len(a: &Value) -> Result<usize> {
    if let Some(view) = a.list_view() { return Ok(view.len()); }
    match a {
        Value::Set(items) => Ok(items.len()),
        Value::Map { entries, .. } => Ok(entries.len()),
        _ => Err(col_err("CARDINALITY requires collection operand")),
    }
}

/// Returns an array bound using only the ordinary array's logical length.
pub fn array_bound_value(length: Option<usize>, dimension: &Value, lower: bool) -> Result<Value> {
    let index = match dimension { Value::I64(index) => Some(*index), _ => None };
    let action = collection_step::bound_input(length, is_null(dimension), index, lower)
        .ok_or_else(|| col_err("An array bound requires a signed 64-bit dimension"))?;
    bound_result(action)
}

fn bound_result(action: collection_step::ArrayBoundAction) -> Result<Value> {
    match action {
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
    if crate::kernel_step::strict_pair_null(is_null(array), is_null(dimension)) { return Ok(Value::Null); }
    let Value::List(array) = array else { return Err(col_err("An array bound requires an ordinary list")); };
    bound(Some(array.len()), dimension, lower)
}

pub(super) fn eval_array_length(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    array_bound(args, false, array_bound_value)
}

pub(super) fn eval_array_lower(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    array_bound(args, true, array_bound_value)
}

pub(super) fn eval_sql_array_upper(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    array_bound(args, false, sql_array_bound_value)
}

pub(super) fn eval_sql_array_lower(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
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

pub(super) fn eval_trim_array(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    trimmed_array(args, ctx, trim_array_length)
}

pub(super) fn eval_sql_trim_array(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    trimmed_array(args, ctx, sql_trim_array_length)
}

fn reserve_trim(keep: usize, ctx: &EvalContext<'_>) -> Result<()> {
    if !collection_step::trim_keep_fits_i32(keep) { return Err(crate::errors::overflow()); }
    let bytes = collection_step::trim_reservation_bytes(keep, std::mem::size_of::<Value>())
        .ok_or_else(crate::errors::overflow)?;
    ctx.allocation.reserve(bytes)?;
    Ok(())
}

fn trimmed_array(args: &[Value], ctx: &EvalContext<'_>, kept: fn(usize, &Value) -> Result<usize>) -> Result<Value> {
    let [arr, count] = args else { return Err(col_err("TRIM_ARRAY expects 2 arguments")); };
    if crate::kernel_step::strict_pair_null(is_null(arr), is_null(count)) { return Ok(Value::Null); }
    let Some(view) = arr.list_view() else { return Err(col_err("TRIM_ARRAY requires array operand")); };
    let keep = kept(view.len(), count)?;
    reserve_trim(keep, ctx)?;
    let mut items: Vec<Value> = view.iter().take(keep).map(|v| v.into_owned()).collect();
    items.resize(keep, Value::Null);
    Ok(Value::list(items))
}

pub(super) fn eval_coalesce(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    for arg in args {
        if !is_null(arg) {
            return Ok(arg.clone());
        }
    }
    Ok(Value::Null)
}

pub(super) fn eval_nullif(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else { return Err(col_err("NULLIF expects 2 arguments")); };
    let (left_null, right_null) = (is_null(a), is_null(b));
    let eq_true = if crate::kernel_step::strict_pair_null(left_null, right_null) {
        false
    } else {
        OrderKey::from_value(a, ctx.timezone)?.sql_eq(&OrderKey::from_value(b, ctx.timezone)?) == Some(true)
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

pub(super) fn eval_keyword(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    use collection_step::KeywordArityAction;
    match (collection_step::keyword_arity_action(args.len()), args) {
        (KeywordArityAction::Unary, [a]) => eval_keyword_unary(a),
        (KeywordArityAction::Binary, [ns, name]) => eval_keyword_binary(ns, name),
        _ => Err(col_err("KEYWORD expects 1 or 2 arguments")),
    }
}

pub(super) fn eval_local_name(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(col_err("LOCAL_NAME expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::Keyword(k) = a else { return Err(col_err("LOCAL_NAME requires keyword")); };
    let text = k.as_str();
    let local = text.rsplit_once('/').map_or(text, |(_, name)| name);
    Ok(Value::Utf8(local.to_owned()))
}

pub(super) fn eval_namespace(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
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
    let text = match a {
        Value::Null | Value::Undefined => return Ok(Value::Null),
        Value::Uri(s) | Value::Utf8(s) => s.as_str(),
        _ => return Err(col_err("URI accessor requires URI or text")),
    };
    let parts = UriParts::parse(text)?;
    Ok(match extract(&parts) { Some(value) => value, None => Value::Null })
}

pub(super) fn eval_uri_scheme(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.scheme().map(|s| Value::Utf8(s.to_owned())))
}
pub(super) fn eval_uri_user_info(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.user_info().map(|s| Value::Utf8(s.into_owned())))
}
pub(super) fn eval_uri_host(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.host().map(|s| Value::Utf8(s.to_owned())))
}
pub(super) fn eval_uri_port(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.port().map(Value::I32))
}
pub(super) fn eval_uri_path(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.path().map(|s| Value::Utf8(s.into_owned())))
}
pub(super) fn eval_uri_query(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.query().map(|s| Value::Utf8(s.into_owned())))
}
pub(super) fn eval_uri_fragment(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    uri_part(args, |p| p.fragment().map(|s| Value::Utf8(s.into_owned())))
}

pub(super) fn eval_patch(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [base, patch] = args else { return Err(col_err("PATCH expects 2 arguments")); };
    match collection_step::patch_action(is_null(base), is_null(patch)) {
        collection_step::PatchAction::ReturnPatch => Ok(patch.clone()),
        collection_step::PatchAction::ReturnBase => Ok(base.clone()),
        collection_step::PatchAction::MergeStructs => merge_fields(base, patch),
    }
}

fn merge_fields(base: &Value, patch: &Value) -> Result<Value> {
    let (Value::Struct(mut fields), Value::Struct(updates)) = (base.clone(), patch) else {
        return Err(col_err("PATCH requires struct operands"));
    };
    for (k, v) in updates {
        fields.insert(k.clone(), v.clone());
    }
    Ok(Value::Struct(fields))
}

pub(super) fn eval_entity_sort_key(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(col_err("entity_sort_key expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let id = a.entity_id()?;
    Ok(Value::Binary(id.handle_bytes()))
}

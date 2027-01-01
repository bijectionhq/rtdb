use arrow_array::{BinaryArray, FixedSizeBinaryArray, StringArray, types::Int32Type};
use rtdb_columnar::{ChargedColumn, FundedBinaryBuilder, FundedColumnBuilder, FundedStringBuilder};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    logical::LogicalType,
    numeric::integer,
    value::Value,
}};

use crate::lift::check_row;
use crate::arrow_kernel::{ArrowInput, filled_column, primitive_column, text_input};
use crate::context::EvalContext;
use crate::kernel::Operand;
use crate::places;
use crate::string_step::{self, FormatNullAction, FormatSpecifier, SplitArrayMode};

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn str_err(msg: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

pub(super) fn eval_concat(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let mut out = String::new();
    for arg in args {
        if is_null(arg) {
            return Ok(Value::Null);
        }
        match arg {
            Value::Utf8(s) => {
                ctx.reserve(s.len())?;
                out.push_str(s);
            }
            _ => return Err(str_err("CONCAT requires text arguments")),
        }
    }
    Ok(Value::Utf8(out))
}

pub(super) fn eval_concat_binary(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let [Value::Binary(left), Value::Binary(right)] = args else {
        return Err(str_err("Binary concatenation requires two binary arguments"));
    };
    concat_bytes(left, right, ctx).map(Value::Binary)
}

fn concat_bytes(left: &[u8], right: &[u8], ctx: &EvalContext<'_>) -> Result<Vec<u8>> {
    let len = rtdb_budget::allocation::checked_add(left.len(), right.len())?;
    ctx.reserve(len)?;
    let mut result = Vec::with_capacity(len);
    result.extend_from_slice(left);
    result.extend_from_slice(right);
    Ok(result)
}

fn append_str_int(arg: &Value, out: &mut String) -> bool {
    match arg {
        Value::I8(v) => out.push_str(&v.to_string()),
        Value::I16(v) => out.push_str(&v.to_string()),
        Value::I32(v) => out.push_str(&v.to_string()),
        Value::I64(v) => out.push_str(&v.to_string()),
        _ => return false,
    }
    true
}

fn append_str_scalar(arg: &Value, out: &mut String) -> bool {
    match arg {
        Value::Null | Value::Undefined => true,
        Value::Utf8(s) => { out.push_str(s); true }
        Value::Bool(b) => { out.push_str(if *b { "true" } else { "false" }); true }
        other => append_str_int(other, out),
    }
}

fn append_str_extended(arg: &Value, out: &mut String, ctx: &EvalContext<'_>) -> Result<()> {
    match arg {
        Value::F32(v) => out.push_str(&v.to_string()),
        Value::F64(v) => out.push_str(&v.to_string()),
        Value::Keyword(k) => { out.push(':'); out.push_str(k.as_str()); }
        Value::Uuid(u) => out.push_str(&uuid::Uuid::from_bytes(*u).to_string()),
        other => append_str_object(other, out, ctx)?,
    }
    Ok(())
}

fn append_str_object(arg: &Value, out: &mut String, ctx: &EvalContext<'_>) -> Result<()> {
    match arg {
        Value::Uri(u) => out.push_str(u),
        Value::Oid(_) | Value::RegClass(_) | Value::RegProc(_)
        | Value::Binary(_) | Value::FixedSizeBinary(_) => out.push_str(&crate::cast::cast_to_text(arg, ctx)?),
        Value::List(values) | Value::FixedSizeList(values) => {
            rtdb_storage_encoding::canonical_size::value_bytes(arg)?;
            append_str_list(values.view(), out, ctx)?;
        }
        other => out.push_str(&format!("{other:?}")),
    }
    Ok(())
}

/// Renders the arguments using the STR builtin.
pub fn str_values(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let mut out = String::new();
    for arg in args {
        if !append_str_scalar(arg, &mut out) {
            append_str_extended(arg, &mut out, ctx)?;
        }
    }
    Ok(Value::Utf8(out))
}

/// The arguments with each infinity as the text that SQL gives it.
fn sql_infinities(args: &[Value]) -> std::borrow::Cow<'_, [Value]> {
    if args.iter().all(|value| crate::cast::sql_infinity_text(value).is_none()) {
        return args.into();
    }
    args.iter().map(|value| crate::cast::sql_infinity_text(value).map_or_else(|| value.clone(), Value::Utf8)).collect()
}

pub(super) fn eval_sql_str(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> { str_values(&sql_infinities(args), ctx) }

pub(super) fn eval_sql_format(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> { eval_format(&sql_infinities(args), ctx) }

fn append_escaped_utf8_item(text: &str, out: &mut String, ctx: &EvalContext<'_>) -> Result<()> {
    let bound = string_step::str_list_utf8_reserve_bytes(text.len()).ok_or_else(crate::errors::overflow)?;
    ctx.reserve(bound)?;
    out.push('"');
    for character in text.chars() {
        append_escaped_char(character, out);
    }
    out.push('"');
    Ok(())
}

fn append_escaped_char(character: char, out: &mut String) {
    use string_step::Escape;
    match string_step::list_escape(u32::from(character)) {
        Escape::Slash => { out.push('\\'); out.push(character); }
        Escape::Unicode => out.push_str(&format!("\\u{:04x}", u32::from(character))),
        Escape::Plain => out.push(character),
    }
}

fn append_uri(text: &str, out: &mut String, ctx: &EvalContext<'_>) -> Result<()> {
    let uri = rtdb_storage_encoding::uri::UriParts::parse(text)?;
    let bytes = string_step::str_list_uri_reserve_bytes(uri.ascii_allocation_bound()?)
        .ok_or_else(crate::errors::overflow)?;
    ctx.reserve(bytes)?;
    out.push_str("#xt/uri \"");
    out.push_str(&uri.to_ascii_string());
    out.push('"');
    Ok(())
}

fn append_list_item(value: &Value, out: &mut String, ctx: &EvalContext<'_>) -> Result<()> {
    match value {
        Value::Uri(text) => append_uri(text, out, ctx)?,
        Value::List(items) | Value::FixedSizeList(items) => append_str_list(items.view(), out, ctx)?,
        Value::Null | Value::Undefined => { ctx.reserve(3)?; out.push_str("nil"); }
        Value::Utf8(text) => append_escaped_utf8_item(text, out, ctx)?,
        atom => append_atom(atom, out, ctx)?,
    }
    Ok(())
}

fn append_atom(atom: &Value, out: &mut String, ctx: &EvalContext<'_>) -> Result<()> {
    let Value::Utf8(text) = str_values(std::slice::from_ref(atom), ctx)? else {
        return Err(str_err("STR returns text"));
    };
    ctx.reserve(text.len())?;
    out.push_str(&text);
    Ok(())
}

fn append_str_list(view: rtdb_storage_encoding::list_value::ListView<'_>, out: &mut String, ctx: &EvalContext<'_>) -> Result<()> {
    if let Some(text) = crate::value_ops::float_list_text(view, 0..view.len()) {
        ctx.reserve(text.len())?;
        out.push_str(&text);
        return Ok(());
    }
    append_items(view, out, ctx)
}

fn append_items(view: rtdb_storage_encoding::list_value::ListView<'_>, out: &mut String, ctx: &EvalContext<'_>) -> Result<()> {
    ctx.reserve(view.len().saturating_add(2))?;
    out.push('[');
    for (index, value) in view.iter().enumerate() {
        if string_step::str_list_cancel_check_due(index) { ctx.check_cancelled()?; }
        if index != 0 { out.push(' '); }
        append_list_item(value.as_ref(), out, ctx)?;
    }
    out.push(']');
    Ok(())
}

pub(super) fn eval_octet_length(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else {
        return Err(str_err("OCTET_LENGTH expects 1 argument"));
    };
    if is_null(a) {
        return Ok(Value::Null);
    }
    match a {
        Value::Binary(b) | Value::FixedSizeBinary(b) => crate::functions::count(b.len()).map(Value::I32),
        _ => Err(str_err("OCTET_LENGTH requires binary input")),
    }
}

// A length past INTEGER goes to the row form, which refuses it.
fn binary_length(value: &Value) -> Option<i32> {
    match value {
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => i32::try_from(bytes.len()).ok(),
        _ => None,
    }
}

pub(super) fn octet_length_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    let [input] = args else {
        return crate::lift::lift_elementwise_column(eval_octet_length, args, len, ty, ctx);
    };
    if let Some(input) = ArrowInput::<BinaryArray, _>::new(*input, binary_length) {
        return primitive_column::<Int32Type>(len, ctx, |row| {
            Ok(input.get(row, |array, row| array.value_length(row)))
        });
    }
    if let Some(input) = ArrowInput::<FixedSizeBinaryArray, _>::new(*input, binary_length) {
        return primitive_column::<Int32Type>(len, ctx, |row| {
            Ok(input.get(row, |array, _| array.value_length()))
        });
    }
    crate::lift::lift_elementwise_column(eval_octet_length, args, len, ty, ctx)
}

pub(super) fn concat_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
        args.len(), size_of::<ArrowInput<'_, StringArray, &str>>(),
    )?)?;
    let Some(inputs) = args.iter().copied().map(text_input).collect::<Option<Vec<_>>>() else {
        return crate::lift::lift_elementwise_column(eval_concat, args, len, ty, ctx);
    };
    filled_column(len, ctx, |credit| {
        let mut output = FundedStringBuilder::new(credit);
        for row in 0..len {
            check_row(row, ctx)?;
            match concat_row(&inputs, row, ctx)? {
                Some(text) => output.append_value(text)?,
                None => output.append_null()?,
            }
        }
        output.finish()
    })
}

fn concat_row<'a>(inputs: &[ArrowInput<'a, StringArray, &'a str>], row: usize, ctx: &EvalContext<'_>) -> Result<Option<String>> {
    let mut text = String::new();
    for input in inputs {
        let Some(part) = input.get(row, StringArray::value) else { return Ok(None); };
        ctx.reserve(part.len())?;
        text.push_str(part);
    }
    Ok(Some(text))
}

fn binary_input(operand: Operand<'_>) -> Option<ArrowInput<'_, BinaryArray, &[u8]>> {
    ArrowInput::new(operand, |value| match value {
        Value::Binary(bytes) => Some(bytes.as_slice()),
        _ => None,
    })
}

pub(super) fn concat_binary_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    let [left, right] = args else {
        return crate::lift::lift_elementwise_column(eval_concat_binary, args, len, ty, ctx);
    };
    let (Some(left), Some(right)) = (binary_input(*left), binary_input(*right)) else {
        return crate::lift::lift_elementwise_column(eval_concat_binary, args, len, ty, ctx);
    };
    concat_binary_inputs(left, right, len, ctx)
}

fn concat_binary_inputs<'a>(
    left: ArrowInput<'a, BinaryArray, &'a [u8]>, right: ArrowInput<'a, BinaryArray, &'a [u8]>,
    len: usize, ctx: &EvalContext<'_>,
) -> Result<ChargedColumn> {
    filled_column(len, ctx, |credit| {
        let mut output = FundedBinaryBuilder::new(credit);
        for row in 0..len {
            check_row(row, ctx)?;
            match left.get(row, BinaryArray::value).zip(right.get(row, BinaryArray::value)) {
                Some((left, right)) => output.append_value(concat_bytes(left, right, ctx)?)?,
                None => output.append_null()?,
            }
        }
        output.finish()
    })
}

#[derive(Clone, Copy)]
enum Trim { Both, Left, Right }

fn trim_text(mode: Trim, text: &str, chars: &str) -> Value {
    let set: Vec<char> = chars.chars().collect();
    let trimmed = match mode {
        Trim::Both => text.trim_matches(set.as_slice()),
        Trim::Left => text.trim_start_matches(set.as_slice()),
        Trim::Right => text.trim_end_matches(set.as_slice()),
    };
    Value::Utf8(trimmed.to_owned())
}

fn trim_bytes(mode: Trim, bytes: &[u8], chars: &[u8]) -> Value {
    let (start, end) = match mode {
        Trim::Both => string_step::binary_trim_bounds(bytes, chars),
        Trim::Left => (string_step::trim_byte_start(bytes, chars), bytes.len()),
        Trim::Right => (0, string_step::trim_byte_end(bytes, chars)),
    };
    Value::Binary(bytes.split_at(end).0.split_at(start).1.to_vec())
}

fn trim(args: &[Value], mode: Trim, message: &str) -> Result<Value> {
    if args.iter().any(is_null) { return Ok(Value::Null); }
    match args {
        [Value::Utf8(s), Value::Utf8(chars)] => Ok(trim_text(mode, s, chars)),
        [Value::Binary(bytes) | Value::FixedSizeBinary(bytes), Value::Binary(chars) | Value::FixedSizeBinary(chars)] =>
            Ok(trim_bytes(mode, bytes, chars)),
        _ => Err(str_err(message)),
    }
}

pub(super) fn eval_trim(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    trim(args, Trim::Both, "TRIM requires text arguments")
}

pub(super) fn eval_ltrim(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    trim(args, Trim::Left, "LTRIM requires text arguments")
}

pub(super) fn eval_rtrim(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    trim(args, Trim::Right, "RTRIM requires text arguments")
}

pub(super) fn eval_substring(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let start = args.get(1).and_then(integer).ok_or_else(|| str_err("SUBSTRING start must be integer"))?;
    let length = args.get(2).map(|length| integer(length).ok_or_else(|| str_err("SUBSTRING length must be integer"))).transpose()?;
    let (skip, take) = places::window(start, length)
        .ok_or_else(|| Anomaly::from_code(crate::errors::NEGATIVE_SUBSTRING_LENGTH, "Negative substring length"))?;
    substring(args.first(), skip, take)
}

fn substring(input: Option<&Value>, skip: usize, take: usize) -> Result<Value> {
    match input {
        Some(Value::Utf8(text)) => Ok(Value::Utf8(text.chars().skip(skip).take(take).collect())),
        Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) => {
            let (from, to) = string_step::binary_substring_bounds(bytes.len(), skip, take);
            Ok(Value::Binary(bytes.split_at(to).0.split_at(from).1.to_vec()))
        }
        _ => Err(str_err("SUBSTRING requires a string or binary first argument")),
    }
}

pub(super) fn eval_overlay(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let (Some(Value::Utf8(target)), Some(Value::Utf8(placing)), Some(start_v)) =
        (args.first(), args.get(1), args.get(2))
    else {
        return Err(str_err("OVERLAY requires (text, text, integer[, integer])"));
    };
    let start = integer(start_v).ok_or_else(|| str_err("OVERLAY start must be integer"))?;
    let remove_len = overlay_length(args.get(3), placing)?;
    Ok(overlay_text(target, placing, string_step::overlay_effective_start(start), remove_len))
}

fn overlay_length(length: Option<&Value>, placing: &str) -> Result<i128> {
    Ok(match length {
        Some(v) => string_step::overlay_effective_remove_len(
            integer(v).ok_or_else(|| str_err("OVERLAY length must be integer"))?,
        ),
        None => placing.chars().count() as i128,
    })
}

pub(super) fn eval_position(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [needle, haystack] = args else { return Err(str_err("POSITION expects 2 arguments")); };
    if crate::kernel_step::strict_pair_null(is_null(needle), is_null(haystack)) { return Ok(Value::Null); }
    let (Value::Utf8(n), Value::Utf8(h)) = (needle, haystack) else {
        return Err(str_err("POSITION requires text operands"));
    };
    let offset = h.split_once(n.as_str()).map(|(before, _)| before.chars().count());
    let pos = string_step::position_one_based(offset).ok_or_else(crate::errors::overflow)?;
    crate::functions::count(pos).map(Value::I32)
}

pub(super) fn eval_octet_position(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [needle, haystack] = args else { return Err(str_err("OCTET_POSITION expects 2 arguments")); };
    if crate::kernel_step::strict_pair_null(is_null(needle), is_null(haystack)) { return Ok(Value::Null); }
    let (Value::Utf8(n), Value::Utf8(h)) = (needle, haystack) else {
        return Err(str_err("OCTET_POSITION requires text operands"));
    };
    let pos = string_step::position_one_based(h.find(n.as_str())).ok_or_else(crate::errors::overflow)?;
    crate::functions::count(pos).map(Value::I32)
}

pub(super) fn eval_replace(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [s, from, to] = args else { return Err(str_err("REPLACE expects 3 arguments")); };
    if crate::kernel_step::strict_triple_null(is_null(s), is_null(from), is_null(to)) { return Ok(Value::Null); }
    let (Value::Utf8(s), Value::Utf8(from), Value::Utf8(to)) = (s, from, to) else {
        return Err(str_err("REPLACE requires text arguments"));
    };
    Ok(Value::Utf8(s.replace(from.as_str(), to.as_str())))
}

/// SQL REPLACE: an empty text to look for is found nowhere.
pub(super) fn eval_sql_replace(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    match args {
        [Value::Utf8(text), Value::Utf8(from), Value::Utf8(_)] if from.is_empty() => Ok(Value::Utf8(text.clone())),
        _ => eval_replace(args, ctx),
    }
}

/// SQL OVERLAY: the text before `start`, the new text, and the old text from `start + length` on, also where the length
/// is negative. No text comes before a start below one, so that is refused.
pub(super) fn eval_sql_overlay(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let [Value::Utf8(target), Value::Utf8(placing), start, length] = args else {
        return Err(str_err("OVERLAY requires (text, text, integer, integer)"));
    };
    sql_overlay_text(target, placing, start, length)
}

fn sql_overlay_text(target: &str, placing: &str, start: &Value, length: &Value) -> Result<Value> {
    let (Some(start), Some(length)) = (integer(start), integer(length)) else {
        return Err(str_err("OVERLAY start and length must be integers"));
    };
    if !string_step::sql_overlay_start_valid(start) {
        return Err(Anomaly::from_code(crate::errors::NEGATIVE_SUBSTRING_LENGTH, "Negative substring length"));
    }
    Ok(overlay_text(target, placing, start, length))
}

fn overlay_text(target: &str, placing: &str, start: i128, length: i128) -> Value {
    let (before, left_out) = places::overlaid(start, length);
    let mut output: String = target.chars().take(before).collect();
    output.push_str(placing);
    output.extend(target.chars().skip(left_out));
    Value::Utf8(output)
}

fn split_part_lookup<'a>(s: &'a str, delim: &str, n: i128) -> &'a str {
    // An empty delimiter splits nothing, so the text is its only field.
    let parts: Vec<&str> = if delim.is_empty() { vec![s] } else { s.split(delim).collect() };
    match places::field_index(n, parts.len()).and_then(|index| parts.get(index)) {
        Some(&part) => part,
        None => "",
    }
}

pub(super) fn eval_split_part(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [s, delim, idx] = args else { return Err(str_err("SPLIT_PART expects 3 arguments")); };
    if crate::kernel_step::strict_triple_null(is_null(s), is_null(delim), is_null(idx)) { return Ok(Value::Null); }
    let (Value::Utf8(s), Value::Utf8(delim), Some(n)) = (s, delim, integer(idx)) else {
        return Err(str_err("SPLIT_PART requires (text, text, integer)"));
    };
    if !string_step::split_part_index_valid(n) {
        return Err(Anomaly::from_code(crate::errors::INVALID_ARGUMENT, "SPLIT_PART field position must not be zero"));
    }
    Ok(Value::Utf8(split_part_lookup(s, delim, n).to_owned()))
}

pub(super) fn eval_quote_ident(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(str_err("QUOTE_IDENT expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::Utf8(s) = a else { return Err(str_err("QUOTE_IDENT requires text input")); };
    Ok(Value::Utf8(rtdb_sql_syntax::ident::quote_ident(s)))
}

pub(super) fn eval_parse_ident(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let Some(first) = args.first() else { return Err(str_err("PARSE_IDENT expects 1 or 2 arguments")); };
    if args.iter().any(is_null) { return Ok(Value::Null); }
    let Value::Utf8(s) = first else { return Err(str_err("PARSE_IDENT requires text input")); };
    qualified_names(s, args.get(1))
}

fn qualified_names(s: &str, option: Option<&Value>) -> Result<Value> {
    let strict = !matches!(option, Some(Value::Bool(false)));
    // `quote_ident` writes an empty name as `""`, and `parse_qualified` reads it back. As an identifier it is refused.
    let names = rtdb_sql_syntax::ident::parse_qualified(s, strict)
        .filter(|names| names.iter().all(|name| !name.is_empty()))
        .ok_or_else(|| str_err("PARSE_IDENT requires a qualified name of quoted or unquoted identifiers"))?;
    Ok(Value::list(names.into_iter().map(Value::Utf8).collect()))
}

/// The text that FORMAT puts in for an argument: its cast to text, or what STR gives where no cast exists.
fn format_text(value: &Value, ctx: &EvalContext<'_>) -> Result<String> {
    if let Some(text) = crate::cast::text_form(value, ctx)? { return Ok(text); }
    match str_values(std::slice::from_ref(value), ctx)? {
        Value::Utf8(text) => Ok(text),
        _ => Err(str_err("FORMAT argument has no text")),
    }
}

fn append_formatted_arg(spec: FormatSpecifier, value: &Value, out: &mut String, ctx: &EvalContext<'_>) -> Result<()> {
    match string_step::format_null_action(spec, is_null(value)) {
        FormatNullAction::EmitNullKeyword => out.push_str("NULL"),
        FormatNullAction::EmitEmpty => {}
        FormatNullAction::FormatValue => append_format_text(spec, &format_text(value, ctx)?, out),
    }
    Ok(())
}

fn append_format_text(spec: FormatSpecifier, text: &str, out: &mut String) {
    match spec {
        FormatSpecifier::String => out.push_str(text),
        FormatSpecifier::Ident => out.push_str(&rtdb_sql_syntax::ident::quote_ident(text)),
        _ => {
            out.push('\'');
            out.push_str(&text.replace('\'', "''"));
            out.push('\'');
        }
    }
}

fn eval_format_specifier(
    spec: FormatSpecifier,
    args: &[Value],
    arg_idx: &mut usize,
    out: &mut String,
    ctx: &EvalContext<'_>,
) -> Result<()> {
    match spec {
        FormatSpecifier::LiteralPercent => out.push('%'),
        FormatSpecifier::Invalid => return Err(Anomaly::from_code(crate::errors::INVALID_FORMAT, "Invalid FORMAT specifier")),
        _ => {
            let value = args.get(*arg_idx)
                .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_FORMAT, "FORMAT has too few arguments for its template"))?;
            *arg_idx += 1;
            append_formatted_arg(spec, value, out, ctx)?;
        }
    }
    Ok(())
}

pub(super) fn eval_format(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let Some(first) = args.first() else { return Err(str_err("FORMAT expects at least 1 argument")); };
    if is_null(first) { return Ok(Value::Null); }
    let Value::Utf8(fmt_str) = first else { return Err(str_err("FORMAT requires text template")); };
    render_template(fmt_str, args, ctx)
}

fn render_template(fmt_str: &str, args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let mut out = String::new();
    let mut chars = fmt_str.chars();
    let mut arg_idx = 1usize;
    while let Some(ch) = chars.next() {
        if ch != '%' { out.push(ch); continue; }
        let spec = string_step::format_specifier_action(chars.next());
        eval_format_specifier(spec, args, &mut arg_idx, &mut out, ctx)?;
    }
    Ok(Value::Utf8(out))
}

fn parse_like_escape(arg: Option<&Value>) -> Result<Option<char>> {
    match arg {
        None => Ok(None),
        Some(Value::Utf8(escape)) => {
            let mut chars = escape.chars();
            let first = chars.next();
            if !string_step::like_escape_valid(chars.next().is_some()) {
                return Err(str_err("LIKE escape must contain at most one character"));
            }
            Ok(first)
        }
        _ => Err(str_err("LIKE escape must be text")),
    }
}

fn eval_like_impl(args: &[Value], case_insensitive: bool, ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) { return Ok(Value::Null); }
    if let [Value::Binary(text), Value::Binary(pattern)] = args {
        if string_step::binary_like_eligible(true, case_insensitive) {
            return crate::regex::binary_like(text, pattern, ctx.allocation).map(Value::Bool);
        }
    }
    text_like(args, case_insensitive, ctx)
}

fn text_like(args: &[Value], case_insensitive: bool, ctx: &EvalContext<'_>) -> Result<Value> {
    let (Some(Value::Utf8(text)), Some(Value::Utf8(pat))) = (args.first(), args.get(1)) else {
        return Err(str_err("LIKE requires text operands"));
    };
    let escape = parse_like_escape(args.get(2))?;
    let mut patterns = crate::like::LikePatterns::new(escape, case_insensitive, ctx.allocation);
    let program = patterns.compiled(pat)?
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_PATTERN, "LIKE pattern ends with a dangling escape"))?;
    Ok(Value::Bool(program.is_match(text)))
}

pub(super) fn eval_like(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_like_impl(args, false, ctx)
}

pub(super) fn eval_ilike(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_like_impl(args, true, ctx)
}

pub(super) fn eval_like_regex(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let (Some(Value::Utf8(text)), Some(Value::Utf8(pat))) = (args.first(), args.get(1)) else {
        return Err(str_err("LIKE_REGEX requires text operands"));
    };
    let flags = regex_flags(args.get(2))?;
    let program = crate::regex::RegexProgram::compile(pat, flags, ctx.allocation)?;
    Ok(Value::Bool(program.is_match(text)))
}

fn regex_flags(option: Option<&Value>) -> Result<&str> {
    Ok(match option {
        Some(Value::Utf8(f)) => f.as_str(),
        None => "",
        _ => return Err(str_err("LIKE_REGEX flags must be text")),
    })
}

pub(super) fn eval_regexp_replace(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let (Some(Value::Utf8(text)), Some(Value::Utf8(pat)), Some(Value::Utf8(rep))) =
        (args.first(), args.get(1), args.get(2))
    else {
        return Err(str_err("REGEXP_REPLACE requires text arguments"));
    };
    let tail: Vec<_> = args.iter().skip(3).collect();
    let compiled = crate::regex::CompiledReplacement::for_call(pat, rep, &tail, ctx.allocation)?;
    compiled.replace(text, ctx.allocation).map(Value::Utf8)
}

fn split_to_array_values(text: &str, delim: Option<&str>, null_str: Option<&str>) -> Vec<Value> {
    let delim_str = match delim { Some(d) => d, None => "" };
    let mode = string_step::string_to_array_mode(delim.is_none(), text.is_empty(), delim_str.is_empty());
    split_fields(text, delim_str, null_str, mode)
}

fn split_fields(text: &str, delim_str: &str, null_str: Option<&str>, mode: SplitArrayMode) -> Vec<Value> {
    let field = |s: &str| if null_str == Some(s) { Value::Null } else { Value::Utf8(s.to_owned()) };
    match mode {
        SplitArrayMode::Chars => text.chars().map(|c| field(c.encode_utf8(&mut [0; 4]))).collect(),
        SplitArrayMode::EmptyList => vec![],
        SplitArrayMode::WholeText => vec![field(text)],
        SplitArrayMode::SplitByDelim => text.split(delim_str).map(field).collect(),
    }
}

fn parse_string_to_array_delim(arg: Option<&Value>) -> Result<Option<&str>> {
    match arg {
        None | Some(Value::Null | Value::Undefined) => Ok(None),
        Some(Value::Utf8(d)) => Ok(Some(d.as_str())),
        _ => Err(str_err("STRING_TO_ARRAY delimiter must be text")),
    }
}

fn parse_string_to_array_null(arg: Option<&Value>) -> Result<Option<&str>> {
    match arg {
        None | Some(Value::Null | Value::Undefined) => Ok(None),
        Some(Value::Utf8(text)) => Ok(Some(text.as_str())),
        Some(_) => Err(str_err("STRING_TO_ARRAY null string must be text")),
    }
}

pub(super) fn eval_string_to_array(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let Some(first) = args.first() else {
        return Err(str_err("STRING_TO_ARRAY expects 2 or 3 arguments"));
    };
    if is_null(first) { return Ok(Value::Null); }
    let Value::Utf8(text) = first else { return Err(str_err("STRING_TO_ARRAY requires text input")); };
    let delim = parse_string_to_array_delim(args.get(1))?;
    let null_str = parse_string_to_array_null(args.get(2))?;
    Ok(Value::list(split_to_array_values(text, delim, null_str)))
}

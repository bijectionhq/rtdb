//! String, identifier-quoting, and regex scalar callables (Pass I §3.2, §3.1).
//!
//! `quote_ident` delegates directly to `rtdb_sql_ident::quote_ident`, sharing the single lexicon.
//! `parse_ident` reads that output back with `rtdb_sql_ident::parse_qualified`.
//! `lower` and `upper` carry both text overloads and period-bound overloads in one `FunctionDef`
//! so the catalog has one canonical name per callable.

use arrow_array::{BinaryArray, FixedSizeBinaryArray, StringArray, types::Int32Type};
use rtdb_columnar::{ChargedColumn, FundedBinaryBuilder, FundedColumnBuilder, FundedStringBuilder};
use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    numeric::integer,
    value::Value,
};

use crate::arrow_kernel::{ArrowInput, check_row, filled_column, primitive_column};
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::{Kernel, Operand};
use crate::places;
use crate::string_step::{self, FormatNullAction, FormatSpecifier, SplitArrayMode};
use crate::text_kernel::{TextFn, text_input};
use crate::volatility::Volatility;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn str_err(msg: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

fn eval_concat(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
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

fn eval_concat_binary(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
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
        Value::Uri(u) => out.push_str(u),
        Value::Oid(_) | Value::RegClass(_) | Value::RegProc(_)
        | Value::Binary(_) | Value::FixedSizeBinary(_) => out.push_str(&crate::cast::cast_to_text(arg, ctx)?),
        Value::List(values) | Value::FixedSizeList(values) => {
            rtdb_value::canonical_size::value_bytes(arg)?;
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

fn eval_sql_str(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> { str_values(&sql_infinities(args), ctx) }

fn eval_sql_format(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> { eval_format(&sql_infinities(args), ctx) }

fn append_escaped_utf8_item(text: &str, out: &mut String, ctx: &EvalContext<'_>) -> Result<()> {
    let bound = string_step::str_list_utf8_reserve_bytes(text.len()).ok_or_else(crate::errors::overflow)?;
    ctx.reserve(bound)?;
    out.push('"');
    for character in text.chars() {
        match character {
            '"' | '\\' => { out.push('\\'); out.push(character); }
            character if character <= '\u{001f}' => out.push_str(&format!("\\u{:04x}", u32::from(character))),
            character => out.push(character),
        }
    }
    out.push('"');
    Ok(())
}

fn append_list_item(value: &Value, out: &mut String, ctx: &EvalContext<'_>) -> Result<()> {
    match value {
        Value::Uri(text) => {
            let uri = rtdb_value::uri::UriParts::parse(text)?;
            let bytes = string_step::str_list_uri_reserve_bytes(uri.ascii_allocation_bound()?)
                .ok_or_else(crate::errors::overflow)?;
            ctx.reserve(bytes)?;
            out.push_str("#xt/uri \"");
            out.push_str(&uri.to_ascii_string());
            out.push('"');
        }
        Value::List(items) | Value::FixedSizeList(items) => append_str_list(items.view(), out, ctx)?,
        Value::Null | Value::Undefined => { ctx.reserve(3)?; out.push_str("nil"); }
        Value::Utf8(text) => append_escaped_utf8_item(text, out, ctx)?,
        atom => {
            let Value::Utf8(text) = str_values(std::slice::from_ref(atom), ctx)? else {
                return Err(str_err("STR returns text"));
            };
            ctx.reserve(text.len())?;
            out.push_str(&text);
        }
    }
    Ok(())
}

fn append_str_list(view: rtdb_value::list_value::ListView<'_>, out: &mut String, ctx: &EvalContext<'_>) -> Result<()> {
    if let Some(text) = crate::value_ops::float_list_text(view, 0..view.len()) {
        ctx.reserve(text.len())?;
        out.push_str(&text);
        return Ok(());
    }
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

fn eval_octet_length(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else {
        return Err(str_err("OCTET_LENGTH expects 1 argument"));
    };
    if is_null(a) {
        return Ok(Value::Null);
    }
    match a {
        Value::Binary(b) | Value::FixedSizeBinary(b) => super::count(b.len()).map(Value::I32),
        _ => Err(str_err("OCTET_LENGTH requires binary input")),
    }
}

fn octet_length_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    let [input] = args else {
        return crate::lift::lift_elementwise_column(eval_octet_length, args, len, ty, ctx);
    };
    // A length past INTEGER goes to the row form, which refuses it.
    let bytes = |value: &Value| match value {
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => i32::try_from(bytes.len()).ok(),
        _ => None,
    };
    if let Some(input) = ArrowInput::<BinaryArray, _>::new(*input, bytes) {
        return primitive_column::<Int32Type>(len, ctx, |row| {
            Ok(input.get(row, |array, row| array.value_length(row)))
        });
    }
    if let Some(input) = ArrowInput::<FixedSizeBinaryArray, _>::new(*input, bytes) {
        return primitive_column::<Int32Type>(len, ctx, |row| {
            Ok(input.get(row, |array, _| array.value_length()))
        });
    }
    crate::lift::lift_elementwise_column(eval_octet_length, args, len, ty, ctx)
}

fn concat_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
        args.len(), size_of::<ArrowInput<'_, StringArray, &str>>(),
    )?)?;
    let Some(inputs) = args.iter().copied().map(text_input).collect::<Option<Vec<_>>>() else {
        return crate::lift::lift_elementwise_column(eval_concat, args, len, ty, ctx);
    };
    filled_column(len, ctx, |credit| {
        let mut output = FundedStringBuilder::new(credit);
        'rows: for row in 0..len {
            check_row(row, ctx)?;
            let mut text = String::new();
            for input in &inputs {
                let Some(part) = input.get(row, StringArray::value) else {
                    output.append_null()?;
                    continue 'rows;
                };
                ctx.reserve(part.len())?;
                text.push_str(part);
            }
            output.append_value(text)?;
        }
        output.finish()
    })
}

fn concat_binary_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    fn binary_input(operand: Operand<'_>) -> Option<ArrowInput<'_, BinaryArray, &[u8]>> {
        ArrowInput::new(operand, |value| match value {
            Value::Binary(bytes) => Some(bytes.as_slice()),
            _ => None,
        })
    }

    let [left, right] = args else {
        return crate::lift::lift_elementwise_column(eval_concat_binary, args, len, ty, ctx);
    };
    let (Some(left), Some(right)) = (binary_input(*left), binary_input(*right)) else {
        return crate::lift::lift_elementwise_column(eval_concat_binary, args, len, ty, ctx);
    };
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

fn trim_byte_start(bytes: &[u8], trim: &[u8]) -> usize {
    bytes.iter().position(|byte| !trim.contains(byte)).unwrap_or(bytes.len())
}

fn trim_byte_end(bytes: &[u8], trim: &[u8]) -> usize {
    bytes.iter().rposition(|byte| !trim.contains(byte)).map_or(0, |index| index + 1)
}

fn eval_trim(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    match args {
        [Value::Utf8(s), Value::Utf8(chars)] => {
            let set: Vec<char> = chars.chars().collect();
            Ok(Value::Utf8(s.trim_matches(set.as_slice()).to_owned()))
        }
        [Value::Binary(bytes) | Value::FixedSizeBinary(bytes), Value::Binary(chars) | Value::FixedSizeBinary(chars)] => {
            let start = trim_byte_start(bytes, chars);
            let end = string_step::binary_trim_end_clamped(start, trim_byte_end(bytes, chars));
            let trimmed = bytes.split_at(end).0.split_at(start).1;
            Ok(Value::Binary(trimmed.to_vec()))
        }
        _ => Err(str_err("TRIM requires text arguments")),
    }
}

fn eval_ltrim(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    match args {
        [Value::Utf8(s), Value::Utf8(chars)] => {
            let set: Vec<char> = chars.chars().collect();
            Ok(Value::Utf8(s.trim_start_matches(set.as_slice()).to_owned()))
        }
        [Value::Binary(bytes) | Value::FixedSizeBinary(bytes), Value::Binary(chars) | Value::FixedSizeBinary(chars)] => {
            let trimmed = bytes.split_at(trim_byte_start(bytes, chars)).1;
            Ok(Value::Binary(trimmed.to_vec()))
        }
        _ => Err(str_err("LTRIM requires text arguments")),
    }
}

fn eval_rtrim(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    match args {
        [Value::Utf8(s), Value::Utf8(chars)] => {
            let set: Vec<char> = chars.chars().collect();
            Ok(Value::Utf8(s.trim_end_matches(set.as_slice()).to_owned()))
        }
        [Value::Binary(bytes) | Value::FixedSizeBinary(bytes), Value::Binary(chars) | Value::FixedSizeBinary(chars)] => {
            let trimmed = bytes.split_at(trim_byte_end(bytes, chars)).0;
            Ok(Value::Binary(trimmed.to_vec()))
        }
        _ => Err(str_err("RTRIM requires text arguments")),
    }
}

fn eval_substring(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let start = args.get(1).and_then(integer).ok_or_else(|| str_err("SUBSTRING start must be integer"))?;
    let length = args.get(2).map(|length| integer(length).ok_or_else(|| str_err("SUBSTRING length must be integer"))).transpose()?;
    let (skip, take) = places::window(start, length)
        .ok_or_else(|| Anomaly::from_code(crate::errors::NEGATIVE_SUBSTRING_LENGTH, "Negative substring length"))?;
    match args.first() {
        Some(Value::Utf8(text)) => Ok(Value::Utf8(text.chars().skip(skip).take(take).collect())),
        Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) => {
            let (from, to) = string_step::binary_substring_bounds(bytes.len(), skip, take);
            Ok(Value::Binary(bytes.split_at(to).0.split_at(from).1.to_vec()))
        }
        _ => Err(str_err("SUBSTRING requires a string or binary first argument")),
    }
}

fn eval_overlay(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let (Some(Value::Utf8(target)), Some(Value::Utf8(placing)), Some(start_v)) =
        (args.first(), args.get(1), args.get(2))
    else {
        return Err(str_err("OVERLAY requires (text, text, integer[, integer])"));
    };
    let start = integer(start_v).ok_or_else(|| str_err("OVERLAY start must be integer"))?;
    let chars: Vec<char> = target.chars().collect();
    let remove_len = match args.get(3) {
        Some(v) => string_step::overlay_effective_remove_len(
            integer(v).ok_or_else(|| str_err("OVERLAY length must be integer"))?,
        ),
        None => placing.chars().count() as i128,
    };
    let (before, left_out) = places::overlaid(string_step::overlay_effective_start(start), remove_len);
    let prefix: String = chars.iter().take(before).collect();
    let suffix: String = chars.iter().skip(left_out).collect();
    Ok(Value::Utf8(format!("{prefix}{placing}{suffix}")))
}

fn eval_position(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [needle, haystack] = args else { return Err(str_err("POSITION expects 2 arguments")); };
    if is_null(needle) || is_null(haystack) { return Ok(Value::Null); }
    let (Value::Utf8(n), Value::Utf8(h)) = (needle, haystack) else {
        return Err(str_err("POSITION requires text operands"));
    };
    let offset = h.split_once(n.as_str()).map(|(before, _)| before.chars().count());
    let pos = string_step::position_one_based(offset).ok_or_else(crate::errors::overflow)?;
    super::count(pos).map(Value::I32)
}

fn eval_octet_position(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [needle, haystack] = args else { return Err(str_err("OCTET_POSITION expects 2 arguments")); };
    if is_null(needle) || is_null(haystack) { return Ok(Value::Null); }
    let (Value::Utf8(n), Value::Utf8(h)) = (needle, haystack) else {
        return Err(str_err("OCTET_POSITION requires text operands"));
    };
    let pos = string_step::position_one_based(h.find(n.as_str())).ok_or_else(crate::errors::overflow)?;
    super::count(pos).map(Value::I32)
}

fn eval_replace(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [s, from, to] = args else { return Err(str_err("REPLACE expects 3 arguments")); };
    if is_null(s) || is_null(from) || is_null(to) { return Ok(Value::Null); }
    let (Value::Utf8(s), Value::Utf8(from), Value::Utf8(to)) = (s, from, to) else {
        return Err(str_err("REPLACE requires text arguments"));
    };
    Ok(Value::Utf8(s.replace(from.as_str(), to.as_str())))
}

/// SQL REPLACE: an empty text to look for is found nowhere.
fn eval_sql_replace(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    match args {
        [Value::Utf8(text), Value::Utf8(from), Value::Utf8(_)] if from.is_empty() => Ok(Value::Utf8(text.clone())),
        _ => eval_replace(args, ctx),
    }
}

/// SQL OVERLAY: the text before `start`, the new text, and the old text from `start + length` on, also where the length
/// is negative. No text comes before a start below one, so that is refused.
fn eval_sql_overlay(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let [Value::Utf8(target), Value::Utf8(placing), start, length] = args else {
        return Err(str_err("OVERLAY requires (text, text, integer, integer)"));
    };
    let (Some(start), Some(length)) = (integer(start), integer(length)) else {
        return Err(str_err("OVERLAY start and length must be integers"));
    };
    if !string_step::sql_overlay_start_valid(start) {
        return Err(Anomaly::from_code(crate::errors::NEGATIVE_SUBSTRING_LENGTH, "Negative substring length"));
    }
    let (before, left_out) = places::overlaid(start, length);
    let mut output: String = target.chars().take(before).collect();
    output.push_str(placing);
    output.extend(target.chars().skip(left_out));
    Ok(Value::Utf8(output))
}

fn split_part_lookup<'a>(s: &'a str, delim: &str, n: i128) -> &'a str {
    // An empty delimiter splits nothing, so the text is its only field.
    let parts: Vec<&str> = if delim.is_empty() { vec![s] } else { s.split(delim).collect() };
    match places::field_index(n, parts.len()).and_then(|index| parts.get(index)) {
        Some(&part) => part,
        None => "",
    }
}

fn eval_split_part(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [s, delim, idx] = args else { return Err(str_err("SPLIT_PART expects 3 arguments")); };
    if is_null(s) || is_null(delim) || is_null(idx) { return Ok(Value::Null); }
    let (Value::Utf8(s), Value::Utf8(delim), Some(n)) = (s, delim, integer(idx)) else {
        return Err(str_err("SPLIT_PART requires (text, text, integer)"));
    };
    if !string_step::split_part_index_valid(n) {
        return Err(Anomaly::from_code(crate::errors::INVALID_ARGUMENT, "SPLIT_PART field position must not be zero"));
    }
    Ok(Value::Utf8(split_part_lookup(s, delim, n).to_owned()))
}

fn eval_quote_ident(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(str_err("QUOTE_IDENT expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::Utf8(s) = a else { return Err(str_err("QUOTE_IDENT requires text input")); };
    Ok(Value::Utf8(rtdb_sql_ident::quote_ident(s)))
}

fn eval_parse_ident(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let Some(first) = args.first() else { return Err(str_err("PARSE_IDENT expects 1 or 2 arguments")); };
    if args.iter().any(is_null) { return Ok(Value::Null); }
    let Value::Utf8(s) = first else { return Err(str_err("PARSE_IDENT requires text input")); };
    let strict = !matches!(args.get(1), Some(Value::Bool(false)));
    // `quote_ident` writes an empty name as `""`, and `parse_qualified` reads it back. As an identifier it is refused.
    let names = rtdb_sql_ident::parse_qualified(s, strict)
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
        FormatNullAction::FormatValue => match spec {
            FormatSpecifier::String => out.push_str(&format_text(value, ctx)?),
            FormatSpecifier::Ident => out.push_str(&rtdb_sql_ident::quote_ident(&format_text(value, ctx)?)),
            _ => {
                out.push('\'');
                out.push_str(&format_text(value, ctx)?.replace('\'', "''"));
                out.push('\'');
            }
        },
    }
    Ok(())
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

fn eval_format(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let Some(first) = args.first() else { return Err(str_err("FORMAT expects at least 1 argument")); };
    if is_null(first) { return Ok(Value::Null); }
    let Value::Utf8(fmt_str) = first else { return Err(str_err("FORMAT requires text template")); };
    let mut out = String::new();
    let mut chars = fmt_str.chars().peekable();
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
    let both_binary = matches!(args, [Value::Binary(_), Value::Binary(_)]);
    if string_step::binary_like_eligible(both_binary, case_insensitive)
        && let [Value::Binary(text), Value::Binary(pattern)] = args
    {
        return crate::regex::binary_like(text, pattern, ctx.allocation).map(Value::Bool);
    }
    let (Some(Value::Utf8(text)), Some(Value::Utf8(pat))) = (args.first(), args.get(1)) else {
        return Err(str_err("LIKE requires text operands"));
    };
    let escape = parse_like_escape(args.get(2))?;
    let mut patterns = crate::like::LikePatterns::new(escape, case_insensitive, ctx.allocation);
    let program = patterns.compiled(pat)?
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_PATTERN, "LIKE pattern ends with a dangling escape"))?;
    Ok(Value::Bool(program.is_match(text)))
}

fn eval_like(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_like_impl(args, false, ctx)
}

fn eval_ilike(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_like_impl(args, true, ctx)
}

fn eval_like_regex(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let (Some(Value::Utf8(text)), Some(Value::Utf8(pat))) = (args.first(), args.get(1)) else {
        return Err(str_err("LIKE_REGEX requires text operands"));
    };
    let flags = match args.get(2) {
        Some(Value::Utf8(f)) => f.as_str(),
        None => "",
        _ => return Err(str_err("LIKE_REGEX flags must be text")),
    };
    let program = crate::regex::RegexProgram::compile(pat, flags, ctx.allocation)?;
    Ok(Value::Bool(program.is_match(text)))
}

fn eval_regexp_replace(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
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

fn utf8_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Utf8))
}

fn i32_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I32))
}

fn bool_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool))
}

fn concat_and_str_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Concat,
            names: Nameable::named("concat"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::Variadic { min: 1, pattern: TypePattern::Text },
                    result: utf8_nullable(),
                    kernel: Kernel::column(concat_column, eval_concat),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Exact(ScalarType::Binary), TypePattern::Exact(ScalarType::Binary)]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                    kernel: Kernel::column(concat_binary_column, eval_concat_binary),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Str,
            names: Nameable::named("str"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Oid]),
                    result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Utf8)),
                    kernel: Kernel::Elementwise(str_values),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::Variadic { min: 0, pattern: TypePattern::Any },
                    result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Utf8)),
                    kernel: Kernel::Elementwise(str_values),
                    volatility: Volatility::Stable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::SqlStr,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Oid]),
                    result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Utf8)),
                    kernel: Kernel::Elementwise(eval_sql_str),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::Variadic { min: 0, pattern: TypePattern::Any },
                    result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Utf8)),
                    kernel: Kernel::Elementwise(eval_sql_str),
                    volatility: Volatility::Stable,
                },
            ]),
        },
    ]
}

fn length_and_case_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Length,
            names: Nameable::with_aliases("length", &["char_length", "character_length"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text]),
                result: i32_nullable(),
                kernel: Kernel::Text(TextFn::Count(|text| text.chars().count())),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::OctetLength,
            names: Nameable::named("octet_length"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: i32_nullable(),
                    kernel: Kernel::Text(TextFn::Count(str::len)),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Binary]),
                    result: i32_nullable(),
                    kernel: Kernel::column(octet_length_column, eval_octet_length),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Lower,
            names: Nameable::named("lower"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: utf8_nullable(),
                    kernel: Kernel::Text(TextFn::Text(str::to_lowercase)),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Period]),
                    result: super::period::period_bound_type(),
                    kernel: Kernel::Elementwise(super::period::eval_period_lower),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Upper,
            names: Nameable::named("upper"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: utf8_nullable(),
                    kernel: Kernel::Text(TextFn::Text(str::to_uppercase)),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Period]),
                    result: super::period::period_bound_type(),
                    kernel: Kernel::Elementwise(super::period::eval_period_upper),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
    ]
}

fn trim_def(id: ScalarId, names: Nameable, unary: fn(&str) -> String, binary: crate::kernel::RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![
            ComputeOverload {
                params: Params::fixed([TypePattern::Text]),
                result: utf8_nullable(),
                kernel: Kernel::Text(TextFn::Text(unary)),
                volatility: Volatility::Immutable,
            },
            ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(binary),
                volatility: Volatility::Immutable,
            },
            ComputeOverload {
                params: Params::fixed([TypePattern::Binary, TypePattern::Binary]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                kernel: Kernel::Elementwise(binary),
                volatility: Volatility::Immutable,
            },
        ]),
    }
}

fn trim_and_slice_defs() -> Vec<FunctionDef> {
    vec![
        trim_def(ScalarId::Trim, Nameable::with_aliases("trim", &["btrim"]), |t| t.trim().to_owned(), eval_trim),
        trim_def(ScalarId::Ltrim, Nameable::with_aliases("ltrim", &["trim_leading"]), |t| t.trim_start().to_owned(), eval_ltrim),
        trim_def(ScalarId::Rtrim, Nameable::with_aliases("rtrim", &["trim_trailing"]), |t| t.trim_end().to_owned(), eval_rtrim),
        FunctionDef {
            id: ScalarId::Substring,
            names: Nameable::with_aliases("substring", &["substr"]),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Int]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(eval_substring),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Int, TypePattern::Int]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(eval_substring),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Binary, TypePattern::Int]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                    kernel: Kernel::Elementwise(eval_substring),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Binary, TypePattern::Int, TypePattern::Int]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                    kernel: Kernel::Elementwise(eval_substring),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Overlay,
            names: Nameable::named("overlay"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Int]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(eval_overlay),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Int, TypePattern::Int]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(eval_overlay),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
    ]
}

fn edit_and_position_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Position,
            names: Nameable::named("position"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text]),
                result: i32_nullable(),
                kernel: Kernel::Elementwise(eval_position),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::OctetPosition,
            names: Nameable::named("octet_position"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text]),
                result: i32_nullable(),
                kernel: Kernel::Elementwise(eval_octet_position),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Replace,
            names: Nameable::named("replace"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Text]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(eval_replace),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SqlReplace,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Text]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(eval_sql_replace),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SqlOverlay,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Int, TypePattern::Int]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(eval_sql_overlay),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Reverse,
            names: Nameable::named("reverse"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text]),
                result: utf8_nullable(),
                kernel: Kernel::Text(TextFn::Text(|text| text.chars().rev().collect())),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SplitPart,
            names: Nameable::named("split_part"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Int]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(eval_split_part),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

fn format_and_ident_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Format,
            names: Nameable::named("format"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| utf8_nullable().derive(std::slice::from_ref(super::operand(args, 0)?))),
                kernel: Kernel::Elementwise(eval_format),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SqlFormat,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| utf8_nullable().derive(std::slice::from_ref(super::operand(args, 0)?))),
                kernel: Kernel::Elementwise(eval_sql_format),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::QuoteIdent,
            names: Nameable::named("quote_ident"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text]),
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(eval_quote_ident),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::ParseIdent,
            names: Nameable::named("parse_ident"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: ResultRule::FixedNullable(LogicalType::list(LogicalType::Scalar(ScalarType::Utf8))),
                    kernel: Kernel::Elementwise(eval_parse_ident),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Bool]),
                    result: ResultRule::FixedNullable(LogicalType::list(LogicalType::Scalar(ScalarType::Utf8))),
                    kernel: Kernel::Elementwise(eval_parse_ident),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
    ]
}

fn pattern_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Like,
            names: Nameable::named("like"),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::Text]), result: bool_nullable(), kernel: Kernel::Elementwise(eval_like), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Binary, TypePattern::Binary]), result: bool_nullable(), kernel: Kernel::Elementwise(eval_like), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Text]), result: bool_nullable(), kernel: Kernel::Elementwise(eval_like), volatility: Volatility::Immutable },
            ]),
        },
        FunctionDef {
            id: ScalarId::Ilike,
            names: Nameable::named("ilike"),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::Text]), result: bool_nullable(), kernel: Kernel::Elementwise(eval_ilike), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Text]), result: bool_nullable(), kernel: Kernel::Elementwise(eval_ilike), volatility: Volatility::Immutable },
            ]),
        },
        FunctionDef {
            id: ScalarId::LikeRegex,
            names: Nameable::named("like_regex"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Text]),
                result: bool_nullable(),
                kernel: Kernel::Elementwise(eval_like_regex),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::RegexpReplace,
            names: Nameable::named("regexp_replace"),
            body: Body::Compute(vec![
                Params::fixed([TypePattern::Any, TypePattern::Text, TypePattern::Text]),
                Params::fixed([TypePattern::Any, TypePattern::Text, TypePattern::Text, TypePattern::Any]),
                Params::fixed([TypePattern::Any, TypePattern::Text, TypePattern::Text, TypePattern::Int, TypePattern::Int]),
                Params::fixed([TypePattern::Any, TypePattern::Text, TypePattern::Text, TypePattern::Int, TypePattern::Int, TypePattern::Text]),
            ].into_iter().map(|params| ComputeOverload {
                params,
                result: utf8_nullable(),
                kernel: Kernel::Elementwise(eval_regexp_replace),
                volatility: Volatility::Immutable,
            }).collect()),
        },
    ]
}

fn overlay_and_array_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::DefaultOverlayLength,
            names: Nameable::named("default_overlay_length"),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([TypePattern::Text]), result: i32_nullable(), kernel: Kernel::Text(TextFn::Count(|text| text.chars().count())), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Binary]), result: i32_nullable(), kernel: Kernel::column(octet_length_column, eval_octet_length), volatility: Volatility::Immutable },
            ]),
        },
        FunctionDef {
            id: ScalarId::StringToArray,
            names: Nameable::named("string_to_array"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 2, max: 3, pattern: TypePattern::Any },
                result: ResultRule::Derived(|args| {
                    let output = LogicalType::list(LogicalType::Scalar(ScalarType::Utf8).maybe());
                    ResultRule::FixedNullable(output).derive(std::slice::from_ref(super::operand(args, 0)?))
                }),
                kernel: Kernel::Elementwise(eval_string_to_array),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

pub fn defs() -> Vec<FunctionDef> {
    let mut out = concat_and_str_defs();
    out.extend(length_and_case_defs());
    out.extend(trim_and_slice_defs());
    out.extend(edit_and_position_defs());
    out.extend(format_and_ident_defs());
    out.extend(pattern_defs());
    out.extend(overlay_and_array_defs());
    out
}

fn split_to_array_values(text: &str, delim: Option<&str>, null_str: Option<&str>) -> Vec<Value> {
    let field = |s: &str| if null_str == Some(s) { Value::Null } else { Value::Utf8(s.to_owned()) };
    let delim_str = match delim { Some(d) => d, None => "" };
    match string_step::string_to_array_mode(delim.is_none(), text.is_empty(), delim_str.is_empty()) {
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

fn eval_string_to_array(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let Some(first) = args.first() else {
        return Err(str_err("STRING_TO_ARRAY expects 2 or 3 arguments"));
    };
    if is_null(first) { return Ok(Value::Null); }
    let Value::Utf8(text) = first else { return Err(str_err("STRING_TO_ARRAY requires text input")); };
    let delim = parse_string_to_array_delim(args.get(1))?;
    let null_str = parse_string_to_array_null(args.get(2))?;
    Ok(Value::list(split_to_array_values(text, delim, null_str)))
}

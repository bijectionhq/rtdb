//! String, identifier-quoting, and regex scalar callables (Pass I §3.2, §3.1).
//!
//! `quote_ident` delegates directly to `rtdb_sql_ident::quote_ident`, sharing the single lexicon.
//! `parse_ident` reads that output back with `rtdb_sql_ident::parse_qualified`.
//! `lower` and `upper` carry both text overloads and period-bound overloads in one `FunctionDef`
//! so the catalog has one canonical name per callable.

use arrow_array::{BinaryArray, FixedSizeBinaryArray, StringArray, types::Int32Type};
use regex::RegexBuilder;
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
use crate::kernel::{Kernel, Operand, RowFn};
use crate::volatility::Volatility;

const REGEX_SIZE_LIMIT: usize = 10 << 20;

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

/// Renders the arguments using the STR builtin.
pub fn str_values(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let mut out = String::new();
    for arg in args {
        match arg {
            Value::Null | Value::Undefined => {}
            Value::Utf8(s) => out.push_str(s),
            Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Value::I8(v) => out.push_str(&v.to_string()),
            Value::I16(v) => out.push_str(&v.to_string()),
            Value::I32(v) => out.push_str(&v.to_string()),
            Value::I64(v) => out.push_str(&v.to_string()),
            Value::F32(v) => out.push_str(&v.to_string()),
            Value::F64(v) => out.push_str(&v.to_string()),
            Value::Keyword(k) => {
                out.push(':');
                out.push_str(k.as_str());
            }
            Value::Uuid(u) => out.push_str(&uuid::Uuid::from_bytes(*u).to_string()),
            Value::Uri(u) => out.push_str(u),
            Value::Oid(_) | Value::RegClass(_) | Value::RegProc(_)
            | Value::Binary(_) | Value::FixedSizeBinary(_) => out.push_str(&crate::cast::cast_to_text(arg, ctx)?),
            Value::List(values) | Value::FixedSizeList(values) => {
                rtdb_value::canonical_size::value_bytes(arg)?;
                append_str_list(values.view(), &mut out, ctx)?;
            }
            other => out.push_str(&format!("{other:?}")),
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

fn append_str_list(view: rtdb_value::list_value::ListView<'_>, out: &mut String, ctx: &EvalContext<'_>) -> Result<()> {
    if let Some(text) = crate::value_ops::float_list_text(view, 0..view.len()) {
        ctx.reserve(text.len())?;
        out.push_str(&text);
        return Ok(());
    }
    ctx.reserve(view.len().saturating_add(2))?;
    out.push('[');
    for (index, value) in view.iter().enumerate() {
        if index & 0x3ff == 0 { ctx.check_cancelled()?; }
        if index != 0 { out.push(' '); }
        match value.as_ref() {
            Value::Uri(text) => {
                let uri = rtdb_value::uri::UriParts::parse(text)?;
                ctx.reserve(rtdb_budget::allocation::checked_add(uri.ascii_allocation_bound()?, 10)?)?;
                out.push_str("#xt/uri \"");
                out.push_str(&uri.to_ascii_string());
                out.push('"');
            }
            Value::List(items) | Value::FixedSizeList(items) => {
                append_str_list(items.view(), out, ctx)?;
            }
            Value::Null | Value::Undefined => {
                ctx.reserve(3)?;
                out.push_str("nil");
            }
            Value::Utf8(text) => {
                let bound = rtdb_budget::allocation::checked_mul(text.len(), 6)?;
                ctx.reserve(rtdb_budget::allocation::checked_add(bound, 2)?)?;
                out.push('"');
                for character in text.chars() {
                    match character {
                        '"' | '\\' => { out.push('\\'); out.push(character); }
                        character if character <= '\u{001f}' => {
                            out.push_str(&format!("\\u{:04x}", u32::from(character)));
                        }
                        character => out.push(character),
                    }
                }
                out.push('"');
            }
            atom => {
                let Value::Utf8(text) = str_values(std::slice::from_ref(atom), ctx)? else {
                    return Err(str_err("STR returns text"));
                };
                ctx.reserve(text.len())?;
                out.push_str(&text);
            }
        }
    }
    out.push(']');
    Ok(())
}

fn eval_length(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else {
        return Err(str_err("LENGTH expects 1 argument"));
    };
    if is_null(a) {
        return Ok(Value::Null);
    }
    match a {
        Value::Utf8(s) => Ok(Value::I32(s.chars().count() as i32)),
        _ => Err(str_err("LENGTH requires text input")),
    }
}

fn eval_octet_length(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else {
        return Err(str_err("OCTET_LENGTH expects 1 argument"));
    };
    if is_null(a) {
        return Ok(Value::Null);
    }
    match a {
        Value::Utf8(s) => Ok(Value::I32(s.len() as i32)),
        Value::Binary(b) | Value::FixedSizeBinary(b) => Ok(Value::I32(b.len() as i32)),
        _ => Err(str_err("OCTET_LENGTH requires text or binary input")),
    }
}

fn eval_lower_text(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(str_err("LOWER expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    match a {
        Value::Utf8(s) => Ok(Value::Utf8(s.to_lowercase())),
        _ => Err(str_err("LOWER requires text input")),
    }
}

fn eval_upper_text(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(str_err("UPPER expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    match a {
        Value::Utf8(s) => Ok(Value::Utf8(s.to_uppercase())),
        _ => Err(str_err("UPPER requires text input")),
    }
}

fn text_input(operand: Operand<'_>) -> Option<ArrowInput<'_, StringArray, &str>> {
    ArrowInput::new(operand, |value| match value {
        Value::Utf8(text) => Some(text.as_str()),
        _ => None,
    })
}

fn text_case_column(
    args: &[Operand<'_>],
    len: usize,
    ty: &LogicalType,
    ctx: &EvalContext<'_>,
    convert: fn(&str) -> String,
    fallback: RowFn,
) -> Result<ChargedColumn> {
    let Some(input) = args.first().copied().and_then(text_input) else {
        return crate::lift::lift_elementwise_column(fallback, args, len, ty, ctx);
    };
    filled_column(len, ctx, |credit| {
        let mut output = FundedStringBuilder::new(credit);
        for row in 0..len {
            check_row(row, ctx)?;
            match input.get(row, StringArray::value) {
                Some(text) => {
                    // Unicode case mapping can expand one scalar into as many as three.
                    let scratch = rtdb_budget::allocation::checked_mul(text.len(), 6)?;
                    let _scratch = ctx.budget.reserve(scratch.max(8))?;
                    output.append_value(convert(text))?;
                }
                None => output.append_null()?,
            }
        }
        output.finish()
    })
}

fn lower_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    text_case_column(args, len, ty, ctx, str::to_lowercase, eval_lower_text)
}

fn upper_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    text_case_column(args, len, ty, ctx, str::to_uppercase, eval_upper_text)
}

fn length_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    let Some(input) = args.first().copied().and_then(text_input) else {
        return crate::lift::lift_elementwise_column(eval_length, args, len, ty, ctx);
    };
    primitive_column::<Int32Type>(len, ctx, |row| {
        Ok(input.get(row, StringArray::value).map(|text| text.chars().count() as i32))
    })
}

fn octet_length_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    let [input] = args else {
        return crate::lift::lift_elementwise_column(eval_octet_length, args, len, ty, ctx);
    };
    if let Some(input) = ArrowInput::<StringArray, _>::new(*input, |value| match value {
        Value::Utf8(text) => Some(text.len() as i32),
        _ => None,
    }) {
        return primitive_column::<Int32Type>(len, ctx, |row| {
            Ok(input.get(row, StringArray::value_length))
        });
    }
    let bytes = |value: &Value| match value {
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => Some(bytes.len() as i32),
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
        [Value::Utf8(s)] => Ok(Value::Utf8(s.trim().to_owned())),
        [Value::Utf8(s), Value::Utf8(chars)] => {
            let set: Vec<char> = chars.chars().collect();
            Ok(Value::Utf8(s.trim_matches(set.as_slice()).to_owned()))
        }
        [Value::Binary(bytes) | Value::FixedSizeBinary(bytes), Value::Binary(chars) | Value::FixedSizeBinary(chars)] => {
            let start = trim_byte_start(bytes, chars);
            let end = trim_byte_end(bytes, chars).max(start);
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
        [Value::Utf8(s)] => Ok(Value::Utf8(s.trim_start().to_owned())),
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
        [Value::Utf8(s)] => Ok(Value::Utf8(s.trim_end().to_owned())),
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
    let skip = usize::try_from((start - 1).max(0)).unwrap_or(usize::MAX);
    let take = match args.get(2) {
        None => usize::MAX,
        Some(length) => {
            let length = integer(length).ok_or_else(|| str_err("SUBSTRING length must be integer"))?;
            if length < 0 {
                return Err(Anomaly::from_code(crate::errors::NEGATIVE_SUBSTRING_LENGTH, "Negative substring length"));
            }
            usize::try_from((length + (start - 1).min(0)).max(0)).unwrap_or(usize::MAX)
        }
    };
    match args.first() {
        Some(Value::Utf8(text)) => Ok(Value::Utf8(text.chars().skip(skip).take(take).collect())),
        Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) => {
            let from = skip.min(bytes.len());
            let to = from.saturating_add(take).min(bytes.len());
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
    let start_idx = (start.max(1) - 1) as usize;
    let chars: Vec<char> = target.chars().collect();
    let remove_len = match args.get(3) {
        Some(v) => integer(v).ok_or_else(|| str_err("OVERLAY length must be integer"))?.max(0) as usize,
        None => placing.chars().count(),
    };
    let prefix: String = chars.iter().take(start_idx).collect();
    let suffix: String = chars.iter().skip(start_idx.saturating_add(remove_len)).collect();
    Ok(Value::Utf8(format!("{prefix}{placing}{suffix}")))
}

fn eval_position(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [needle, haystack] = args else { return Err(str_err("POSITION expects 2 arguments")); };
    if is_null(needle) || is_null(haystack) { return Ok(Value::Null); }
    let (Value::Utf8(n), Value::Utf8(h)) = (needle, haystack) else {
        return Err(str_err("POSITION requires text operands"));
    };
    let pos = h.split_once(n.as_str()).map_or(0, |(before, _)| before.chars().count() as i32 + 1);
    Ok(Value::I32(pos))
}

fn eval_octet_position(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [needle, haystack] = args else { return Err(str_err("OCTET_POSITION expects 2 arguments")); };
    if is_null(needle) || is_null(haystack) { return Ok(Value::Null); }
    let (Value::Utf8(n), Value::Utf8(h)) = (needle, haystack) else {
        return Err(str_err("OCTET_POSITION requires text operands"));
    };
    let pos = h.find(n.as_str()).map_or(0, |byte_idx| byte_idx as i32 + 1);
    Ok(Value::I32(pos))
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
    if start < 1 {
        return Err(Anomaly::from_code(crate::errors::NEGATIVE_SUBSTRING_LENGTH, "Negative substring length"));
    }
    let before = |position: i128| usize::try_from(position.max(1) - 1).unwrap_or(usize::MAX);
    let mut output: String = target.chars().take(before(start)).collect();
    output.push_str(placing);
    output.extend(target.chars().skip(before(start + length)));
    Ok(Value::Utf8(output))
}

fn eval_reverse(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(str_err("REVERSE expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::Utf8(s) = a else { return Err(str_err("REVERSE requires text input")); };
    Ok(Value::Utf8(s.chars().rev().collect()))
}

fn eval_split_part(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [s, delim, idx] = args else { return Err(str_err("SPLIT_PART expects 3 arguments")); };
    if is_null(s) || is_null(delim) || is_null(idx) { return Ok(Value::Null); }
    let (Value::Utf8(s), Value::Utf8(delim), Some(n)) = (s, delim, integer(idx)) else {
        return Err(str_err("SPLIT_PART requires (text, text, integer)"));
    };
    if n == 0 {
        return Err(Anomaly::from_code(crate::errors::INVALID_ARGUMENT, "SPLIT_PART field position must not be zero"));
    }
    // An empty delimiter splits nothing, so the text is its only field.
    let parts: Vec<&str> = if delim.is_empty() { vec![s.as_str()] } else { s.split(delim.as_str()).collect() };
    let chosen = if n > 0 {
        parts.get((n - 1) as usize).copied().unwrap_or("")
    } else {
        let rev = (-n) as usize;
        parts.len().checked_sub(rev).and_then(|index| parts.get(index)).copied().unwrap_or("")
    };
    Ok(Value::Utf8(chosen.to_owned()))
}

fn eval_quote_ident(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(str_err("QUOTE_IDENT expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::Utf8(s) = a else { return Err(str_err("QUOTE_IDENT requires text input")); };
    Ok(Value::Utf8(rtdb_sql_ident::quote_ident(s)))
}

fn eval_parse_ident(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let Some(first) = args.first() else { return Err(str_err("PARSE_IDENT expects 1 or 2 arguments")); };
    if is_null(first) { return Ok(Value::Null); }
    let Value::Utf8(s) = first else { return Err(str_err("PARSE_IDENT requires text input")); };
    let names = rtdb_sql_ident::parse_qualified(s)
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

fn eval_format(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let Some(first) = args.first() else { return Err(str_err("FORMAT expects at least 1 argument")); };
    if is_null(first) { return Ok(Value::Null); }
    let Value::Utf8(fmt_str) = first else { return Err(str_err("FORMAT requires text template")); };
    let mut out = String::new();
    let mut chars = fmt_str.chars().peekable();
    let mut arg_idx = 1usize;
    while let Some(ch) = chars.next() {
        if ch != '%' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('%') => out.push('%'),
            Some('s') => {
                if let Some(value) = args.get(arg_idx).filter(|value| !is_null(value)) { out.push_str(&format_text(value, ctx)?); }
                arg_idx += 1;
            }
            Some('I') => {
                if let Some(value) = args.get(arg_idx).filter(|value| !is_null(value)) {
                    out.push_str(&rtdb_sql_ident::quote_ident(&format_text(value, ctx)?));
                }
                arg_idx += 1;
            }
            Some('L') => {
                match args.get(arg_idx) {
                    None | Some(Value::Null | Value::Undefined) => out.push_str("NULL"),
                    Some(value) => {
                        out.push('\'');
                        out.push_str(&format_text(value, ctx)?.replace('\'', "''"));
                        out.push('\'');
                    }
                }
                arg_idx += 1;
            }
            _ => return Err(Anomaly::from_code(crate::errors::INVALID_FORMAT, "Invalid FORMAT specifier")),
        }
    }
    Ok(Value::Utf8(out))
}

fn compile_like_regex(pattern: &str, escape: Option<char>, case_insensitive: bool) -> Result<regex::Regex> {
    let re = crate::regex::like_pattern(pattern, escape, case_insensitive)
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_PATTERN, "LIKE pattern ends with a dangling escape"))?;
    RegexBuilder::new(&re)
        .dot_matches_new_line(true)
        .case_insensitive(case_insensitive)
        .size_limit(REGEX_SIZE_LIMIT)
        .build()
        .map_err(|e| {
            Anomaly::from_code(crate::errors::REGEX_LIMIT, e.to_string())
        })
}

fn eval_like_impl(args: &[Value], case_insensitive: bool, ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    if let [Value::Binary(text), Value::Binary(pattern)] = args
        && !case_insensitive
    {
        return crate::regex::binary_like(text, pattern, ctx.allocation).map(Value::Bool);
    }
    let (Some(Value::Utf8(text)), Some(Value::Utf8(pat))) = (args.first(), args.get(1)) else {
        return Err(str_err("LIKE requires text operands"));
    };
    let escape = match args.get(2) {
        None => None,
        Some(Value::Utf8(escape)) => {
            let mut chars = escape.chars();
            let first = chars.next();
            if chars.next().is_some() {
                return Err(str_err("LIKE escape must contain at most one character"));
            }
            first
        }
        _ => return Err(str_err("LIKE escape must be text")),
    };
    let re = compile_like_regex(pat, escape, case_insensitive)?;
    Ok(Value::Bool(re.is_match(text)))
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

pub fn defs() -> Vec<FunctionDef> {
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
        FunctionDef {
            id: ScalarId::Length,
            names: Nameable::with_aliases("length", &["char_length", "character_length"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text]),
                result: i32_nullable(),
                kernel: Kernel::column(length_column, eval_length),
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
                    kernel: Kernel::column(octet_length_column, eval_octet_length),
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
                    kernel: Kernel::column(lower_column, eval_lower_text),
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
                    kernel: Kernel::column(upper_column, eval_upper_text),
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
        FunctionDef {
            id: ScalarId::Trim,
            names: Nameable::with_aliases("trim", &["btrim"]),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(eval_trim),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Text]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(eval_trim),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Binary, TypePattern::Binary]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                    kernel: Kernel::Elementwise(eval_trim),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Ltrim,
            names: Nameable::with_aliases("ltrim", &["trim_leading"]),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(eval_ltrim),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Text]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(eval_ltrim),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Binary, TypePattern::Binary]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                    kernel: Kernel::Elementwise(eval_ltrim),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Rtrim,
            names: Nameable::with_aliases("rtrim", &["trim_trailing"]),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(eval_rtrim),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Text]),
                    result: utf8_nullable(),
                    kernel: Kernel::Elementwise(eval_rtrim),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Binary, TypePattern::Binary]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                    kernel: Kernel::Elementwise(eval_rtrim),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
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
                kernel: Kernel::Elementwise(eval_reverse),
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
        FunctionDef {
            id: ScalarId::Like,
            names: Nameable::named("like"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Text]),
                    result: bool_nullable(),
                    kernel: Kernel::Elementwise(eval_like),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Binary, TypePattern::Binary]),
                    result: bool_nullable(),
                    kernel: Kernel::Elementwise(eval_like),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Text]),
                    result: bool_nullable(),
                    kernel: Kernel::Elementwise(eval_like),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Ilike,
            names: Nameable::named("ilike"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Text]),
                    result: bool_nullable(),
                    kernel: Kernel::Elementwise(eval_ilike),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Text, TypePattern::Text]),
                    result: bool_nullable(),
                    kernel: Kernel::Elementwise(eval_ilike),
                    volatility: Volatility::Immutable,
                },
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
        FunctionDef {
            id: ScalarId::DefaultOverlayLength,
            names: Nameable::named("default_overlay_length"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text]),
                    result: i32_nullable(),
                    kernel: Kernel::column(length_column, eval_length),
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

fn eval_string_to_array(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let Some(first) = args.first() else {
        return Err(str_err("STRING_TO_ARRAY expects 2 or 3 arguments"));
    };
    if is_null(first) {
        return Ok(Value::Null);
    }
    let Value::Utf8(text) = first else {
        return Err(str_err("STRING_TO_ARRAY requires text input"));
    };
    let delim = args.get(1);
    let null_str = match args.get(2) {
        None | Some(Value::Null | Value::Undefined) => None,
        Some(Value::Utf8(text)) => Some(text.as_str()),
        Some(_) => return Err(str_err("STRING_TO_ARRAY null string must be text")),
    };
    let field = |text: &str| if null_str == Some(text) { Value::Null } else { Value::Utf8(text.to_owned()) };
    let parts: Vec<Value> = match delim {
        None | Some(Value::Null) | Some(Value::Undefined) => text.chars().map(|c| field(c.encode_utf8(&mut [0; 4]))).collect(),
        Some(Value::Utf8(_)) if text.is_empty() => vec![],
        Some(Value::Utf8(d)) if d.is_empty() => vec![field(text)],
        Some(Value::Utf8(d)) => text.split(d.as_str()).map(field).collect(),
        _ => return Err(str_err("STRING_TO_ARRAY delimiter must be text")),
    };
    Ok(Value::list(parts))
}
